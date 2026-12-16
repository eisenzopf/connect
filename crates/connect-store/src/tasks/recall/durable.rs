//! Merge task-visible source references using the same immutable installation
//! rank as event catch-up. Never infer a grant from a task cursor or filename.
use super::{projection::SourceRow, Actor, Connection, Error, Result};
use connect_protocol::events::{JournalData, RecordAvailability};
use rusqlite::params;
fn err<T>(_: T) -> Error {
    Error::storage()
}

pub(super) struct Window {
    pub(super) ordinary_after: i64,
    first: i64,
    last: i64,
}
impl Window {
    pub(super) fn capture(c: &Connection, position: i64) -> Result<Self> {
        let (ordinary, first, last): (i64, i64, i64) = if crate::tasks::effect_journal::installed(c)
            .is_some()
        {
            c.query_row("SELECT coalesce((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0),
                coalesce((SELECT seq FROM durable_journal_facts WHERE seq+ordinary_anchor<=?1 ORDER BY seq+ordinary_anchor DESC LIMIT 1),0),
                coalesce((SELECT max(seq) FROM durable_journal_facts),0)",[position],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(err)?
        } else {
            (
                c.query_row("SELECT coalesce(max(sequence),0) FROM journal", [], |r| {
                    r.get(0)
                })
                .map_err(err)?,
                0,
                0,
            )
        };
        if position < first || position > ordinary.checked_add(last).ok_or_else(Error::storage)? {
            return Err(Error::new(
                "invalid-request",
                "Cursor is newer than this source snapshot",
            ));
        }
        Ok(Self {
            ordinary_after: position - first,
            first,
            last,
        })
    }
    pub(super) fn ordinary_rank(&self) -> &'static str {
        if self.last == 0 {
            "sequence"
        } else {
            "sequence + coalesce((SELECT seq FROM durable_journal_facts WHERE ordinary_anchor < visible_journal.sequence ORDER BY ordinary_anchor DESC,seq DESC LIMIT 1),0)"
        }
    }
    pub(super) fn sources(
        &self,
        c: &Connection,
        actor: &Actor,
        cid: &str,
        records: bool,
        limit: u32,
    ) -> Result<(Vec<SourceRow>, u64)> {
        let mut selected = Vec::new();
        let mut count = 0u64;
        if self.last <= self.first {
            return Ok((selected, count));
        }
        let member = crate::audience::member(c, &actor.identity_id, cid, true)?;
        let (messages, total) = crate::messages::journal::recall_page(
            c,
            actor,
            &member,
            self.first,
            self.last,
            limit as usize,
        )?;
        count = total;
        for (sequence, id) in messages {
            let event_id = crate::messages::journal::event_name(
                cid,
                &id,
                &member.participant_id,
                member.membership_epoch,
            )?;
            selected.push(SourceRow {
                sequence,
                event_id,
                kind: "message".into(),
                message_id: Some(id),
                artifact_id: None,
                session_id: None,
                record_id: None,
            });
        }
        let messages = selected.len();
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
        let positions = &owner
            .session_writer
            .get()
            .ok_or_else(Error::storage)?
            .recall;
        let address=c.query_row("SELECT i.durable_tenant_k,v.conversation_k,i.durable_principal_k FROM identities i
            JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND v.id=?2 AND i.revoked=0",
            params![actor.identity_id,cid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,member.membership_epoch as i64))).map_err(err)?;
        let mut after = self.first;
        while after < self.last {
            let page = positions.page(&address, after, self.last)?;
            let Some(high) = page.last() else { break };
            after = *high;
            let mut q=c.prepare_cached("SELECT f.seq,f.subject_kind,f.body,f.occurred_ms,f.revision,1,f.seq+f.ordinary_anchor
                FROM json_each(?1) p CROSS JOIN durable_journal_facts f ON f.seq=p.value
                WHERE f.tenant_k=?2 AND f.conversation_k=?3
                AND (f.subject_kind IN (23,30) OR (?4 AND f.subject_kind IN (29,33))) ORDER BY f.seq").map_err(err)?;
            let mut rows = q
                .query(params![
                    serde_json::to_string(&page).map_err(err)?,
                    address.0,
                    address.1,
                    records
                ])
                .map_err(err)?;
            while let Some(row) = rows.next().map_err(err)? {
                let seq = row.get(0).map_err(err)?;
                let kind = row.get::<_, i64>(1).map_err(err)?;
                let event = match kind {
                    23 | 30 => {
                        let body = row.get_ref(2).map_err(err)?.as_blob().map_err(err)?;
                        let when = row.get(3).map_err(err)?;
                        if kind == 23 {
                            crate::artifacts::journal_event(c, actor, &member, seq, body, 1, when)?
                        } else {
                            crate::membership::journal::event(
                                c,
                                actor,
                                &member,
                                seq,
                                kind,
                                body,
                                row.get(4).map_err(err)?,
                                when,
                            )?
                        }
                    }
                    29 => crate::records::mutations::journal::event(c, actor, &member, seq)?,
                    33 => crate::records::objects::event(c, actor, &member, seq)?,
                    _ => return Err(Error::storage()),
                };
                let Some(event) = event else { continue };
                let mut reference = SourceRow {
                    sequence: row.get(6).map_err(err)?,
                    event_id: event.event_id,
                    kind: event.kind,
                    message_id: None,
                    session_id: None,
                    artifact_id: None,
                    record_id: None,
                };
                match event.data {
                    JournalData::Message(v) => reference.message_id = Some(v.id),
                    JournalData::Artifact(v) => reference.artifact_id = Some(v.id),
                    JournalData::Session(v) => reference.session_id = Some(v.id),
                    JournalData::Record(RecordAvailability::Ready { uuid, .. }) if records => {
                        reference.record_id = Some(uuid)
                    }
                    JournalData::Changed {
                        resource_kind: Some(kind),
                        resource_id: Some(id),
                    } if records && kind == "record" => reference.record_id = Some(id),
                    _ => continue,
                }
                count = count.checked_add(1).ok_or_else(Error::storage)?;
                if selected.len() - messages < (limit as usize) {
                    selected.push(reference)
                }
            }
        }
        Ok((selected, count))
    }
}
