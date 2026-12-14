//! A terminal Session cannot preserve a joined appearance on any port.
//! Snapshot bounded groups before appending, since each fact advances the
//! indexed projection. Reuse the transaction's roster across all groups.
use super::*;
use publication::Fact;
use std::collections::HashSet;

const BATCH: i64 = 16;

struct Joined {
    participant: String,
    epoch: u64,
    id: String,
    data: String,
    audience: String,
}

fn batch(
    c: &Connection,
    session: &SessionView,
    after: Option<&(String, u64)>,
) -> Result<Vec<Joined>> {
    let mut rows = c
        .prepare_cached(
            "SELECT p.participant_id,p.membership_epoch,p.fact_id,f.fact_json,f.audience_json
         FROM session_connected_presence p
         LEFT JOIN session_participant_facts f ON f.fact_id=p.fact_id
           AND f.session_id=p.session_id AND f.conversation_id=?2
         WHERE p.session_id=?1 AND p.state='joined'
           AND (p.participant_id,p.membership_epoch)>(?3,?4)
         ORDER BY p.participant_id,p.membership_epoch LIMIT ?5",
        )
        .map_err(|_| Error::storage())?;
    let (pid, epoch) = after.map_or(("", 0), |(pid, epoch)| (pid.as_str(), *epoch));
    let result = rows
        .query_map(
            params![session.id, session.conversation_id, pid, epoch, BATCH],
            |row| {
                Ok(Joined {
                    participant: row.get(0)?,
                    epoch: row.get(1)?,
                    id: row.get(2)?,
                    data: row.get(3)?,
                    audience: row.get(4)?,
                })
            },
        )
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage());
    result
}

fn binding(member: &MemberView) -> (&str, u64, &str) {
    (
        &member.participant_id,
        member.membership_epoch,
        &member.identity_id,
    )
}

impl Joined {
    fn departure(self, session: &SessionView, current: &[MemberView]) -> Result<Fact> {
        let original = serde_json::from_str(&self.data).map_err(|_| Error::storage())?;
        appearance::leave(
            original,
            &session.conversation_id,
            &session.id,
            &self.participant,
            self.epoch,
            &self.id,
            true,
        )?;
        let members: Vec<MemberView> =
            serde_json::from_str(&self.audience).map_err(|_| Error::storage())?;
        let subject = members
            .iter()
            .find(|m| m.participant_id == self.participant && m.membership_epoch == self.epoch)
            .ok_or_else(Error::storage)?;
        let original: HashSet<_> = members.iter().map(binding).collect();
        Fact::new(
            JournalData::SessionParticipantLeft(SessionParticipantLeft {
                fact_id: format!("spf_{}", uuid::Uuid::new_v4().simple()),
                session: session.clone(),
                participant_id: self.participant,
                membership_epoch: self.epoch,
                left_at: session.updated_at,
                reason: "all-connections-ended".into(),
            }),
            current,
            subject,
            |member| original.contains(&binding(member)),
        )
    }
}

pub(crate) fn ended(c: &Connection, store: &Store, cid: &str, sid: &str) -> Result<SessionView> {
    let mut session = crate::session_control::view(c, cid, sid)?;
    if c.is_autocommit() || session.state != "ended" {
        return Err(Error::storage());
    }
    let mut group = batch(c, &session, None)?;
    if group.is_empty() {
        return Ok(session);
    }
    let current = publication::current(c, cid, sid)?;
    // The provenance check at journal insertion requires the exact revision
    // of this event, including each intermediate departure in the same batch.
    let mut advance = c
        .prepare_cached(
            "UPDATE sessions SET state_revision=?3,updated_at=?4
             WHERE id=?1 AND conversation_id=?2 AND state='ended' AND state_revision=?3-1",
        )
        .map_err(|_| Error::storage())?;
    while let Some(last) = group.last() {
        let next = (group.len() == BATCH as usize).then(|| (last.participant.clone(), last.epoch));
        session.updated_at = crate::now();
        let mut facts = Vec::with_capacity(group.len());
        for join in group {
            session.revision = session.revision.checked_add(1).ok_or_else(Error::storage)?;
            facts.push(join.departure(&session, &current)?);
        }
        publication::publish(c, store, facts, |view| {
            let updated = advance
                .execute(params![sid, cid, view.revision, view.updated_at])
                .map_err(|_| Error::storage())?;
            if updated != 1 {
                return Err(Error::storage());
            }
            Ok(())
        })?;
        let Some(after) = next else { break };
        group = batch(c, &session, Some(&after))?;
    }
    Ok(session)
}
