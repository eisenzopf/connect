//! Read a single committed cursor across immutable Session facts. A hint
//! identifies the original fact but never authorizes its delivery.
use super::*;

pub(crate) const PAGE: &str = "SELECT sequence,kind,fact_id,conversation_id,session_id
    FROM session_lifecycle_hints WHERE sequence>?1 ORDER BY sequence LIMIT ?2";

impl Store {
    pub const LIFECYCLE_PAGE_SIZE: usize = 16;

    pub fn session_lifecycle_hint_watermark(&self) -> Result<u64> {
        self.require_runtime_owner()?;
        self.connection()?
            .query_row("SELECT next_k-1 FROM next_lifecycle_key", [], |r| r.get(0))
            .map_err(|_| Error::storage())
    }
    /// Trusted metadata templates, not delivery grants. Bounded source order.
    pub fn session_lifecycle_hint_page(
        &self,
        after: u64,
    ) -> Result<Vec<(u64, String, JournalData, Vec<String>)>> {
        let owner = self.require_runtime_owner()?;
        // Template reads grant no authority. Use a separate
        // bounded committed read snapshot so idle background work cannot make
        // an actual media/control try_connection fail on our foreground mutex.
        let snapshot = self.session_readers.lifecycle()?;
        let _facts = crate::authority_facts::Interval::begin(&snapshot, Some(&owner));
        crate::authority_facts::steady(&snapshot, |c| {
            let mut q = c.prepare_cached(PAGE).map_err(|_| Error::storage())?;
            let rows = q
                .query_map(params![after, Self::LIFECYCLE_PAGE_SIZE], |r| {
                    Ok((
                        r.get::<_, u64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })
                .map_err(|_| Error::storage())?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| Error::storage())?;
            rows.into_iter()
                .map(|(seq, kind, id, cid, sid)| {
                    if kind == "record_ready" {
                        let (fact, members) =
                            crate::records::readiness::stored(c, &cid, &sid, &id)?;
                        Ok((
                            seq,
                            cid,
                            JournalData::Record(fact),
                            members.into_iter().map(|(id, _, _)| id).collect(),
                        ))
                    } else if kind == "session_ended" {
                        let (fact, members) =
                            crate::session_terminal_lifecycle::stored(c, &cid, &sid)?;
                        Ok((
                            seq,
                            cid,
                            JournalData::SessionEnded(fact),
                            members.into_iter().map(|(id, _, _)| id).collect(),
                        ))
                    } else if kind == "session_started" {
                        let (fact, members) = crate::session_lifecycle::stored(c, &cid, &sid)?;
                        let targets = members.into_iter().map(|m| m.identity_id).collect();
                        Ok((seq, cid, JournalData::SessionStarted(fact), targets))
                    } else {
                        let (data, members) = stored(c, &cid, &sid, &id)?;
                        Ok((
                            seq,
                            cid,
                            data,
                            members.into_iter().map(|m| m.identity_id).collect(),
                        ))
                    }
                })
                .collect()
        })
    }
}
