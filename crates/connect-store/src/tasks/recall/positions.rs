//! Non-message content still needs current per-source authorization. Keep
//! sparse journal addresses by epoch, never bodies, results or permissions.
use super::{Connection, Error, Result};
use connect_durable::session_journal::{
    Fact, SUBJECT_ARTIFACT, SUBJECT_HISTORY_SOURCE, SUBJECT_RECORD, SUBJECT_RECORD_OBJECT,
};
use std::{
    collections::{BTreeSet, HashMap},
    ops::Bound::{Excluded, Included},
    sync::RwLock,
};

type Address = (i64, i64, i64, i64);
type Addresses = HashMap<Address, BTreeSet<i64>>;
pub(crate) struct Positions(RwLock<Addresses>);
fn err<T>(_: T) -> Error {
    Error::storage()
}
impl Positions {
    pub(crate) fn activate(c: &Connection) -> Result<Self> {
        let mut map = Addresses::new();
        let mut q = c
            .prepare(
                "SELECT f.tenant_k,f.conversation_k,d.recipient_k,d.membership_epoch,f.seq
            FROM durable_journal_facts f JOIN durable_journal_deliveries d ON d.seq=f.seq
            WHERE d.projection=1 AND f.subject_kind IN (23,29,30,33)",
            )
            .map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        while let Some(row) = rows.next().map_err(err)? {
            let key = (
                row.get(0).map_err(err)?,
                row.get(1).map_err(err)?,
                row.get(2).map_err(err)?,
                row.get(3).map_err(err)?,
            );
            map.entry(key).or_default().insert(row.get(4).map_err(err)?);
        }
        Ok(Self(RwLock::new(map)))
    }
    pub(crate) fn committed(&self, first: i64, group: &[Fact]) -> Result<()> {
        for (i, fact) in group.iter().enumerate() {
            if !matches!(
                fact.subject_kind,
                SUBJECT_ARTIFACT | SUBJECT_HISTORY_SOURCE | SUBJECT_RECORD | SUBJECT_RECORD_OBJECT
            ) || fact.deliveries.is_empty()
            {
                continue;
            }
            let seq = first
                .checked_add(i.try_into().map_err(err)?)
                .ok_or_else(Error::storage)?;
            let room = fact.conversation_k.ok_or_else(Error::storage)?;
            let mut positions = self.0.write().map_err(err)?;
            for d in fact.deliveries.iter().filter(|d| d.projection == 1) {
                let key = (
                    fact.tenant_k,
                    room,
                    d.recipient_k,
                    d.membership_epoch.ok_or_else(Error::storage)?,
                );
                positions.entry(key).or_default().insert(seq);
            }
        }
        Ok(())
    }
    pub(super) fn page(&self, key: &Address, after: i64, last: i64) -> Result<Vec<i64>> {
        let map = self.0.read().map_err(err)?;
        let Some(index) = map.get(key) else {
            return Ok(Vec::new());
        };
        Ok(index
            .range((Excluded(after), Included(last)))
            .take(128)
            .copied()
            .collect())
    }
}
