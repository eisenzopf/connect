//! Snapshot discovery needs historical IDs, never historical authority.
//! Capture the immutable names once at writer installation. Each renderer
//! still checks current visibility and reads the originating evidence. A
//! later ordinary write to a transitional domain disables its name index
//! until reactivation, even if a rollback eventually discards that write.
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicBool, Ordering},
};

#[derive(Default)]
pub(crate) struct History {
    operations: HashMap<(String, String), Vec<(i64, String)>>,
    records: HashMap<String, Vec<String>>,
    changed_operations: AtomicBool,
    changed_records: AtomicBool,
}

impl History {
    pub(crate) fn load(c: &Connection) -> Result<Self> {
        let mut history = Self::default();
        let err = |_: rusqlite::Error| Error::storage();
        let mut q = c
            .prepare(
                "SELECT owner_id, conversation_id, created_at, record_id FROM main.operations
             WHERE conversation_id IS NOT NULL AND tombstoned=0",
            )
            .map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        while let Some(row) = rows.next().map_err(err)? {
            let key = (row.get(0).map_err(err)?, row.get(1).map_err(err)?);
            let name = (row.get(2).map_err(err)?, row.get(3).map_err(err)?);
            history.operations.entry(key).or_default().push(name);
        }
        for names in history.operations.values_mut() {
            names.sort_unstable();
        }
        let mut q = c
            .prepare("SELECT conversation_id,session_id FROM main.session_record_intents")
            .map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        while let Some(row) = rows.next().map_err(err)? {
            history
                .records
                .entry(row.get(0).map_err(err)?)
                .or_default()
                .push(row.get(1).map_err(err)?);
        }
        Ok(history)
    }

    pub(crate) fn ordinary_write(&self, table: &str) {
        match table {
            "operations" => self.changed_operations.store(true, Ordering::Release),
            "session_record_intents" => self.changed_records.store(true, Ordering::Release),
            _ => (),
        }
    }
}

pub(super) fn operations(c: &Connection, owner: &str, cid: &str) -> Result<Vec<(i64, String)>> {
    if let Some(runtime) = crate::authority_facts::active_owner(c) {
        if let Some(writer) = runtime.session_writer.get() {
            let history = &writer.snapshot_history;
            if !history.changed_operations.load(Ordering::Acquire) {
                crate::authority_facts::used_process_state();
                return Ok(history
                    .operations
                    .get(&(owner.into(), cid.into()))
                    .cloned()
                    .unwrap_or_default());
            }
        }
    }
    crate::authority_facts::all(c,
        "SELECT created_at,record_id FROM operations WHERE owner_id=?1 AND conversation_id=?2 AND tombstoned=0 ORDER BY created_at,record_id",
        params![owner,cid], |r| Ok((r.get(0)?,r.get(1)?)))
}

pub(super) fn records(c: &Connection, cid: &str) -> Result<Vec<String>> {
    if let Some(runtime) = crate::authority_facts::active_owner(c) {
        if let Some(writer) = runtime.session_writer.get() {
            let history = &writer.snapshot_history;
            if !history.changed_records.load(Ordering::Acquire) {
                crate::authority_facts::used_process_state();
                return Ok(history.records.get(cid).cloned().unwrap_or_default());
            }
        }
    }
    crate::authority_facts::all(c,
        "SELECT session_id FROM session_record_intents WHERE conversation_id=?1 ORDER BY session_id",
        params![cid], |r| r.get(0))
}
