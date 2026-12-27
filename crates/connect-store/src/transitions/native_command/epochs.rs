//! A credential rotation belongs to the current physical controller.
//! Neither prepared nor applied bindings are grants for a successor process.
//! Original command history remains immutable on the journal.
use super::*;

#[derive(Clone, Serialize)]
pub(crate) struct Epoch {
    pub id: String,
    pub parent_record_id: String,
    pub refresh_id: String,
    pub runtime_epoch: String,
    pub epoch: u64,
    pub previous_credential_id: String,
    pub credential_id: String,
    pub key_id: String,
    pub device_id: String,
    pub source_expires_at: i64,
    pub stream_revision: u64,
    pub snapshot_json: String,
    pub created_at: i64,
    pub started: bool,
    pub state: &'static str,
    pub observed_at: Option<i64>,
}

#[derive(Default)]
pub(super) struct Rotations {
    pub(super) by_id: HashMap<String, Epoch>,
    current: HashMap<String, String>,
    applied: HashMap<String, std::collections::HashSet<String>>,
    pending: HashMap<String, String>,
}
impl Rotations {
    /// Attribution reads borrow only the applied identity. Never clone stream
    /// snapshots or silently substitute the original during an uncertain switch.
    pub(super) fn settled(&self, parent: &str) -> Result<Option<&Epoch>> {
        if let Some(id) = self.pending.get(parent) {
            if self.by_id.get(id).is_none_or(|next| next.started) {
                return Err(Error::forbidden());
            }
        }
        self.current
            .get(parent)
            .map(|id| self.by_id.get(id).ok_or_else(Error::storage))
            .transpose()
    }

    pub(super) fn attributed(&self, parent: &str, credential: &str) -> bool {
        self.applied
            .get(parent)
            .is_some_and(|ids| ids.contains(credential))
    }
    fn validate(&self, next: &Epoch, cmd: &Command) -> Result<()> {
        if next.epoch == 0
            || next.epoch >= 9_007_199_254_740_991
            || next.runtime_epoch != cmd.base.runtime
            || next.snapshot_json.len() > 32768
            || next.parent_record_id != cmd.record.record_id
            || next.refresh_id.is_empty()
            || next.credential_id.is_empty()
            || next.device_id != cmd.base.device
            || next.key_id != cmd.base.key
        {
            return Err(Error::forbidden());
        }
        if let Some(previous) = self.by_id.get(&next.id) {
            if previous.snapshot_json != next.snapshot_json
                || previous.parent_record_id != next.parent_record_id
                || previous.runtime_epoch != next.runtime_epoch
                || previous.epoch != next.epoch
                || previous.refresh_id != next.refresh_id
                || self.pending.get(&next.parent_record_id) != Some(&next.id)
                || !matches!(
                    (previous.state, previous.started, next.state, next.started),
                    ("prepared", false, "prepared", true)
                        | ("prepared", false, "refused", false)
                        | ("prepared", true, "uncertain", true)
                        | ("prepared" | "uncertain", true, "applied", true)
                )
            {
                return Err(conflict());
            }
        } else {
            let predecessor = self
                .current
                .get(&next.parent_record_id)
                .and_then(|v| self.by_id.get(v));
            if next.started
                || next.state != "prepared"
                || cmd.retired
                || cmd.record.state != OperationState::Completed
                || self.pending.contains_key(&next.parent_record_id)
                || next.epoch != predecessor.map_or(1, |v| v.epoch + 1)
                || &next.previous_credential_id
                    != predecessor.map_or(&cmd.base.credential, |v| &v.credential_id)
                || self.by_id.values().any(|v| {
                    v.parent_record_id == next.parent_record_id && v.refresh_id == next.refresh_id
                })
            {
                return Err(conflict());
            }
        }
        Ok(())
    }
    fn publish(&mut self, v: Epoch) {
        let key = &v.parent_record_id;
        match v.state {
            "applied" => {
                self.applied
                    .entry(key.clone())
                    .or_default()
                    .insert(v.credential_id.clone());
                self.current.insert(key.clone(), v.id.clone());
                self.pending.remove(key);
            }
            "refused" => {
                self.pending.remove(key);
            }
            _ => {
                self.pending.insert(key.clone(), v.id.clone());
            }
        }
        self.by_id.insert(v.id.clone(), v);
    }
}

pub(crate) fn existing(c: &Connection, id: &str) -> Result<Option<Epoch>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = commands(&owner) else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let table = index.rotations.read().map_err(err)?;
    Ok(table.by_id.get(id).cloned())
}
pub(crate) fn current(c: &Connection, parent: &str) -> Result<(Option<Epoch>, Option<Epoch>)> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = commands(&owner).ok_or_else(Error::storage)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let table = index.rotations.read().map_err(err)?;
    let row = |id: &String| table.by_id.get(id).cloned();
    Ok((
        table.current.get(parent).and_then(row),
        table.pending.get(parent).and_then(row),
    ))
}

/// Stage the entire target set before swapping a single binding. Keep
/// authority fences until SQLite acknowledges the no-write transaction.
pub(crate) fn publish(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    changes: Vec<Epoch>,
    approve: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let index = commands(&owner).ok_or_else(Error::storage)?;
    let entries = index.entries.read().map_err(err)?;
    let mut bindings = index.rotations.write().map_err(err)?;
    let mut targets = std::collections::HashSet::new();
    for change in &changes {
        let cmd = entries
            .records
            .get(&change.parent_record_id)
            .ok_or_else(Error::forbidden)?;
        if !targets.insert(&change.parent_record_id)
            || change.runtime_epoch != store.runtime_epoch()
        {
            return Err(conflict());
        }
        bindings.validate(change, cmd)?;
        if matches!(change.state, "applied" | "uncertain") {
            store
                .authority_writer_boundary
                .stage_native_epoch(&change.parent_record_id, change.epoch - 1)?;
        }
        if matches!(change.state, "refused" | "uncertain") {
            store
                .authority_writer_boundary
                .stage_native_epoch(&change.parent_record_id, change.epoch)?;
        }
    }
    approve()?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    for change in changes {
        bindings.publish(change);
    }
    Ok(())
}
