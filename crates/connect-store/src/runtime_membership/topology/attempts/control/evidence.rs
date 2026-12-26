//! A trusted observation may corroborate a terminal outcome. It cannot
//! settle an uncertain operation, create a delivery or change its revision.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(super) id: String,
    source: String,
    event: String,
    state: OperationState,
}

#[derive(Default)]
pub(super) struct Observations {
    events: HashMap<(String, String), String>,
    records: HashMap<String, Vec<Observation>>,
}
impl Observations {
    pub(super) fn attributed(&self, record: &str, id: &str, state: OperationState) -> bool {
        self.records
            .get(record)
            .is_some_and(|set| set.iter().any(|e| e.id == id && e.state == state))
    }
    pub(super) fn validate(&self, e: &Observation, base: &Original, p: &Progress) -> Result<()> {
        if !matches!(e.state, OperationState::Cancelled | OperationState::Failed)
            || base.progress.state != e.state
            || p.state != e.state
            || p.previous != 0
            || p.revision != 1
            || !matches!(
                e.source.as_str(),
                "operator-attestation" | "local-state" | "provider-status"
            )
            || e.event.is_empty()
            || !e.id.starts_with("obs_")
            || self
                .events
                .contains_key(&(e.source.clone(), e.event.clone()))
            || self
                .records
                .get(&p.record)
                .is_some_and(|set| set.len() >= 32 || set.iter().any(|v| v.id == e.id))
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(super) fn publish(&mut self, record: &str, e: Observation) {
        self.events
            .insert((e.source.clone(), e.event.clone()), e.id.clone());
        self.records.entry(record.into()).or_default().push(e);
    }
}

pub(crate) fn attributed(
    c: &Connection,
    record: &str,
    id: &str,
    state: OperationState,
) -> Result<bool> {
    Ok(read(c, |s| Some(s.observations.attributed(record, id, state)))?.unwrap_or(false))
}

pub(crate) fn observe_terminal(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    row: &Saved,
    source: &str,
    event: &str,
    state: OperationState,
    expires: i64,
) -> Result<String> {
    let record = &row.record.record_id;
    let key = (source.to_owned(), event.to_owned());
    let (base, prior, count) = read(&tx, |s| {
        Some((
            s.originals.get(record)?.clone(),
            s.observations.events.get(&key).cloned(),
            s.observations.records.get(record).map_or(0, Vec::len),
        ))
    })?
    .ok_or_else(Error::forbidden)?;
    if let Some(id) = prior {
        if !attributed(&tx, record, &id, state)? {
            return Err(Error::new("conflict", "Observation was already attributed"));
        }
        crate::transitions::handoff_control::current(expires, None, None)?;
        tx.commit().map_err(err)?;
        return Ok(id);
    }
    if state != row.record.state
        || state != base.progress.state
        || !matches!(state, OperationState::Cancelled | OperationState::Failed)
    {
        return Err(Error::new(
            "reconciliation-required",
            "Observation requires the original terminal outcome",
        ));
    }
    if count >= 32 {
        return Err(Error::new(
            "capacity-exceeded",
            "Reconciliation evidence capacity exceeded",
        ));
    }
    let id = format!("obs_{}", uuid::Uuid::new_v4());
    let mut progress = base.progress.clone();
    progress.previous = 0;
    progress.revision = 1;
    let (tenant, actor, room) = base.scope;
    let pending = stage(
        store,
        &tx,
        Control {
            tenant,
            actor,
            room,
            at: crate::now(),
            progress,
            change: Change::Evidence(Observation {
                id: id.clone(),
                source: key.0,
                event: key.1,
                state,
            }),
        },
    )?;
    pending.commit(store, tx, || {
        crate::transitions::handoff_control::current(expires, None, None)
    })?;
    Ok(id)
}
