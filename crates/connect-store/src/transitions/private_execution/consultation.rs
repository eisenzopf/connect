//! The operation, reservation and observed call must come from the same
//! installed writer. A stale row or a staged change cannot fill a gap.
use super::*;

pub(in crate::transitions) struct Issued {
    pub plan: Arc<Plan>,
    pub runtime: String,
    pub credential: String,
    pub started: bool,
    pub applied: Option<Arc<String>>,
    pub decoded: bool,
    pub failure: Option<String>,
}
impl Issued {
    pub fn matches(&self, attempt: &str, effect: &str, hash: &str, runtime: &str) -> bool {
        self.plan.attempt == attempt
            && self.plan.effect == effect
            && self.plan.digest == hash
            && self.runtime == runtime
    }
}
fn read<T>(c: &Connection, f: impl FnOnce(&State) -> Result<T>) -> Result<T> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(missing_attempt)?;
    let writer = owner.session_writer.get().ok_or_else(missing_attempt)?;
    crate::authority_facts::used_process_state();
    let state = writer.private_executions.0.read().map_err(err)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    f(&state)
}
pub(in crate::transitions) fn issued(c: &Connection, id: &str) -> Result<Option<Issued>> {
    read(c, |state| {
        let Some(a) = state.records.get(id) else {
            return Ok(None);
        };
        if a.origin.restore {
            return Err(Error::forbidden());
        }
        Ok(Some(Issued {
            plan: a.plan.clone().ok_or_else(Error::storage)?,
            runtime: a.runtime.clone(),
            credential: a.credential.clone(),
            started: a.submitted(),
            applied: a.applied.clone(),
            decoded: a.decoded,
            failure: a.failure.clone(),
        }))
    })
}

pub(in crate::transitions) struct Completion {
    pub audience: String,
    pub candidate: String,
    pub sip: bool,
    pub returned: bool,
}
pub(in crate::transitions) fn completion(
    c: &Connection,
    row: &super::super::rows::Saved,
    issued: &Issued,
) -> Result<Completion> {
    let id = &row.record.record_id;
    read(c, |state| {
        let a = state.records.get(id).ok_or_else(Error::forbidden)?;
        let (origin, runtime, candidate) = state.links.binding(id).ok_or_else(Error::forbidden)?;
        if a.origin != *origin
            || origin.hash != row.digest
            || runtime != issued.runtime
            || origin.id != *id
            || row.record.session_id.as_ref() != Some(&origin.session)
            || row.record.connection_id.as_ref() != Some(&candidate.primary)
            || !a
                .plan
                .as_ref()
                .is_some_and(|plan| Arc::ptr_eq(plan, &issued.plan))
            || !a.submitted()
            || a.applied.is_none()
            || a.applied != issued.applied
            || !a.decoded
            || a.failure.is_some()
        {
            return Err(Error::forbidden());
        }
        let sip = candidate.sip_policy.is_some();
        // A call may have retired since a published decision. Its receipt
        // remains replayable but cannot authorize a fresh completion.
        if sip && row.record.state != OperationState::Completed {
            state
                .sip
                .require_private_ready(id, runtime, candidate, &issued.plan.selection)?;
        }
        Ok(Completion {
            audience: candidate.audience.clone(),
            candidate: candidate.connection.clone(),
            sip,
            returned: state
                .returning
                .get(id)
                .and_then(|r| state.records.get(r))
                .is_some_and(|r| r.applied.is_some()),
        })
    })
}
