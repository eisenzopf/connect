//! The private audience of one physical connection, answered by the owner's
//! own consultation records. The Session owner's connections have no rows to
//! join, so their media admission asks here instead of a content-floor view.
use super::*;
use crate::runtime_membership::topology::attempts::control as native_control;

impl State {
    fn attempt(&self, id: &str) -> Option<&Arc<Attempt>> {
        self.staged
            .as_ref()
            .filter(|(thread, a)| *thread == std::thread::current().id() && a.origin.id == id)
            .map(|(_, a)| a)
            .or_else(|| self.records.get(id))
    }
    /// A prepared private graph holds its caller until the confirmed return.
    /// An uncertain or interrupted one still holds it.
    pub(super) fn holding(&self, record: &str) -> Option<bool> {
        let started = self.attempt(record).filter(|a| a.plan.is_some())?.started;
        let returned = self
            .returning
            .get(record)
            .and_then(|id| self.attempt(id))
            .is_some_and(|r| r.applied.is_some());
        (!returned).then_some(started)
    }
}

/// The decided end of a consultation whose private audience never took effect.
/// An uncertain one that did start may still be private.
pub(super) fn over(state: OperationState, started: bool) -> bool {
    (state.terminal() && state != OperationState::Completed)
        || (state == OperationState::Unknown && !started)
}

/// The connection of the open private consultation that `candidate` was
/// admitted for. Its audience starts with this commit.
pub(super) fn primary(c: &Connection, record: &str) -> Result<Option<String>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    let state = index.0.read().map_err(err)?;
    Ok(state.links.candidate(record).map(|c| c.primary.clone()))
}

/// The only connection that may exchange media with this physical slot while
/// a private consultation holds it. `slot` names the connection and the ones
/// it replaced: a device change does not leave the private conversation.
pub(crate) fn partner(owner: &InstallationOwnership, slot: &[String]) -> Result<Option<String>> {
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    let held = {
        let state = index.0.read().map_err(err)?;
        if let Some(primary) = slot.iter().find_map(|id| state.links.primary_of(id)) {
            return Ok(Some(primary.to_owned()));
        }
        slot.iter()
            .flat_map(|id| state.links.consulted_by(id))
            .filter_map(|(record, candidate)| {
                let started = state.holding(record)?;
                Some((record.to_owned(), candidate.to_owned(), started))
            })
            .collect::<Vec<_>>()
    };
    // The two ledgers are read one after the other. Their writer takes them
    // in the opposite order, and a late answer here only refuses.
    let mut partner = None;
    for (record, candidate, started) in held {
        let over = native_control::state(owner, &record)?.is_some_and(|state| over(state, started));
        if !over && partner.replace(candidate).is_some() {
            return Err(Error::forbidden());
        }
    }
    Ok(partner)
}
