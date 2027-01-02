//! Only in-flight offers are indexed. Every entry belongs to one worker
//! and is removed on release. A lookup never installs a durable row.
use super::{observation::Status, Arc, Observation, Open};
use crate::session_runtime::durable_sink::OperationKey;
use connect_durable as durable;
use connect_protocol::{
    transitions::{OperationAction, OperationRecord, OperationState},
    Error, Result,
};
use connect_store::{PeerOperationClaim, RuntimeOffer};
use std::{
    collections::{hash_map::RandomState, HashMap},
    hash::BuildHasher,
    sync::{Mutex, Weak},
};
use tokio_util::sync::CancellationToken;

type Slot = Arc<Mutex<HashMap<OperationKey, Weak<Active>>>>;
pub(crate) struct Operations {
    hash: RandomState,
    lanes: [Slot; 64],
}
impl Default for Operations {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            lanes: std::array::from_fn(|_| Slot::default()),
        }
    }
}

pub(super) struct Active {
    open: Open,
    released: std::sync::atomic::AtomicBool,
    scope: RuntimeOffer,
    state: Mutex<OperationRecord>,
    stop: CancellationToken,
}
impl Active {
    pub(super) fn dispatchable(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            !self.released.load(std::sync::atomic::Ordering::Acquire)
                && !self.stop.is_cancelled()
                && !state.cancel_requested
                && state.state == OperationState::Preparing
        })
    }

    /// A cancelled or expired preparation cannot activate later. Once the
    /// adapter is committing, neither condition proves absence of effect.
    pub(super) fn stopped_before_activation(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state.state == OperationState::Preparing
                && (state.cancel_requested
                    || self.stop.is_cancelled()
                    || state
                        .expires_at
                        .is_some_and(|t| t <= chrono::Utc::now().timestamp()))
        })
    }

    pub(super) fn activating(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            !self.released.load(std::sync::atomic::Ordering::Acquire)
                && (!state.cancel_requested
                    || self.scope.command != connect_store::RuntimeConnectionCommand::Offer)
                && state.state == OperationState::Committing
        })
    }

    pub(super) fn still_observed(&self, expected: OperationState, revision: u64) -> Option<bool> {
        // A contended worker invalidates this preview. The writer rolls back
        // rather than waiting with earlier guards approved; whoever decides
        // looks again, which waits for the worker, and tries again.
        let current = match self.state.try_lock() {
            Ok(current) => current,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(_)) => return Some(false),
        };
        Some(
            current.state == expected
                && current.revision == revision
                && (!self.released.load(std::sync::atomic::Ordering::Acquire)
                    || current.state.terminal()
                    || (current.state == OperationState::Unknown
                        && self.open.committed.get().is_some())),
        )
    }

    pub(super) fn respond(
        &self,
        claim: &PeerOperationClaim,
        publish: bool,
    ) -> Result<OperationRecord> {
        let mut current = self.state.lock().map_err(|_| Error::storage())?;
        // Unknown is deliberately nonterminal to reconciliation. It is still
        // an immutable committed observation after this exact worker exits.
        let settled = current.state.terminal()
            || (current.state == OperationState::Unknown && self.open.committed.get().is_some());
        if self.released.load(std::sync::atomic::Ordering::Acquire) && !settled {
            return Err(Error::forbidden());
        }
        let cancel = matches!(claim.action, OperationAction::Cancel { .. })
            && matches!(
                current.state,
                OperationState::Accepted | OperationState::Preparing
            )
            && !current.cancel_requested;
        // D1/D8. A late request cannot undo a dispatched control. Keep it
        // visible until the writer publishes the actual outcome, without
        // signalling the physical worker or writing an invented result.
        let late = matches!(claim.action, OperationAction::Cancel { .. })
            && current.state == OperationState::Committing
            && self.scope.command != connect_store::RuntimeConnectionCommand::Offer;
        // A preview stages a request against this exact worker. It must
        // remain invisible until the decision fact commits.
        let mut reply = current.clone();
        if cancel || late {
            reply.cancel_requested = true;
            if publish {
                current.cancel_requested = true;
            }
        }
        drop(current);
        if !publish {
            super::observation::require_retained(&self.scope, &self.open.writer)?;
        }
        if publish && cancel {
            self.stop.cancel();
        }
        Ok(reply)
    }
}

pub(crate) struct Registered {
    slot: Slot,
    key: OperationKey,
    inner: Arc<Active>,
}

impl Drop for Registered {
    fn drop(&mut self) {
        // Serialize release with cancellation. An observation captured before
        // release cannot signal an absent or reused worker.
        {
            let _state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            self.inner
                .released
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let mut lane = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        if lane
            .get(&self.key)
            .is_some_and(|prior| prior.ptr_eq(&Arc::downgrade(&self.inner)))
        {
            lane.remove(&self.key);
        }
    }
}

impl Registered {
    pub(crate) fn cancellation_requested(&self) -> Result<bool> {
        Ok(self
            .inner
            .state
            .lock()
            .map_err(|_| Error::storage())?
            .cancel_requested)
    }

    #[cfg(test)]
    pub(super) fn hold_state(&self) -> std::sync::MutexGuard<'_, OperationRecord> {
        self.inner.state.lock().unwrap()
    }

    pub(crate) fn status(&self, query: &PeerOperationClaim) -> Result<OperationRecord> {
        self.inner.scope.operation(query)?;
        if !matches!(&query.action,OperationAction::Get{operation_id} if *operation_id==self.key.operation)
        {
            return Err(Error::forbidden());
        }
        self.inner.respond(query, false)
    }

    pub(crate) fn committing(&self) -> Result<()> {
        self.inner.committing()
    }

    /// The endpoint queries Preparing on this exact child before answering.
    /// This capability cannot extend the lifetime of a dropped registration.
    pub(crate) fn await_parameters(&self) -> Result<Confirmation> {
        if !matches!(
            self.inner.scope.command,
            connect_store::RuntimeConnectionCommand::Reconcile(_)
        ) || !self.inner.open.attempt.acknowledged()
            || !self.inner.dispatchable()
        {
            return Err(Error::forbidden());
        }
        Ok(Confirmation {
            active: Arc::downgrade(&self.inner),
            offer: None,
        })
    }
}

pub(crate) struct Confirmation {
    active: Weak<Active>,
    /// The media this answer lets the person receive.
    offer: Option<connect_store::AnsweredOffer>,
}

impl Confirmation {
    pub(crate) fn adding(mut self, offer: connect_store::AnsweredOffer) -> Self {
        self.offer = Some(offer);
        self
    }

    pub(crate) fn answered(&self, operation: &str, revision: u64) -> Result<()> {
        let active = self.active.upgrade().ok_or_else(Error::forbidden)?;
        if active.scope.operation != operation
            || active.open.request.source.expected_revision != Some(revision)
        {
            return Err(Error::forbidden());
        }
        if let Some(offer) = &self.offer {
            offer.confirm()?;
        }
        active.committing()
    }
}

impl Active {
    /// Fences an arriving cancellation against the decision to activate.
    /// Only the durable reply may publish the final state.
    fn committing(&self) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| Error::storage())?;
        if self.released.load(std::sync::atomic::Ordering::Acquire)
            || state.cancel_requested
            || !self.open.attempt.acknowledged()
            || self.stop.is_cancelled()
            || state.state != OperationState::Preparing
            || state
                .expires_at
                .is_none_or(|until| until <= chrono::Utc::now().timestamp())
        {
            return Err(Error::forbidden());
        }
        // The signal was issued and acknowledged before this decision. Show
        // it as the stored record of the same moment would.
        let issued = self
            .open
            .attempt
            .issued_effect()
            .ok_or_else(Error::forbidden)?;
        let writer = self.open.writer.upgrade().ok_or_else(Error::forbidden)?;
        let shown = crate::session_runtime::effect_entry::entry(
            writer.ids(),
            &self.scope.record,
            self.open.request.command().map_err(|_| Error::storage())?,
            &durable::Attempt {
                effect: issued,
                provider: durable::Provider::DeviceSignal,
                state: durable::EffectState::Submitting,
            },
        )
        .map_err(|_| Error::storage())?;
        state.revision = state.revision.checked_add(1).ok_or_else(Error::storage)?;
        state.state = OperationState::Committing;
        state.effects = vec![shown];
        let revision = state.revision;
        drop(state);
        self.open.journal.announce(
            &self.scope.owner,
            &self.scope.operation,
            &self.scope.record,
            OperationState::Committing,
            revision,
        );
        Ok(())
    }
}

mod publication;

impl Operations {
    fn slot(&self, key: &OperationKey) -> &Slot {
        &self.lanes[self.hash.hash_one(key) as usize % self.lanes.len()]
    }

    pub(crate) fn observe(&self, key: &OperationKey) -> Result<Option<Observation>> {
        let active = self
            .slot(key)
            .lock()
            .map_err(|_| Error::storage())?
            .get(key)
            .and_then(Weak::upgrade);
        Ok(active.map(|active| Observation {
            scope: active.scope.clone(),
            status: Status::Live(active),
        }))
    }

    /// The initial check may have missed a registration that arrived before
    /// the cold read. A newly committed row must not overtake its worker's
    /// physical publication. Never send a stale read to a fresh attempt.
    pub(crate) fn after_read(
        &self,
        key: &OperationKey,
        id: String,
        row: super::durable::OperationRecord,
        writer: &Arc<super::durable::Durable>,
    ) -> Result<Observation> {
        let Some(live) = self.observe(key)? else {
            return Observation::stored(key, id, row, writer);
        };
        let Status::Live(active) = &live.status else {
            return Err(Error::forbidden());
        };
        if live.scope.record != id
            || !active.open.owns(&row)
            || row.expires_at != Some(active.open.request.until)
            || active
                .open
                .writer
                .upgrade()
                .is_none_or(|writer| writer.owner_epoch() != row.owner_epoch)
        {
            return Err(Error::forbidden());
        }
        Ok(live)
    }

    pub(crate) fn register(
        &self,
        key: OperationKey,
        open: &Open,
        stop: CancellationToken,
    ) -> Result<Registered> {
        let request = &open.request;
        let command = request.command().map_err(|_| Error::forbidden())?;
        let actor =
            super::control::issuer(&request.source, command).ok_or_else(Error::forbidden)?;
        if key.keys.tenant != request.owner.tenant().get()
            || key.keys.principal != request.owner.get()
            || key.owner != request.identity
            || key.operation != request.operation
            || open.handle.link().operation_id() != request.operation.as_bytes()
        {
            return Err(Error::forbidden());
        }
        let writer = open.writer.upgrade().ok_or_else(Error::storage)?;
        let digest = if request.audience.is_some() {
            request.digest
        } else {
            request.record_digest().map_err(|_| Error::forbidden())?
        };
        let scope = RuntimeOffer {
            observed_generation: request.parent.as_ref().map(|p| p.origin.generation),
            command: super::control::kind(command, digest).map_err(|_| Error::forbidden())?,
            tenant: key.tenant.clone(),
            owner: key.owner.clone(),
            operation: key.operation.clone(),
            durable_keys: (key.keys.tenant, key.keys.principal),
            record: writer.ids().encode(open.op()),
            conversation: request.source.conversation_id.clone(),
            session: request.source.session_id.clone(),
            source: request
                .source
                .connection_id
                .clone()
                .ok_or_else(Error::storage)?,
            participant: actor.actor_participant_id.clone(),
            epoch: actor.actor_epoch,
            accepted_revision: open.handle.revision(),
            audience: request.audience.clone(),
        };
        let state = OperationRecord {
            operation_id: key.operation.clone(),
            record_id: scope.record.clone(),
            command_type: scope.command.name().into(),
            conversation_id: Some(scope.conversation.clone()),
            session_id: Some(scope.session.clone()),
            connection_id: Some(scope.source.clone()),
            expected_revision: request.source.expected_revision,
            subscription_record_id: request
                .source
                .subscription()
                .map(|op| writer.ids().encode(op)),
            state: OperationState::Preparing,
            revision: scope.accepted_revision,
            created_at: open.handle.accepted_at() / 1000,
            updated_at: open.handle.accepted_at() / 1000,
            expires_at: Some(request.until / 1000),
            cancel_requested: false,
            result: None,
            problem: None,
            effects: Vec::new(),
            causal_event_ids: vec![format!("rt-{}-{}-0", scope.record, scope.accepted_revision)],
            custody: None,
            events_omitted: 0,
        };
        let active = Arc::new(Active {
            open: open.clone(),
            released: false.into(),
            scope,
            state: Mutex::new(state),
            stop,
        });
        let slot = self.slot(&key).clone();
        {
            let mut lane = slot.lock().map_err(|_| Error::storage())?;
            if lane.contains_key(&key) {
                return Err(Error::new("conflict", "Offer is already registered"));
            }
            open.attempt.register(&active)?;
            lane.insert(key.clone(), Arc::downgrade(&active));
        }
        Ok(Registered {
            slot,
            key,
            inner: active,
        })
    }
}
