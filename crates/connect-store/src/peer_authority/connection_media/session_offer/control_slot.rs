//! One accepted control per physical connection. A worker lost after the
//! irreversible boundary leaves the slot closed, even on task cancellation.
use super::*;
use crate::session_lifecycle::Capture;
use connect_durable as durable;
use connect_protocol::native_streams::{Command, SelectionObservation};
mod answered;
mod publication;
pub use answered::AnsweredOffer;

/// The slot and selector change under one lock. A selection can change
/// without advancing the stream revision if no port needed replacement.
#[derive(Clone, Default)]
pub(super) struct ControlState {
    pub(super) ice: Option<String>,
    pub(super) capture: Option<Arc<Capture>>,
    pub(super) held: Option<Weak<OfferAudience>>,
    pub(super) selector: Option<Arc<str>>,
    pub(super) hint: Option<Arc<connect_protocol::native_streams::ReconciliationHint>>,
    pub(super) answered: answered::Received,
}

impl Active {
    pub(super) fn revision(&self) -> Result<u64> {
        match self.stream_revision.load(Ordering::Acquire) {
            0 => Err(Error::forbidden()),
            revision => Ok(revision),
        }
    }

    /// Take this after `control`, never before it.
    pub(super) fn streams(&self) -> Result<std::sync::MutexGuard<'_, streams::Ledger>> {
        self.streams.lock().map_err(|_| Error::storage())
    }
}

#[must_use]
pub struct ControlSlot {
    active: Arc<Active>,
    audience: Weak<OfferAudience>,
    revision: u64,
    dispatched: Option<durable::ControlSignal>,
    resolved: bool,
}

impl Drop for ControlSlot {
    fn drop(&mut self) {
        let mut control = self
            .active
            .control
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if control
            .held
            .as_ref()
            .is_some_and(|item| item.ptr_eq(&self.audience))
        {
            // An answer that led to no recorded result adds no media.
            control.answered.withdraw();
            if self.dispatched.is_none() || self.resolved {
                control.held = None;
            }
        }
    }
}

impl PreparedControl {
    pub fn reserve(&self, store: &Store, proof: &PeerAuthorityGuard) -> Result<ControlSlot> {
        self.check(store, proof)?;
        let slot = self.reserve_current(None)?;
        self.check(store, proof)?;
        Ok(slot)
    }

    pub(super) fn reserve_current(&self, selector: Option<&Selector>) -> Result<ControlSlot> {
        let active = self
            .origin()
            .session_active()
            .ok_or_else(Error::forbidden)?;
        let audience = Arc::downgrade(self.audience());
        {
            let mut control = active.control.lock().map_err(|_| Error::storage())?;
            if control.ice.is_some() || control.held.is_some() {
                return Err(Error::new(
                    "conflict",
                    "An earlier control still owns this connection",
                ));
            }
            if (self.intent().command == Command::Reconcile) != selector.is_some()
                || selector.is_some_and(|s| {
                    !s.matches(active, control.selector.as_ref())
                        || active.revision().ok() != Some(self.stream_revision())
                })
            {
                return Err(Error::forbidden());
            }
            control.held = Some(audience.clone());
        }
        let slot = ControlSlot {
            active: active.clone(),
            audience,
            revision: self.stream_revision(),
            dispatched: None,
            resolved: false,
        };
        Ok(slot)
    }

    /// A gate or cadence change addresses only the signed target.
    /// No selector expansion, roster sweep or borrowed peer is involved.
    pub fn local_update_read(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeMediaRead> {
        self.check(store, proof)?;
        if !(self.intent().local_update() || self.intent().command == Command::Advertise)
            || self.intent().expected_revision != Some(self.stream_revision())
        {
            return Err(Error::forbidden());
        }
        let read = store.session_media_read(self.origin(), None, Some(&proof._scopes))?;
        self.check(store, proof)?;
        if !read.current() || read.target().connection.state != "ready" {
            return Err(Error::forbidden());
        }
        Ok(read)
    }

    pub fn require_gate(
        &self,
        observed: &connect_protocol::native_gates::GateObservation,
    ) -> Result<()> {
        observed.validate(&self.intent().payload)?;
        if self.intent().command != Command::Update
            || self.intent().expected_revision != Some(self.stream_revision())
            || self.stream_revision().checked_add(1) != Some(observed.stream_revision)
            || observed.connection_id != self.origin().connection_id()
            || observed.connection_generation != self.origin().generation()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub fn require_selection(&self, observed: &SelectionObservation) -> Result<()> {
        observed.validate()?;
        if !matches!(
            self.intent().command,
            Command::Subscribe | Command::Unsubscribe | Command::Reconcile
        ) || observed.command_type != self.intent().command
            || observed.connection_id != self.origin().connection_id()
            || observed.connection_generation != self.origin().generation()
            || observed.expected_revision != self.stream_revision()
            || Some(observed.expected_revision) != self.intent().expected_revision
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl ControlSlot {
    fn original(&self, control: &PreparedControl) -> bool {
        self.audience.ptr_eq(&Arc::downgrade(control.audience()))
            && self.revision == control.stream_revision()
            && control
                .origin()
                .session_active()
                .is_some_and(|active| Arc::ptr_eq(active, &self.active))
    }

    /// Seal the one acknowledged dispatch before issuing it.
    pub fn dispatch(
        &mut self,
        control: &PreparedControl,
        handle: &durable::Accepted,
        effect: durable::EffectKey,
    ) -> Result<()> {
        if !self.original(control)
            || self.dispatched.is_some()
            || self.resolved
            || handle.link().operation_id() != control.intent().operation_id.as_bytes()
            || !control.revision_matches()
            || crate::now() >= control.expires_at()
            || !self.active.current()
            || self.active.revision()? != self.revision
        {
            return Err(Error::forbidden());
        }
        control.require_acceptance(handle.control().ok_or_else(Error::forbidden)?)?;
        let writer = control
            .origin()
            .owner
            .upgrade()
            .and_then(|owner| owner.session_writer.get()?.durable.upgrade())
            .ok_or_else(Error::forbidden)?;
        self.dispatched = Some(
            writer
                .control_signal(handle, effect)
                .map_err(|_| Error::forbidden())?,
        );
        Ok(())
    }

    /// A known pre-effect refusal can release the original after settlement.
    pub fn no_effect(&mut self) {
        self.resolved = true;
    }
}
