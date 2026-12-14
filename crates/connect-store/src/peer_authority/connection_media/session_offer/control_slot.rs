//! One accepted control per physical connection. A worker lost after the
//! irreversible boundary leaves the slot closed, even on task cancellation.
use super::*;
use connect_protocol::native_streams::{Command, SelectionObservation};

impl Active {
    pub(super) fn revision(&self) -> Result<u64> {
        match self.stream_revision.load(Ordering::Acquire) {
            0 => Err(Error::forbidden()),
            revision => Ok(revision),
        }
    }
}

#[must_use]
pub struct ControlSlot {
    active: Arc<Active>,
    digest: [u8; 32],
    revision: u64,
    dispatched: bool,
    resolved: bool,
}

impl Drop for ControlSlot {
    fn drop(&mut self) {
        if !self.dispatched || self.resolved {
            self.active.control_held.store(false, Ordering::Release);
        }
    }
}

impl PreparedControl {
    pub fn reserve(&self, store: &Store, proof: &PeerAuthorityGuard) -> Result<ControlSlot> {
        self.check(store, proof)?;
        let active = self
            .origin()
            .session_active()
            .ok_or_else(Error::forbidden)?;
        active
            .control_held
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::new("conflict", "An earlier control still owns this connection"))?;
        let slot = ControlSlot {
            active: active.clone(),
            digest: self.audience().request_digest(),
            revision: self.stream_revision(),
            dispatched: false,
            resolved: false,
        };
        self.check(store, proof)?;
        Ok(slot)
    }

    pub fn require_selection(&self, observed: &SelectionObservation) -> Result<()> {
        observed.validate()?;
        if !matches!(
            self.intent().command,
            Command::Subscribe | Command::Unsubscribe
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
        self.digest == control.audience().request_digest()
            && self.revision == control.stream_revision()
            && control
                .origin()
                .session_active()
                .is_some_and(|active| Arc::ptr_eq(active, &self.active))
    }

    /// Seal the one acknowledged dispatch before issuing it.
    pub fn dispatch(&mut self, control: &PreparedControl) -> Result<()> {
        if !self.original(control)
            || self.dispatched
            || !control.revision_matches()
            || crate::now() >= control.expires_at()
            || !self.active.current()
            || self.active.revision()? != self.revision
        {
            return Err(Error::forbidden());
        }
        self.dispatched = true;
        Ok(())
    }

    /// A known pre-effect refusal can release the original after settlement.
    pub fn no_effect(&mut self) {
        self.resolved = true;
    }

    pub fn publish_selection(
        &mut self,
        control: &PreparedControl,
        observed: &SelectionObservation,
    ) -> Result<()> {
        control.require_selection(observed)?;
        if !self.original(control) || !self.dispatched || self.resolved {
            return Err(Error::forbidden());
        }
        self.active
            .stream_revision
            .compare_exchange(
                self.revision,
                observed.stream_revision,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| Error::forbidden())?;
        self.resolved = true;
        Ok(())
    }
}
