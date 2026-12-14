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
    audience: Weak<OfferAudience>,
    revision: u64,
    dispatched: bool,
    resolved: bool,
}

impl Drop for ControlSlot {
    fn drop(&mut self) {
        if !self.dispatched || self.resolved {
            let mut held = self
                .active
                .control_held
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if held
                .as_ref()
                .is_some_and(|item| item.ptr_eq(&self.audience))
            {
                *held = None;
            }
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
        let audience = Arc::downgrade(self.audience());
        {
            let mut held = active.control_held.lock().map_err(|_| Error::storage())?;
            if held.is_some() {
                return Err(Error::new(
                    "conflict",
                    "An earlier control still owns this connection",
                ));
            }
            *held = Some(audience.clone());
        }
        let slot = ControlSlot {
            active: active.clone(),
            audience,
            revision: self.stream_revision(),
            dispatched: false,
            resolved: false,
        };
        self.check(store, proof)?;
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
        if !self.intent().local_update()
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
        self.audience.ptr_eq(&Arc::downgrade(control.audience()))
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

    /// Confirm the synchronous adapter setter without changing the stream
    /// revision or granting a new source. The adapter owns the live cadence.
    pub fn confirm_quality(&mut self, control: &PreparedControl, interval_ms: u64) -> Result<()> {
        if !self.original(control)
            || !self.dispatched
            || self.resolved
            || control.intent().quality_interval_ms() != Some(interval_ms)
            || control.intent().expected_revision != Some(self.revision)
        {
            return Err(Error::forbidden());
        }
        self.resolved = true;
        Ok(())
    }

    pub fn publish_gate(
        &mut self,
        control: &PreparedControl,
        observed: &connect_protocol::native_gates::GateObservation,
    ) -> Result<()> {
        control.require_gate(observed)?;
        self.advance(control, observed.stream_revision)
    }

    pub fn publish_selection(
        &mut self,
        control: &PreparedControl,
        observed: &SelectionObservation,
    ) -> Result<()> {
        control.require_selection(observed)?;
        self.advance(control, observed.stream_revision)
    }

    fn advance(&mut self, control: &PreparedControl, next: u64) -> Result<()> {
        if !self.original(control) || !self.dispatched || self.resolved {
            return Err(Error::forbidden());
        }
        self.active
            .stream_revision
            .compare_exchange(self.revision, next, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::forbidden())?;
        self.resolved = true;
        Ok(())
    }
}
