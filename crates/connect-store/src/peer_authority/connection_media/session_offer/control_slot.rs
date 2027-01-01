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
    /// Steps that somebody else's completed move took on this connection
    /// while its own control was still open. They apply when that one ends.
    pub(super) parked: Vec<Step>,
    /// How far moves of others have advanced this connection. After a step
    /// that was never seen it counts that gap too. A renewal that has begun
    /// compares it, to tell their steps from an own control.
    pub(super) moved: u64,
}

/// One revision of this connection that Core has already published.
#[derive(Clone)]
pub(super) struct Step {
    pub(super) before: u64,
    pub(super) after: u64,
    /// None when only the revision is still known.
    pub(super) gates: Option<Vec<connect_protocol::native_audience::AudienceStreamState>>,
}

const MAX_PARKED: usize = 64;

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

    /// Follow a step that Core took on this connection for somebody else. An
    /// open control keeps the revision it was accepted at, so the step waits
    /// for the end of that control and is never lost.
    pub(super) fn follow(&self, step: Step) -> Result<()> {
        if step.after == step.before {
            return Ok(());
        }
        if step.before.checked_add(1) != Some(step.after) {
            return Err(Error::forbidden());
        }
        let mut control = self.control.lock().map_err(|_| Error::storage())?;
        if !control.open() {
            return self.step(&mut control, step);
        }
        if control.parked.len() < MAX_PARKED {
            control.parked.push(step);
        } else if let Some(last) = control.parked.last_mut() {
            // Core counts absolutely, so one entry can stand for several.
            tracing::warn!(
                waiting = last.after,
                published = step.after,
                "Folded the steps that wait for the end of an open control"
            );
            last.after = last.after.max(step.after);
            last.gates = None;
        }
        Ok(())
    }

    /// Core owns the count and refuses every control at an older revision.
    /// Its published revision is therefore taken over even if a step before
    /// it was never seen. Only the description of the streams is lost then.
    pub(super) fn step(&self, control: &mut ControlState, step: Step) -> Result<()> {
        let now = self.stream_revision.load(Ordering::Acquire);
        if now == 0 || step.after <= now {
            return Err(Error::forbidden());
        }
        self.stream_revision
            .compare_exchange(now, step.after, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::forbidden())?;
        control.moved += step.after - now;
        match step.gates {
            Some(gates) if step.before == now => {
                self.streams()?.audience(now, step.after, &gates);
            }
            _ => {
                tracing::warn!(
                    recorded = now,
                    published = step.after,
                    "Took over a published stream revision past an unseen step"
                );
                self.streams()?
                    .control(now, step.after, 0, streams::Change::Lose);
            }
        }
        Ok(())
    }

    /// The control that just ended released `control`. Its own revision, if
    /// it made one, is already in place.
    pub(super) fn settle(&self, control: &mut ControlState) {
        if control.open() {
            return;
        }
        for step in std::mem::take(&mut control.parked) {
            if self.step(control, step).is_err() {
                tracing::error!("A completed move did not advance a connection's stream revision");
            }
        }
    }
}

impl ControlState {
    fn open(&self) -> bool {
        self.held.is_some() || self.ice.is_some()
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
                self.active.settle(&mut control);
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

    /// The same read for a command that switches on a camera which has no
    /// route yet. Only a sealed read may install one.
    pub fn camera_update_read(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeMediaRead> {
        let read = self.local_update_read(store, proof)?;
        store.seal_session_selection(self.origin(), None, read)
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
