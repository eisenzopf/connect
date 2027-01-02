//! One accepted control per physical connection. A worker lost after the
//! irreversible boundary leaves the slot closed, even on task cancellation,
//! for everything but the end of the connection.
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
    pub(super) ice: Option<IceSlot>,
    pub(super) capture: Option<Arc<Capture>>,
    pub(super) held: Option<Weak<OfferAudience>>,
    /// Set while `held` has done its work and only its result is not saved
    /// yet.
    owed: Option<Arc<OwedResult>>,
    /// Some command ended and nobody can say what it did. Ending the
    /// connection does not need to know. Nothing else may follow it.
    pub(super) lost: bool,
    /// The one command that an owed or a lost result lets pass: ending this
    /// connection.
    pub(super) ending: Option<Weak<OfferAudience>>,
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

/// The ICE restart that owns this connection. Its own journal says when it has
/// ended, also if that is known only later.
#[derive(Clone)]
pub(super) struct IceSlot {
    pub(super) record: String,
    /// Nobody works on it past this time, whether it was settled or not.
    pub(super) until: i64,
    /// It works no more, or was cancelled, and nobody can say what it did.
    pub(super) lost: bool,
}

/// Who waits for a result that is not saved yet, and who asks for it.
#[derive(Default)]
struct OwedResult {
    /// Wakes the end that waits for its turn behind the result.
    settled: event_listener::Event,
    /// Somebody was refused because of it. That earns the save one attempt,
    /// which on a quiet installation nothing else would.
    wanted: Arc<tokio::sync::Notify>,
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
        control.park(step);
        Ok(())
    }

    /// The same for the one receiver a cut carried over. Its step has to
    /// continue what is recorded here, or what an open command of this
    /// connection has already made and not yet published.
    pub(super) fn follow_cut(&self, step: Step) -> Result<()> {
        let mut control = self.control.lock().map_err(|_| Error::storage())?;
        let known = control
            .parked
            .last()
            .map_or_else(|| self.stream_revision.load(Ordering::Acquire), |s| s.after);
        let own = control.held.is_some() && control.follows(known, step.before);
        if step.before != known && !own {
            return Err(Error::forbidden());
        }
        if step.after == step.before {
            return Ok(());
        }
        if control.open() {
            control.park(step);
            return Ok(());
        }
        self.step(&mut control, step)?;
        drop(control);
        // A first audio already observed on this revision can now record.
        self.revision_changed.notify(usize::MAX);
        Ok(())
    }

    /// The same for a change of the audience that the journal accepted. Only
    /// a command that still has to publish its own revision holds it back:
    /// that command, and every later one, would be refused past this step.
    pub(super) fn follow_audience(&self, step: Step) -> Result<bool> {
        let mut control = self.control.lock().map_err(|_| Error::storage())?;
        let before = control
            .parked
            .last()
            .map_or_else(|| self.stream_revision.load(Ordering::Acquire), |s| s.after);
        let own = control.held.is_some();
        // The revision of the held command itself may already be Core's.
        if step.before != before && !(own && control.follows(before, step.before)) {
            return Ok(false);
        }
        if own || !control.parked.is_empty() {
            control.park(step);
            return Ok(false);
        }
        self.step(&mut control, step).map(|()| true)
    }

    /// Whether `revision` is Core's present one for this connection, also
    /// while its own command has still to publish the revision it made.
    pub(super) fn reached(&self, revision: u64) -> Result<bool> {
        let control = self.control.lock().map_err(|_| Error::storage())?;
        let known = control
            .parked
            .last()
            .map_or_else(|| self.stream_revision.load(Ordering::Acquire), |s| s.after);
        Ok(known != 0
            && (known == revision || (control.held.is_some() && control.follows(known, revision))))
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
        let parked = std::mem::take(&mut control.parked);
        if parked.is_empty() {
            return;
        }
        for step in parked {
            if self.step(control, step).is_err() {
                tracing::error!("A completed move did not advance a connection's stream revision");
            }
        }
        // A first audio observed on one of these revisions can now record.
        self.revision_changed.notify(usize::MAX);
    }
}

impl ControlState {
    /// Some control of this connection has not ended yet.
    pub(super) fn open(&self) -> bool {
        self.held.is_some() || self.ending.is_some() || self.ice.is_some() || self.lost
    }

    /// The answer to whoever needs this connection without an open control.
    pub(super) fn busy(&self, code: &str) -> Error {
        if let Some(owed) = &self.owed {
            owed.wanted.notify_one();
        }
        Error::new(code, "An earlier control still owns this connection")
    }

    fn park(&mut self, step: Step) {
        if self.parked.len() < MAX_PARKED {
            self.parked.push(step);
        } else if let Some(last) = self.parked.last_mut() {
            // Core counts absolutely, so one entry can stand for several.
            tracing::warn!(
                waiting = last.after,
                published = step.after,
                "Folded the steps that wait for the end of an open control"
            );
            last.after = last.after.max(step.after);
            last.gates = None;
        }
    }

    /// One command raises the revision by one at most, and it did so before
    /// anything that waits behind it.
    fn follows(&self, known: u64, revision: u64) -> bool {
        self.parked.is_empty() && known.checked_add(1) == Some(revision)
    }

    /// Whatever is still open here works no more, as far as anybody can know.
    fn idle(&self, now: i64) -> bool {
        let control = self.held.is_none() || self.owed.is_some() || self.lost;
        let ice = self
            .ice
            .as_ref()
            .is_none_or(|ice| ice.lost || now >= ice.until);
        control && ice
    }

    /// An owed result changes nothing anymore, and a lost one may never come,
    /// so neither may keep a person from hanging up. Everything else waits.
    fn admits(&self, command: Command) -> bool {
        !self.open()
            || (command == Command::End && self.ending.is_none() && self.idle(crate::now()))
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
        let own = |item: &Option<Weak<OfferAudience>>| {
            item.as_ref()
                .is_some_and(|item| item.ptr_eq(&self.audience))
        };
        let free = self.dispatched.is_none() || self.resolved;
        if own(&control.held) {
            // An answer that led to no recorded result adds no media.
            control.answered.withdraw();
            if let Some(owed) = control.owed.take() {
                owed.settled.notify(usize::MAX);
            }
            if free {
                control.held = None;
                self.active.settle(&mut control);
            } else {
                control.lost = true;
            }
        } else if own(&control.ending) {
            control.ending = None;
            if free {
                self.active.settle(&mut control);
            } else {
                // This end is lost itself. The person may ask for another.
                control.lost = true;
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
            if !control.admits(self.intent().command) {
                return Err(control.busy("conflict"));
            }
            if (self.intent().command == Command::Reconcile) != selector.is_some()
                || selector.is_some_and(|s| {
                    !s.matches(active, control.selector.as_ref())
                        || active.revision().ok() != Some(self.stream_revision())
                })
            {
                return Err(Error::forbidden());
            }
            if control.open() {
                control.ending = Some(audience.clone());
            } else {
                control.held = Some(audience.clone());
            }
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
            || !control.rests_on(&self.active)?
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

    /// The work of this control is over and its result could not be saved at
    /// once. The caller keeps this slot and saves the result later. Until then
    /// the connection takes no other control than its own end.
    /// The returned event asks for one more attempt to save it.
    pub fn owe(&self) -> Result<Option<Arc<tokio::sync::Notify>>> {
        let mut control = self.active.control.lock().map_err(|_| Error::storage())?;
        let own = control
            .held
            .as_ref()
            .is_some_and(|item| item.ptr_eq(&self.audience));
        Ok(own.then(|| {
            control
                .owed
                .get_or_insert_with(Default::default)
                .wanted
                .clone()
        }))
    }

    /// Whether an earlier result of this connection has still to be saved.
    pub fn behind(&self) -> Result<bool> {
        Ok(self.earlier()?.is_some())
    }

    fn earlier(&self) -> Result<Option<Arc<OwedResult>>> {
        let control = self.active.control.lock().map_err(|_| Error::storage())?;
        let second = control
            .ending
            .as_ref()
            .is_some_and(|item| item.ptr_eq(&self.audience));
        Ok(control.owed.clone().filter(|_| second))
    }

    /// Results of one connection are saved in the order of their commands.
    /// Resolves once the earlier result has been saved or given up.
    pub async fn turn(&self) -> Result<()> {
        while let Some(owed) = self.earlier()? {
            let released = owed.settled.listen();
            if self.behind()? {
                released.await;
            }
        }
        Ok(())
    }

    /// A known pre-effect refusal can release the original after settlement.
    pub fn no_effect(&mut self) {
        self.resolved = true;
    }
}
