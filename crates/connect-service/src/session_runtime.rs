//! The in-process host of `connect-session-runtime` (RT-6 step 1).
//!
//! One [`SessionRuntime`] owns the Session directory, runs the effect loop and
//! feeds carrier replies back as later owner turns. It follows the lane rule of
//! [`connect_session_runtime::route`]: media effects are carried by their own
//! worker and never wait for a durable write, so a held or slow Store delays
//! only the journal record and the durable receipt copy, never a fence, a
//! drain or established media (make-before-break, as in ICE restart, SIP
//! re-INVITE and `RTCRtpSender.replaceTrack`).
//!
//! Nothing here runs SQL inside an owner turn. Durable effects go to one
//! ordered worker that calls [`Carriers::durable`] on a blocking thread after
//! the turn has returned. Ordinary status reads the owner's receipt index.
//!
//! Inflow is bounded by move admission (one in-flight original per affected
//! attachment); each turn returns a bounded number of effects. Lane depth is
//! exposed in [`LaneDepths`] so an overloaded carrier is visible.
mod deadlines;
mod durable_lane;
pub(crate) mod membership_journal;
use connect_session_runtime::{
    route, AdmitOutcome, ConnectionId, CutAttempt, CutOutcome, CutPlan, CutRefusal, Dispatch,
    Effect, MoveError, MoveRequest, OriginalId, ParticipantId, Receipt, Runtime, RuntimeError,
    Session, SessionKey, SlotRef, TrackId, TrackKey,
};
use durable_lane::store_worker;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;

/// The result of one durable write, as the Store worker reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DurableOutcome {
    Committed,
    /// The Store definitely refused the write; nothing was recorded.
    Refused,
    /// The write may or may not have committed. Retry the same original.
    Unknown,
    /// The accepted original is still waiting for an adapter outcome.
    /// Its exact ticket moved from the queue to the pending settlement.
    Deferred,
    /// The terminal turn reached the writer before its reservation.
    /// The ordered lane retains this ticket until RecordIntent arrives.
    AwaitingIntent,
}

/// The answer to an admission. Its effects have already been routed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Admitted {
    Accepted,
    /// Admission row selected by the owner for a reserved consultation
    /// transfer, captured in the admission turn before readiness advances it.
    Linked(&'static str),
    /// The same original with the same intent: its current receipt.
    Replay(Receipt),
}

/// What the embedding service supplies. `media`, `cut` and `notice` must
/// enqueue and return; `durable` runs on the ordered Store worker's blocking
/// thread and may wait for SQL.
pub(crate) trait Carriers: Send + Sync + 'static {
    // Only a replacement carrier can install an outstanding finish.
    fn resume_finish(&self, _original: OriginalId, _accepted: durable_sink::AcceptedRef) {
        unreachable!("a carrier without retained finishes cannot resume one")
    }
    fn progress(&self) -> Option<Arc<connect_durable::WriteProgress>> {
        None
    }
    fn media(&self, slot: SlotRef, effect: Effect);
    /// Apply one guarded cut plan. The adapter reports the physical result
    /// with [`SessionRuntime::complete_cut`].
    fn cut(&self, slot: SlotRef, plan: CutPlan);
    fn durable(
        &self,
        slot: SlotRef,
        effect: &Effect,
        ticket: &mut Option<terminal::Ticket>,
    ) -> DurableOutcome;
    fn notice(&self, slot: SlotRef, effect: Effect);
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LaneDepths {
    pub(crate) media: u64,
    pub(crate) owner: u64,
    pub(crate) store: u64,
    pub(crate) notice: u64,
}

#[derive(Default)]
struct Depths {
    // Deduplicate admission hints while the writer is blocked. Neither a
    // hint nor its removal establishes ownership of the original.
    waking: std::sync::Mutex<std::collections::HashSet<(SlotRef, OriginalId)>>,
    media: AtomicU64,
    owner: AtomicU64,
    store: AtomicU64,
    notice: AtomicU64,
}

enum StoreWork {
    Resume(OriginalId, Box<durable_sink::AcceptedRef>),
    Wake(SlotRef, OriginalId),
    Effect(SlotRef, Effect, Option<terminal::Ticket>),
}

/// Lane senders. Sending never waits: each lane is drained by its own worker.
struct Lanes {
    media: UnboundedSender<(SlotRef, Effect)>,
    owner: UnboundedSender<(SlotRef, OriginalId)>,
    store: UnboundedSender<StoreWork>,
    settlements: Arc<terminal::Settlements>,
    notice: UnboundedSender<(SlotRef, Effect)>,
    depths: Arc<Depths>,
}

impl Dispatch for Lanes {
    fn media(&self, slot: SlotRef, effect: Effect) {
        if self.media.send((slot, effect)).is_ok() {
            self.depths.media.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn runnable(&self, slot: SlotRef, original: OriginalId) {
        if self.owner.send((slot, original)).is_ok() {
            self.depths.owner.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn store(&self, slot: SlotRef, effect: Effect) {
        let ticket = self.settlements.register(slot, &effect);
        if self
            .store
            .send(StoreWork::Effect(slot, effect, ticket))
            .is_ok()
        {
            self.depths.store.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn notice(&self, slot: SlotRef, effect: Effect) {
        if self.notice.send((slot, effect)).is_ok() {
            self.depths.notice.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl SessionRuntime {
    /// An authenticated duplicate can wake an unanswered reservation. A
    /// delayed hint never authorizes a second admission or a new ticket.
    fn wake_reservation(&self, slot: SlotRef, original: &OriginalId) {
        let mut waking = self
            .lanes
            .depths
            .waking
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let key = (slot, original.clone());
        if waking.insert(key.clone())
            && self
                .lanes
                .store
                .send(StoreWork::Wake(slot, original.clone()))
                .is_err()
        {
            waking.remove(&key);
        }
    }

    /// The same worker that issued the first write owns every continuation.
    /// Shutdown waits for a resumed writer already inside the commit.
    fn resume_finish(&self, original: OriginalId, accepted: durable_sink::AcceptedRef) {
        if !self.stop.is_cancelled() {
            self.lanes.depths.store.fetch_add(1, Ordering::Relaxed);
            if self
                .lanes
                .store
                .send(StoreWork::Resume(original, Box::new(accepted)))
                .is_err()
            {
                self.lanes.depths.store.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

/// Why a registry projection did not reach the runtime.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ProjectError {
    Runtime(RuntimeError),
    /// The Session gate refused the attachment.
    Refused(MoveError),
}

impl From<RuntimeError> for ProjectError {
    fn from(error: RuntimeError) -> Self {
        Self::Runtime(error)
    }
}

pub(crate) struct SessionRuntime {
    end_holds: Arc<ending::EndHolds>,
    /// The service retains at most this many answered operations, in
    /// addition to pending originals and unresolved physical obligations.
    receipt_capacity: usize,
    runtime: Arc<Runtime>,
    pub(crate) membership: std::sync::OnceLock<membership_journal::Writer>,
    lanes: Lanes,
    clock: tokio::time::Instant,
    deadlines: deadlines::Deadlines,
    stop: CancellationToken,
    /// Lane workers and the timer; joined at shutdown, never detached.
    workers: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// RT-6 step 4a: owner versus Store decisions on followed replacements.
    pub(crate) agreement: shadow_replace::Agreement,
    pub(crate) status: shadow_status::StatusShadow,
    /// The authenticated identity behind each attached connection, projected
    /// with the attachment so a switched command authorizes from memory, and
    /// the public connection ID each runtime attachment answers to.
    owners: std::sync::Mutex<Projections>,
    joins: terminal::Joins,
    publications: publications::Publications,
    /// Published roster handoff cuts by Store record, until their signed
    /// commit or failure: the reservation that commit may record.
    pub(crate) handoff_reservations:
        std::sync::Mutex<std::collections::HashMap<String, shadow_replace::HandoffReservation>>,
}

/// One attachment as the registry projects it, native or phone: the
/// Session gate's permit, the identity and public ID behind it, and the
/// participant's Session role. One value, so no attach path can project an
/// attachment without its role.
pub(crate) struct Attachment<'a> {
    pub(crate) key: SessionKey,
    pub(crate) connection: ConnectionId,
    pub(crate) participant: ParticipantId,
    pub(crate) membership_epoch: u64,
    pub(crate) public: &'a str,
    pub(crate) conversation: &'a str,
    pub(crate) topology_revision: u64,
    pub(crate) identity: &'a str,
    pub(crate) role: &'a str,
}

mod attachments;
pub(crate) use attachments::NativeAttachment;
mod projections;
pub(crate) mod publications;
mod terminal;
use projections::Projections;
pub(crate) use terminal::Retirement as OfferRetirement;

impl SessionRuntime {
    #[cfg(test)]
    pub(crate) fn start(
        shards: usize,
        receipt_capacity: usize,
        carriers: Arc<dyn Carriers>,
        stop: CancellationToken,
    ) -> Arc<Self> {
        Self::with_model(
            crate::RuntimeModel::compiled(),
            shards,
            receipt_capacity,
            carriers,
            stop,
            Default::default(),
        )
    }

    /// Start the lane workers and shard timers on the current Tokio runtime.
    pub(crate) fn with_model(
        model: crate::RuntimeModel,
        shards: usize,
        receipt_capacity: usize,
        carriers: Arc<dyn Carriers>,
        stop: CancellationToken,
        end_holds: Arc<ending::EndHolds>,
    ) -> Arc<Self> {
        let (media_tx, media_rx) = unbounded_channel();
        let (owner_tx, owner_rx) = unbounded_channel();
        let (store_tx, store_rx) = unbounded_channel();
        let (notice_tx, notice_rx) = unbounded_channel();
        let depths = Arc::new(Depths::default());
        let runtime = Arc::new(Runtime::with_model(model, shards, receipt_capacity));
        let this = Arc::new(Self {
            end_holds,
            receipt_capacity: receipt_capacity.max(1),
            deadlines: deadlines::Deadlines::new(runtime.shard_count()),
            joins: terminal::Joins::new(runtime.shard_count()),
            runtime,
            membership: Default::default(),
            lanes: Lanes {
                media: media_tx,
                owner: owner_tx,
                store: store_tx,
                settlements: Default::default(),
                notice: notice_tx,
                depths: depths.clone(),
            },
            clock: tokio::time::Instant::now(),
            stop: stop.clone(),
            agreement: Default::default(),
            status: Default::default(),
            owners: Default::default(),
            publications: Default::default(),
            handoff_reservations: Default::default(),
            workers: std::sync::Mutex::new(Vec::new()),
        });
        let mut handles = Vec::with_capacity(4 + this.runtime.shard_count());
        handles.push(tokio::spawn(media_worker(
            media_rx,
            carriers.clone(),
            depths.clone(),
            stop.clone(),
        )));
        handles.push(tokio::spawn(notice_worker(
            notice_rx,
            carriers.clone(),
            depths.clone(),
            stop.clone(),
        )));
        handles.push(tokio::spawn(owner_worker(
            Arc::downgrade(&this).into(),
            owner_rx,
            carriers.clone(),
            depths.clone(),
            stop.clone(),
        )));
        handles.push(tokio::spawn(store_worker(
            Arc::downgrade(&this).into(),
            store_rx,
            carriers,
            depths,
            stop.clone(),
        )));
        this.deadlines.spawn(&this, &mut handles);
        *this.workers.lock().unwrap_or_else(|p| p.into_inner()) = handles;
        this
    }

    /// Stop every lane worker and the timer and join them by `deadline`.
    /// Queued effects are dropped: the owner is going away with its Sessions.
    pub(crate) async fn shutdown_until(&self, deadline: tokio::time::Instant) -> bool {
        self.stop.cancel();
        let handles = std::mem::take(&mut *self.workers.lock().unwrap_or_else(|p| p.into_inner()));
        let mut joined = true;
        for handle in handles {
            joined &= matches!(tokio::time::timeout_at(deadline, handle).await, Ok(Ok(())));
        }
        joined
    }

    /// Monotonic owner ticks: milliseconds since this owner started.
    pub(crate) fn now(&self) -> u64 {
        self.clock.elapsed().as_millis() as u64
    }

    pub(crate) fn bind_video_drain(
        &self,
        slot: SlotRef,
        attempt: &connect_session_runtime::CutAttempt,
        until: tokio::time::Instant,
    ) -> bool {
        let limit = until.saturating_duration_since(self.clock).as_millis() as u64;
        self.turn(slot, |s| (s.bind_video_drain(attempt, limit), Vec::new()))
            .unwrap_or(false)
    }

    // Observe only an existing physical retirement, even while shutdown
    // refuses new commands. The shard checks the publication stamp again.
    pub(crate) fn finish_video_drain(
        &self,
        slot: SlotRef,
        attempt: &connect_session_runtime::CutAttempt,
        reason: connect_session_runtime::RetireReason,
        presentation: TrackId,
    ) {
        let track = TrackKey {
            track: presentation,
            direction: connect_session_runtime::Direction::Receive,
        };
        let _ = self.apply_turn(slot, |s| {
            let effects = s.finish_video_drain(attempt, reason, &[track], self.now());
            ((), effects)
        });
    }

    pub(crate) fn depths(&self) -> LaneDepths {
        let d = &self.lanes.depths;
        LaneDepths {
            media: d.media.load(Ordering::Relaxed),
            owner: d.owner.load(Ordering::Relaxed),
            store: d.store.load(Ordering::Relaxed),
            notice: d.notice.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn open(&self, key: SessionKey) -> Result<SlotRef, RuntimeError> {
        self.end_holds.open(&self.runtime, key)
    }

    pub(crate) fn resolve(&self, key: &SessionKey) -> Result<SlotRef, RuntimeError> {
        self.runtime.resolve(key)
    }

    pub(crate) fn key(&self, slot: SlotRef) -> Result<SessionKey, RuntimeError> {
        self.runtime.key(slot)
    }

    /// Project the already-authorized public revision and exact membership.
    /// Retain revocations if the participant has since lost its permit.
    fn project_admission(
        s: &mut Session,
        participant: &ParticipantId,
        epoch: u64,
        conversation: &str,
        revision: u64,
    ) -> (Result<(), MoveError>, Vec<Effect>) {
        if s.has_membership_owner() {
            return (
                s.check_member_device(participant, epoch, conversation, revision, None),
                Vec::new(),
            );
        }
        let mut effects = match s.project_topology(conversation, revision) {
            Ok(effects) => effects,
            Err(refused) => return (Err(refused), Vec::new()),
        };
        let accepted = s
            .project_permit(participant, epoch)
            .map(|more| effects.extend(more));
        (accepted, effects)
    }

    /// The Session's lock-free published routes.
    pub(crate) fn route_view(
        &self,
        slot: SlotRef,
    ) -> Result<std::sync::Arc<connect_session_runtime::RouteView>, RuntimeError> {
        self.runtime.read(slot, |s| s.route_view())
    }

    /// Projection: one receiver's complete programme.
    pub(crate) fn project_programme(
        &self,
        slot: SlotRef,
        receiver: &ConnectionId,
        sources: &[(ConnectionId, TrackId)],
    ) -> Result<Result<(), MoveError>, RuntimeError> {
        self.turn(slot, |s| match s.set_programme(receiver, sources) {
            Ok(effects) => (Ok(()), effects),
            Err(error) => (Err(error), Vec::new()),
        })
    }

    /// One owner turn; its effects are routed after the shard lock is released.
    pub(crate) fn turn<T>(
        &self,
        slot: SlotRef,
        f: impl FnOnce(&mut Session) -> (T, Vec<Effect>),
    ) -> Result<T, RuntimeError> {
        if self.stop.is_cancelled() {
            return Err(RuntimeError::Stale);
        }
        self.apply_turn(slot, f)
    }

    /// The canonical drain stops new commands before joining its physical
    /// workers. Their original tickets still need a final release observation.
    /// This entry point cannot create an offer, attach media or activate it.
    pub(crate) fn release_offer(
        &self,
        slot: SlotRef,
        ticket: &connect_session_runtime::Negotiation,
    ) -> Result<connect_session_runtime::connection::Observed, RuntimeError> {
        self.apply_turn(slot, |session| {
            let observed = session.release_offer(ticket);
            if matches!(
                observed,
                connect_session_runtime::connection::Observed::Applied(_)
            ) {
                self.joins.released(slot, ticket);
            }
            (observed, Vec::new())
        })
    }

    fn apply_turn<T>(
        &self,
        slot: SlotRef,
        f: impl FnOnce(&mut Session) -> (T, Vec<Effect>),
    ) -> Result<T, RuntimeError> {
        let (((value, effects), release, joined), changed) =
            self.runtime
                .turn_with_deadline(slot, self.now(), |session| {
                    let before = session.delivery_fence().map(|(_, generation)| generation);
                    let (value, mut effects) = f(session);
                    // Whatever this turn changed, it may have taken away one
                    // of the people of a private consultation.
                    effects.extend(session.consultations_changed());
                    // Invalidate a queued join under the same owner turn as the
                    // fence. Observation snapshots also take owner before queue.
                    // A slow adapter join cannot delay the actual grace deadline.
                    if let (Some(previous), Some((sid, now))) = (before, session.delivery_fence()) {
                        if previous != now {
                            if let Some(writer) = self.membership.get() {
                                writer.delivery.fence_observations(sid.as_str());
                            }
                        }
                    }
                    (
                        (value, effects),
                        session.can_release() && !session.membership_holds_slot(),
                        session.awaiting_terminal_commit()
                            || (session.can_release() && session.membership_holds_slot()),
                    )
                })?;
        if changed {
            self.deadlines.wake(slot.shard());
        }
        route(&self.lanes, slot, effects);
        if joined {
            // Physical absence permits the terminal write, not slot reuse.
            self.joins.physical_joined(slot);
        }
        if release {
            // A simultaneous terminal command can close the slot first.
            // Its generation check prevents either side touching a successor.
            match self.retire_slot(slot, true) {
                Ok(()) | Err(RuntimeError::Stale) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(value)
    }

    pub(crate) fn read<T>(
        &self,
        slot: SlotRef,
        f: impl FnOnce(&Session) -> T,
    ) -> Result<T, RuntimeError> {
        self.runtime.read(slot, f)
    }

    /// Admit a move; its intent record, preparation and deadline are routed.
    pub(crate) fn admit(
        &self,
        slot: SlotRef,
        request: MoveRequest,
    ) -> Result<Result<Admitted, MoveError>, RuntimeError> {
        self.admit_linked(slot, request, None)
    }

    fn admit_linked(
        &self,
        slot: SlotRef,
        request: MoveRequest,
        link: Option<&OriginalId>,
    ) -> Result<Result<Admitted, MoveError>, RuntimeError> {
        self.turn(slot, |s| {
            let linked = link.map(|_| request.original.clone());
            let result = match link {
                Some(consultation) => s.follow_consultation_transfer(request, consultation),
                None => s.admit(request),
            };
            match result {
                Ok(AdmitOutcome::Accepted(effects)) => {
                    let answer = linked
                        .as_ref()
                        .and_then(|id| s.move_transition(id))
                        .map_or(Admitted::Accepted, Admitted::Linked);
                    (Ok(answer), effects)
                }
                Ok(AdmitOutcome::Replay(receipt)) => (Ok(Admitted::Replay(receipt)), Vec::new()),
                Err(error) => (Err(error), Vec::new()),
            }
        })
    }

    /// Ordinary status: the owner's receipt index, no Store access.
    pub(crate) fn receipt(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Result<Option<Receipt>, RuntimeError> {
        self.read(slot, |s| s.receipt(original).cloned())
    }

    /// One adapter readiness observation for a candidate track.
    pub(crate) fn observe_ready(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        track: &TrackKey,
        generation: u64,
    ) -> Result<connect_session_runtime::ReadyOutcome, RuntimeError> {
        self.turn(slot, |s| s.observe_ready(original, track, generation))
    }

    pub(crate) fn prepare_refused(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Result<(), RuntimeError> {
        self.turn(slot, |s| ((), s.prepare_refused(original)))
    }

    /// The adapter's physical publication result for a plan it was given.
    pub(crate) fn complete_cut(
        &self,
        slot: SlotRef,
        attempt: &CutAttempt,
        outcome: CutOutcome,
    ) -> Result<Result<(), MoveError>, RuntimeError> {
        let now = self.now();
        self.turn(slot, |s| match s.complete_cut(attempt, outcome, now) {
            Ok(effects) => (Ok(()), effects),
            Err(error) => (Err(error), Vec::new()),
        })
    }

    /// The successor presented these tracks (for example a signed takeover).
    pub(crate) fn presented(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        tracks: &[TrackKey],
    ) -> Result<(), RuntimeError> {
        self.turn(slot, |s| ((), s.presented(original, tracks)))
    }

    pub(crate) fn cancel(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Result<Result<(), MoveError>, RuntimeError> {
        self.turn(slot, |s| match s.cancel(original) {
            Ok(effects) => (Ok(()), effects),
            Err(error) => (Err(error), Vec::new()),
        })
    }

    /// End and remove a Session; its fences and settlements are routed.
    pub(crate) fn close(&self, slot: SlotRef) -> Result<(), RuntimeError> {
        self.retire_slot(slot, false)
    }

    fn retire_slot(&self, slot: SlotRef, observed: bool) -> Result<(), RuntimeError> {
        let (effects, changed) = self.runtime.close_with_deadline(slot)?;
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .release_slot(slot);
        self.publications.close(slot);
        if changed {
            self.deadlines.wake(slot.shard());
        }
        route(&self.lanes, slot, effects);
        self.joins.retired(slot, observed);
        Ok(())
    }

    /// The owner worker: a runnable move takes its guarded cut decision in a
    /// turn of its own, then the plan goes to the adapter.
    fn runnable(&self, slot: SlotRef, original: &OriginalId) -> Option<CutPlan> {
        let now = self.now();
        match self.turn(slot, |s| (s.begin_cut(original, now), Vec::new())) {
            Ok(Ok(plan)) => Some(plan),
            Ok(Err(refusal)) => {
                tracing::debug!(target: "connect_service::session_runtime",
                    refusal = refusal_label(refusal), "Runnable move did not cut");
                None
            }
            Err(_) => None,
        }
    }

    /// Feed one durable completion back to the owner.
    fn durable_done(&self, slot: SlotRef, effect: &Effect, outcome: DurableOutcome) {
        let Effect::RecordIntent { original, .. } = effect else {
            return;
        };
        let _ = match outcome {
            DurableOutcome::Committed => self.turn(slot, |s| ((), s.reserved(original))),
            // ORCH-REPLACE/abort-reserve consumes the definite answer.
            // Neither the owner nor the writer requested cancellation.
            DurableOutcome::Refused => self.turn(slot, |s| ((), s.reserve_refused(original))),
            // The worker still owns this exact reservation.
            DurableOutcome::Unknown | DurableOutcome::Deferred | DurableOutcome::AwaitingIntent => {
                return
            }
        };
    }
}

fn refusal_label(refusal: CutRefusal) -> &'static str {
    match refusal {
        CutRefusal::NotReady => "not-ready",
        CutRefusal::InFlight => "in-flight",
        CutRefusal::NotPreparing => "not-preparing",
        CutRefusal::Expired => "expired",
        CutRefusal::Changed => "changed",
    }
}

async fn media_worker(
    mut rx: UnboundedReceiver<(SlotRef, Effect)>,
    carriers: Arc<dyn Carriers>,
    depths: Arc<Depths>,
    stop: CancellationToken,
) {
    loop {
        let next =
            tokio::select! { biased; _ = stop.cancelled() => None, next = rx.recv() => next };
        let Some((slot, effect)) = next else { return };
        depths.media.fetch_sub(1, Ordering::Relaxed);
        carriers.media(slot, effect);
    }
}

async fn notice_worker(
    mut rx: UnboundedReceiver<(SlotRef, Effect)>,
    carriers: Arc<dyn Carriers>,
    depths: Arc<Depths>,
    stop: CancellationToken,
) {
    loop {
        let next =
            tokio::select! { biased; _ = stop.cancelled() => None, next = rx.recv() => next };
        let Some((slot, effect)) = next else { return };
        depths.notice.fetch_sub(1, Ordering::Relaxed);
        carriers.notice(slot, effect);
    }
}

async fn owner_worker(
    owner: crate::back_reference::BackRef<SessionRuntime>,
    mut rx: UnboundedReceiver<(SlotRef, OriginalId)>,
    carriers: Arc<dyn Carriers>,
    depths: Arc<Depths>,
    stop: CancellationToken,
) {
    loop {
        let next =
            tokio::select! { biased; _ = stop.cancelled() => None, next = rx.recv() => next };
        let Some((slot, original)) = next else { return };
        depths.owner.fetch_sub(1, Ordering::Relaxed);
        let Some(owner) = owner.upgrade() else { return };
        if let Some(plan) = owner.runnable(slot, &original) {
            carriers.cut(slot, plan);
        }
    }
}

/// Observation-only carriers while the Store path still decides (RT-6 steps
/// 2 and 4a). Effects are counted and otherwise ignored; the only owner moves
/// are replacements the Store has already reserved (see `shadow_replace`).
#[derive(Default)]
pub(crate) struct ShadowCarriers {
    pub(crate) media: AtomicU64,
    pub(crate) cuts: AtomicU64,
    pub(crate) durable: AtomicU64,
    pub(crate) notices: AtomicU64,
}

impl Carriers for ShadowCarriers {
    fn media(&self, _slot: SlotRef, _effect: Effect) {
        self.media.fetch_add(1, Ordering::Relaxed);
    }
    fn cut(&self, _slot: SlotRef, _plan: CutPlan) {
        self.cuts.fetch_add(1, Ordering::Relaxed);
    }
    fn durable(
        &self,
        _slot: SlotRef,
        _effect: &Effect,
        _ticket: &mut Option<terminal::Ticket>,
    ) -> DurableOutcome {
        self.durable.fetch_add(1, Ordering::Relaxed);
        // A followed move is admitted only after the Store path has recorded
        // its reservation, so the owner's intent record is already durable.
        DurableOutcome::Committed
    }
    fn notice(&self, _slot: SlotRef, _effect: Effect) {
        self.notices.fetch_add(1, Ordering::Relaxed);
    }
}

/// The owner's key for a registered native connection. The tenant comes from
/// the authenticated principal; an untenanted principal shares one key space.
pub(crate) fn session_key(tenant: Option<&str>, session: &str) -> Option<SessionKey> {
    Some(SessionKey {
        tenant: connect_session_runtime::TenantId::new(tenant.unwrap_or("default")).ok()?,
        session: connect_session_runtime::SessionId::new(session).ok()?,
    })
}

pub(crate) mod durable_binding;
pub(crate) mod durable_keys;
pub(crate) mod durable_open;
pub(crate) mod durable_sink;
pub(crate) mod effect_entry;
pub(crate) mod ending;
pub(crate) mod offer_journal;
#[cfg(test)]
mod operation_wire_fixture;
pub(crate) mod replace;
mod replace_access;
pub(crate) mod replace_finish;
pub(crate) mod replace_media_adapter;
pub(crate) mod replace_media_policy;
pub(crate) mod replace_participant_control;
pub(crate) mod replace_preparation;
pub(crate) mod replace_probe;
pub(crate) mod replace_recovery;
pub(crate) mod replace_submit;
pub(crate) mod replace_wiring;
pub(crate) mod routed_carriers;
pub(crate) mod shadow_replace;
pub(crate) mod shadow_status;

#[cfg(test)]
mod tests;
