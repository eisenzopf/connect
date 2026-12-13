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
use connect_session_runtime::{
    route, AdmitOutcome, ConnectionId, CutOutcome, CutPlan, CutRefusal, Dispatch, Effect,
    MoveError, MoveRequest, OriginalId, ParticipantId, Receipt, Runtime, RuntimeError, Session,
    SessionKey, SlotRef, TrackId, TrackKey,
};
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
}

/// The answer to an admission. Its effects have already been routed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Admitted {
    Accepted,
    /// The same original with the same intent: its current receipt.
    Replay(Receipt),
}

/// What the embedding service supplies. `media`, `cut` and `notice` must
/// enqueue and return; `durable` runs on the ordered Store worker's blocking
/// thread and may wait for SQL.
pub(crate) trait Carriers: Send + Sync + 'static {
    fn media(&self, slot: SlotRef, effect: Effect);
    /// Apply one guarded cut plan. The adapter reports the physical result
    /// with [`SessionRuntime::complete_cut`].
    fn cut(&self, slot: SlotRef, plan: CutPlan);
    fn durable(&self, slot: SlotRef, effect: &Effect) -> DurableOutcome;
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
    media: AtomicU64,
    owner: AtomicU64,
    store: AtomicU64,
    notice: AtomicU64,
}

enum StoreWork {
    Effect(SlotRef, Effect),
}

/// Lane senders. Sending never waits: each lane is drained by its own worker.
struct Lanes {
    media: UnboundedSender<(SlotRef, Effect)>,
    owner: UnboundedSender<(SlotRef, OriginalId)>,
    store: UnboundedSender<StoreWork>,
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
        if self.store.send(StoreWork::Effect(slot, effect)).is_ok() {
            self.depths.store.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn notice(&self, slot: SlotRef, effect: Effect) {
        if self.notice.send((slot, effect)).is_ok() {
            self.depths.notice.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Bounded retry for a durable write whose outcome is unknown. The same
/// original is retried; the Store write is idempotent under it.
const DURABLE_UNKNOWN_RETRIES: u32 = 3;
const DURABLE_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(20);
/// Deadline resolution of the owner's timer queue.
const TICK: std::time::Duration = std::time::Duration::from_millis(5);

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
    runtime: Runtime,
    lanes: Lanes,
    clock: std::time::Instant,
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
    pub(crate) identity: &'a str,
    pub(crate) role: &'a str,
}

/// One attached connection as the registry projected it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Attached {
    pub(crate) runtime: ConnectionId,
    pub(crate) identity: Arc<str>,
    pub(crate) slot: SlotRef,
}

#[derive(Default)]
struct Projections {
    by_runtime: std::collections::HashMap<ConnectionId, (Arc<str>, Arc<str>, SlotRef)>,
    by_public: std::collections::HashMap<Arc<str>, ConnectionId>,
    /// The Session role of the participant behind each attachment, as the
    /// registry's authorized membership read projected it (the same
    /// boundary exception as the permit's epoch).
    roles: std::collections::HashMap<ConnectionId, Arc<str>>,
}

impl Projections {
    /// The attachment ended: its owner, public ID and role go.
    fn remove(&mut self, connection: &ConnectionId) {
        self.roles.remove(connection);
        self.remove_owner(connection);
    }

    /// Re-projecting the owner keeps the projected role.
    fn remove_owner(&mut self, connection: &ConnectionId) {
        if let Some((_, public, _)) = self.by_runtime.remove(connection) {
            if self.by_public.get(&public) == Some(connection) {
                self.by_public.remove(&public);
            }
        }
    }
}

impl SessionRuntime {
    /// Create the owner and start its four lane workers and its timer on the
    /// current tokio runtime. Workers stop when `stop` is cancelled.
    pub(crate) fn start(
        shards: usize,
        receipt_capacity: usize,
        carriers: Arc<dyn Carriers>,
        stop: CancellationToken,
    ) -> Arc<Self> {
        let (media_tx, media_rx) = unbounded_channel();
        let (owner_tx, owner_rx) = unbounded_channel();
        let (store_tx, store_rx) = unbounded_channel();
        let (notice_tx, notice_rx) = unbounded_channel();
        let depths = Arc::new(Depths::default());
        let this = Arc::new(Self {
            runtime: Runtime::new(shards, receipt_capacity),
            lanes: Lanes {
                media: media_tx,
                owner: owner_tx,
                store: store_tx,
                notice: notice_tx,
                depths: depths.clone(),
            },
            clock: std::time::Instant::now(),
            stop: stop.clone(),
            agreement: Default::default(),
            status: Default::default(),
            owners: Default::default(),
            workers: std::sync::Mutex::new(Vec::new()),
        });
        let mut handles = Vec::with_capacity(5);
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
            Arc::downgrade(&this),
            owner_rx,
            carriers.clone(),
            depths.clone(),
            stop.clone(),
        )));
        handles.push(tokio::spawn(store_worker(
            Arc::downgrade(&this),
            store_rx,
            carriers,
            depths,
            stop.clone(),
        )));
        handles.push(tokio::spawn(timer(Arc::downgrade(&this), stop)));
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
        self.runtime.open(key)
    }

    pub(crate) fn resolve(&self, key: &SessionKey) -> Result<SlotRef, RuntimeError> {
        self.runtime.resolve(key)
    }

    /// Projection from the connection registry: admit a device attachment,
    /// opening the Session's owner on first use. The Store path authorized
    /// the participant, so its permit is projected first (boundary exception
    /// until the service joins through the membership owner). Re-projecting
    /// the same attachment is not an error; any other refusal is returned.
    pub(crate) fn project_attach(
        &self,
        key: SessionKey,
        connection: ConnectionId,
        participant: ParticipantId,
        membership_epoch: u64,
    ) -> Result<SlotRef, ProjectError> {
        let slot = match self.runtime.resolve(&key) {
            Ok(slot) => slot,
            Err(RuntimeError::UnknownSession) => match self.runtime.open(key.clone()) {
                Ok(slot) => slot,
                Err(RuntimeError::AlreadyOpen) => self.runtime.resolve(&key)?,
                Err(error) => return Err(error.into()),
            },
            Err(error) => return Err(error.into()),
        };
        self.turn(slot, |s| {
            let effects = match s.project_permit(&participant, membership_epoch) {
                Ok(effects) => effects,
                Err(refused) => return (Err(refused), Vec::new()),
            };
            match s.attach(connection, participant) {
                Ok(_) | Err(MoveError::Conflict) => (Ok(()), effects),
                Err(refused) => (Err(refused), effects),
            }
        })?
        .map_err(ProjectError::Refused)?;
        Ok(slot)
    }

    /// Projection of one attachment with its owner, public ID and Session
    /// role (native attach in canonical_media; phone attach paths call the
    /// same, so a phone-source replace carries its role too).
    pub(crate) fn project_attachment(&self, a: Attachment<'_>) -> Result<SlotRef, ProjectError> {
        let slot = self.project_attach(
            a.key,
            a.connection.clone(),
            a.participant,
            a.membership_epoch,
        )?;
        self.project_owner(a.connection.clone(), a.public, a.identity, slot);
        self.project_role(a.connection, a.role);
        Ok(slot)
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

    /// Projection: the identity that authenticated `connection`, the public
    /// connection ID it answers to and the Session it is attached in.
    pub(crate) fn project_owner(
        &self,
        connection: ConnectionId,
        public: &str,
        identity: &str,
        slot: SlotRef,
    ) {
        let mut projections = self.owners.lock().unwrap_or_else(|p| p.into_inner());
        projections.remove_owner(&connection);
        let public: Arc<str> = public.into();
        projections
            .by_public
            .insert(public.clone(), connection.clone());
        projections
            .by_runtime
            .insert(connection, (identity.into(), public, slot));
    }

    /// Projection: the Session role of the participant behind `connection`
    /// (for example `observer`). Never taken from a request or from the
    /// attachment's presence.
    pub(crate) fn project_role(&self, connection: ConnectionId, role: &str) {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .roles
            .insert(connection, role.into());
    }

    /// The Session role projected for an attached connection, from memory.
    pub(crate) fn role_of(&self, connection: &ConnectionId) -> Option<Arc<str>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .roles
            .get(connection)
            .cloned()
    }

    /// The identity behind an attached connection, from memory.
    pub(crate) fn owner_of(&self, connection: &ConnectionId) -> Option<Arc<str>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_runtime
            .get(connection)
            .map(|(identity, _, _)| identity.clone())
    }

    /// The public connection ID an attached runtime connection answers to,
    /// from memory.
    pub(crate) fn public_of(&self, connection: &ConnectionId) -> Option<Arc<str>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_runtime
            .get(connection)
            .map(|(_, public, _)| public.clone())
    }

    /// The runtime attachment a public connection ID names, from memory.
    pub(crate) fn attached(&self, public: &str) -> Option<Attached> {
        let projections = self.owners.lock().unwrap_or_else(|p| p.into_inner());
        let runtime = projections.by_public.get(public)?;
        let (identity, _, slot) = projections.by_runtime.get(runtime)?;
        Some(Attached {
            runtime: runtime.clone(),
            identity: identity.clone(),
            slot: *slot,
        })
    }

    /// Projection: the attachment's connection ended.
    pub(crate) fn project_detach(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
    ) -> Result<(), RuntimeError> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(connection);
        self.turn(slot, |s| ((), s.detach(connection)))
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
        let (value, effects) = self.runtime.turn(slot, self.now(), f)?;
        route(&self.lanes, slot, effects);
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
        self.turn(slot, |s| match s.admit(request) {
            Ok(AdmitOutcome::Accepted(effects)) => (Ok(Admitted::Accepted), effects),
            Ok(AdmitOutcome::Replay(receipt)) => (Ok(Admitted::Replay(receipt)), Vec::new()),
            Err(error) => (Err(error), Vec::new()),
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
        original: &OriginalId,
        outcome: CutOutcome,
    ) -> Result<Result<(), MoveError>, RuntimeError> {
        let now = self.now();
        self.turn(slot, |s| match s.complete_cut(original, outcome, now) {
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
        let effects = self.runtime.close(slot)?;
        route(&self.lanes, slot, effects);
        Ok(())
    }

    fn tick(&self) -> Result<(), RuntimeError> {
        for (slot, effects) in self.runtime.fire_due(self.now())? {
            route(&self.lanes, slot, effects);
        }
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
            // A reservation that cannot be recorded never prepares or cuts.
            DurableOutcome::Refused | DurableOutcome::Unknown => {
                self.turn(slot, |s| ((), s.cancel(original).unwrap_or_default()))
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
    owner: std::sync::Weak<SessionRuntime>,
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

/// One ordered durable writer. Each write runs on a blocking thread after
/// its turn returned; its completion is a later turn.
async fn store_worker(
    owner: std::sync::Weak<SessionRuntime>,
    mut rx: UnboundedReceiver<StoreWork>,
    carriers: Arc<dyn Carriers>,
    depths: Arc<Depths>,
    stop: CancellationToken,
) {
    loop {
        let next =
            tokio::select! { biased; _ = stop.cancelled() => None, next = rx.recv() => next };
        let Some(StoreWork::Effect(slot, effect)) = next else {
            return;
        };
        depths.store.fetch_sub(1, Ordering::Relaxed);
        let mut effect = effect;
        let mut attempt = 0;
        let outcome = loop {
            let carrier = carriers.clone();
            let written = tokio::task::spawn_blocking(move || {
                let outcome = carrier.durable(slot, &effect);
                (effect, outcome)
            })
            .await;
            let Ok((written, outcome)) = written else {
                return;
            };
            effect = written;
            if outcome != DurableOutcome::Unknown || attempt >= DURABLE_UNKNOWN_RETRIES {
                break outcome;
            }
            // Retry the same effect under the same original.
            attempt += 1;
            tokio::select! { biased;
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(DURABLE_RETRY_DELAY) => {}
            }
        };
        let Some(owner) = owner.upgrade() else { return };
        owner.durable_done(slot, &effect, outcome);
    }
}

async fn timer(owner: std::sync::Weak<SessionRuntime>, stop: CancellationToken) {
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! { biased;
            _ = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        let Some(owner) = owner.upgrade() else { return };
        if owner.tick().is_err() {
            return;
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
    fn durable(&self, _slot: SlotRef, _effect: &Effect) -> DurableOutcome {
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
pub(crate) mod replace;
pub(crate) mod replace_finish;
pub(crate) mod replace_media_adapter;
pub(crate) mod replace_recovery;
pub(crate) mod replace_submit;
pub(crate) mod replace_wiring;
pub(crate) mod routed_carriers;
pub(crate) mod shadow_replace;
pub(crate) mod shadow_status;

#[cfg(test)]
mod tests;
