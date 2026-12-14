//! One live Session: its attachments, the directed subscriptions between them,
//! membership epochs, in-flight moves and current receipts.
//!
//! Every method is one bounded synchronous step. None waits, performs I/O or
//! touches storage. Work is proportional to the named attachments and their
//! edges, never to the size of the deployment.
use crate::ids::{ConnectionId, OriginalId, ParticipantId, TrackId};
use crate::moves::{
    CutOutcome, CutPlan, CutRefusal, Disposition, Expected, Move, MovePhase, MoveRequest,
    MoveVariant, Readiness, ReadyOutcome, RetireReason, TimerKind,
};
use crate::receipts::{Admission, Receipt, ReceiptIndex, ReceiptState};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Direction relative to the attachment: `Send` is the device's uplink into
/// the Session, `Receive` is media delivered to the device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Direction {
    Send,
    Receive,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TrackKey {
    pub track: TrackId,
    pub direction: Direction,
}

/// One directed subscription: `receiver` gets `source`'s `track`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Edge {
    pub source: ConnectionId,
    pub receiver: ConnectionId,
    pub track: TrackId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachmentState {
    Active,
    /// Being prepared as the successor of the named original.
    Candidate(OriginalId),
    /// Replaced; may only receive until the named original retires it.
    ReceiveOnly(OriginalId),
    Retired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attachment {
    pub participant: ParticipantId,
    /// Advances on every role or lifecycle change of this attachment.
    pub generation: u64,
    pub sends: bool,
    pub state: AttachmentState,
}

/// Which permission a policy change withdraws from a participant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Withdrawal {
    Send,
    Receive,
    All,
}

impl Withdrawal {
    fn send(self) -> bool {
        matches!(self, Self::Send | Self::All)
    }
    fn receive(self) -> bool {
        matches!(self, Self::Receive | Self::All)
    }
}

/// Work the caller dispatches after the turn. Durable effects go to the Store
/// worker, media effects to the adapter, hints to the notification worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    /// Durable: record the accepted original and its intent.
    RecordIntent {
        original: OriginalId,
        digest: String,
    },
    /// Media: prepare the successor receiver for these tracks.
    Prepare {
        original: OriginalId,
        candidate: ConnectionId,
        generation: u64,
        required: Vec<crate::session::TrackKey>,
    },
    /// The last required track cleared; begin the guarded cut.
    Runnable { original: OriginalId },
    /// Wake this original at the given tick with a typed timer.
    Schedule {
        original: OriginalId,
        at: u64,
        timer: TimerKind,
    },
    /// Durable: release the original's reservation (refused, late or abandoned).
    ReleaseReservation { original: OriginalId },
    /// Durable: record the outcome. Scheduled outside the media turn.
    Settle {
        original: OriginalId,
        state: ReceiptState,
    },
    /// The physical outcome is unknown; reconcile under the same original.
    Reconcile {
        original: OriginalId,
        route_generation: u64,
    },
    /// Media: release a prepared candidate that will never be published.
    Discard {
        original: OriginalId,
        candidate: ConnectionId,
    },
    /// Media: the replaced receiver may keep receiving until `until`.
    ArmDrain {
        original: OriginalId,
        receiver: ConnectionId,
        until: u64,
    },
    /// Media: stop delivering to the replaced receiver.
    RetireReceiver {
        original: OriginalId,
        receiver: ConnectionId,
        reason: RetireReason,
        removed: Vec<Edge>,
    },
    /// Media: close these attachments' send gates now, whatever the state of
    /// an in-flight cut. Route cleanup follows when its outcome is known.
    FenceSenders { senders: Vec<ConnectionId> },
    /// Media: withdraw exactly these routes and senders now.
    FenceRoutes {
        route_generation: u64,
        removed: Vec<Edge>,
        senders: Vec<ConnectionId>,
    },
    /// Notification: participant-local revision hints for the affected people only.
    Hint {
        route_generation: u64,
        participants: BTreeSet<ParticipantId>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmitOutcome {
    Accepted(Vec<Effect>),
    /// The same original with the same intent: read its current receipt.
    Replay(Receipt),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveError {
    /// The original exists with another intent digest.
    Conflict,
    /// Another original owns an affected attachment.
    Busy,
    UnknownAttachment,
    WrongParticipant,
    InvalidRequest,
    UnknownOriginal,
    NotPreparing,
    AlreadyPublished,
    /// The membership owner has not published a permit that covers this
    /// attachment or route (see `Session::permit`).
    NotPermitted,
}

/// What the membership owner allows one participant in this Session: the
/// membership epoch it was granted under and whether its role may be a media
/// source. Published by `membership::SessionMembership`; read by every call
/// that admits an attachment or installs a route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Permit {
    pub epoch: u64,
    /// Routes from the participant's attachments may be added.
    pub may_send: bool,
    /// Routes into the participant's attachments may be added.
    pub may_receive: bool,
}

/// A connection's private-floor state, set by the handoff family for one
/// consultation (named by its original).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Floor {
    /// Prepared but its audience has not applied: no route may be added
    /// that reaches or leaves it.
    Muted(OriginalId),
    /// Inside the applied private audience: a route may be added touching it
    /// only if both ends are `Private` for the same consultation.
    Private(OriginalId),
    /// Held by a consultation (the retained remote, or the primary before
    /// apply). No route limit; device moves are refused.
    Held(OriginalId),
}

/// Counters for the "work proportional to changed edges" proofs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionWork {
    pub edges_changed: u64,
    pub readiness_updates: u64,
    pub cut_attempts: u64,
    pub publications: u64,
}

pub struct Session {
    model: crate::RuntimeModel,
    attachments: HashMap<ConnectionId, Attachment>,
    edges: BTreeSet<Edge>,
    by_connection: HashMap<ConnectionId, BTreeSet<Edge>>,
    epochs: HashMap<ParticipantId, u64>,
    route_generation: u64,
    next_generation: u64,
    moves: HashMap<OriginalId, Move>,
    busy: HashMap<ConnectionId, OriginalId>,
    receipts: ReceiptIndex,
    work: SessionWork,
    scheduled: Vec<(OriginalId, u64, TimerKind)>,
    /// Attachments whose connection ended while a cut that names them was in
    /// flight. They are detached in the turn that learns the cut's outcome.
    pending_detach: BTreeSet<ConnectionId>,
    /// The lock-free route publication media delivery reads.
    view: std::sync::Arc<crate::routes::RouteView>,
    /// Participants the membership owner currently permits. `attach`,
    /// `subscribe` and `set_programme` refuse or clip anything outside it.
    permits: HashMap<ParticipantId, Permit>,
    /// Directions a policy owner withdrew through [`Session::withdraw`]
    /// (send, receive). They stay withdrawn, whatever the permit says, until
    /// the membership owner publishes a permit under a new epoch.
    withdrawn: HashMap<ParticipantId, (bool, bool)>,
    /// Private-floor state per connection, set by the handoff family.
    floors: HashMap<ConnectionId, Floor>,
    /// Participants the membership owner has ever published for (granted,
    /// changed or revoked). The Store-path projection never grants to them.
    published: HashSet<ParticipantId>,
    /// Highest epoch the Store projection granted per participant.
    #[cfg_attr(not(feature = "store-projection"), allow(dead_code))]
    projected: HashMap<ParticipantId, u64>,
    /// Connections whose credential binding was fenced (revoked or lease
    /// passed). Permanent: neither direction is ever permitted again, and the
    /// connection id cannot attach again.
    fenced: HashSet<ConnectionId>,
    /// Source lease deadline per connection, from its credential binding.
    leases: HashMap<ConnectionId, u64>,
    /// The latest tick the host passed (`at`, `begin_cut`, `complete_cut`,
    /// `expire`). Never moves backwards.
    now: u64,
}

impl Session {
    pub fn new(receipt_capacity: usize) -> Self {
        Self::with_model(crate::RuntimeModel::compiled(), receipt_capacity)
    }

    pub(crate) fn with_model(model: crate::RuntimeModel, receipt_capacity: usize) -> Self {
        Self {
            model,
            attachments: HashMap::new(),
            edges: BTreeSet::new(),
            by_connection: HashMap::new(),
            epochs: HashMap::new(),
            route_generation: 0,
            next_generation: 0,
            moves: HashMap::new(),
            busy: HashMap::new(),
            receipts: ReceiptIndex::new(receipt_capacity),
            work: SessionWork::default(),
            scheduled: Vec::new(),
            pending_detach: BTreeSet::new(),
            view: Default::default(),
            permits: HashMap::new(),
            withdrawn: HashMap::new(),
            floors: HashMap::new(),
            published: HashSet::new(),
            projected: HashMap::new(),
            fenced: HashSet::new(),
            leases: HashMap::new(),
            now: 0,
        }
    }

    /// The release bound when the owner accepted its first Session.
    pub fn model(&self) -> crate::RuntimeModel {
        self.model
    }

    /// The Session's published routes. Media bindings keep this handle; it
    /// stays valid across turns and answers without the owner.
    pub fn route_view(&self) -> std::sync::Arc<crate::routes::RouteView> {
        self.view.clone()
    }

    fn senders(&self) -> BTreeSet<ConnectionId> {
        self.attachments
            .iter()
            .filter(|(c, a)| {
                a.sends && a.state != AttachmentState::Retired && self.connection_authorized(c)
            })
            .map(|(c, _)| c.clone())
            .collect()
    }

    /// Attachments that may receive media now: not retired, and the receive
    /// gate admits them. A receive fence therefore reaches the published
    /// table in the turn that decides it, whatever a cut in flight holds.
    fn receivers(&self) -> BTreeSet<ConnectionId> {
        self.attachments
            .iter()
            .filter(|(c, a)| a.state != AttachmentState::Retired && self.may_receive(c))
            .map(|(c, _)| c.clone())
            .collect()
    }

    fn known(&self) -> BTreeSet<ConnectionId> {
        self.attachments.keys().cloned().collect()
    }

    /// The table that holds after `plan` publishes, exactly as `publish`
    /// applies it: the owner never recomputes a plan at completion.
    fn projected(&self, m: &Move, plan: &CutPlan) -> crate::routes::RouteTable {
        let incumbent = m.request.variant.incumbent();
        let successor = m.request.variant.successor();
        let mut edges = self.edges.clone();
        for edge in &plan.switch_sources {
            edges.remove(edge);
            edges.insert(Edge {
                source: successor.clone(),
                receiver: edge.receiver.clone(),
                track: edge.track.clone(),
            });
        }
        for edge in &plan.add_receivers {
            edges.insert(edge.clone());
        }
        for edge in &plan.remove {
            edges.remove(edge);
        }
        let mut senders = self.senders();
        senders.remove(incumbent);
        if self.may_send(successor) {
            senders.insert(successor.clone());
        }
        // As `publish` sets the incumbent's state: a drain or an observing
        // transfer keeps it receiving; otherwise it retires at the cut.
        let incumbent_receives = match &m.request.variant {
            MoveVariant::ReplaceAttachment { .. } => m.request.drain.is_some(),
            MoveVariant::TransferResponsibility { disposition, .. } => {
                *disposition == Disposition::Observe
            }
        };
        let mut receivers = self.receivers();
        if !incumbent_receives {
            receivers.remove(incumbent);
        }
        if self.may_receive(successor) {
            receivers.insert(successor.clone());
        }
        crate::routes::RouteTable::new(
            plan.route_generation,
            edges,
            senders,
            self.known(),
            receivers,
        )
    }

    /// Publish the current routes and every cut-in-flight table. Called by the
    /// directory at the end of each mutating turn. A cut whose authority
    /// changed while in flight publishes no pending table.
    pub(crate) fn publish_routes(&self) -> bool {
        let current = crate::routes::RouteTable::new(
            self.route_generation,
            self.edges.clone(),
            self.senders(),
            self.known(),
            self.receivers(),
        );
        let pending = self
            .moves
            .iter()
            .filter(|(_, m)| {
                matches!(m.phase, MovePhase::CutInFlight { .. })
                    && m.deferred.is_empty()
                    && self.connection_authorized(m.request.variant.successor())
            })
            .filter_map(|(o, m)| {
                let plan = m.plan.as_ref()?;
                Some((o.clone(), self.projected(m, plan)))
            })
            .collect();
        self.view.publish(current, pending)
    }

    /// Deadline requests emitted by the last turn, for the directory's queue.
    pub(crate) fn take_scheduled(&mut self) -> Vec<(OriginalId, u64, TimerKind)> {
        std::mem::take(&mut self.scheduled)
    }

    fn generation(&mut self) -> u64 {
        self.next_generation += 1;
        self.next_generation
    }

    // ---- permission gate --------------------------------------------------

    /// Publish what the membership owner allows `participant` (`Some`) or
    /// that it allows nothing any more (`None`). Production's only caller is
    /// `membership::SessionMembership`, which publishes on every presence,
    /// epoch and role change in the same turn as the change.
    ///
    /// Losing send permission fences the participant's sending and outgoing
    /// routes now. Gaining it back (an Observer promoted) re-enables sending
    /// on its active attachments in this turn; existing receive routes are
    /// untouched. Losing the permit entirely withdraws every route and send
    /// gate of the participant, as a revocation does. A cut in flight keeps
    /// the move executor's rules (`withdraw`).
    pub(crate) fn permit(
        &mut self,
        participant: &ParticipantId,
        permit: Option<Permit>,
    ) -> Vec<Effect> {
        self.published.insert(participant.clone());
        self.apply_permit(participant, permit)
    }

    fn apply_permit(&mut self, participant: &ParticipantId, permit: Option<Permit>) -> Vec<Effect> {
        let before = self.permits.get(participant).copied();
        // A new epoch clears policy withdrawals; a send gate one of them
        // closed reopens below if the new permit allows sending.
        let mut send_reopens = false;
        if permit.map(|p| p.epoch) != before.map(|p| p.epoch) {
            send_reopens = self.withdrawn.remove(participant).is_some_and(|w| w.0);
        }
        match permit {
            Some(p) => self.permits.insert(participant.clone(), p),
            None => self.permits.remove(participant),
        };
        let could_send = before.is_some_and(|p| p.may_send);
        let could_receive = before.is_some_and(|p| p.may_receive);
        let may_send = permit.is_some_and(|p| p.may_send);
        let may_receive = permit.is_some_and(|p| p.may_receive);
        // Each direction is governed separately: losing send keeps what the
        // participant hears, losing receive keeps what it says.
        let withdrawal = match (could_send && !may_send, could_receive && !may_receive) {
            (true, true) => Some(Withdrawal::All),
            (true, false) => Some(Withdrawal::Send),
            (false, true) => Some(Withdrawal::Receive),
            (false, false) => None,
        };
        let mut effects = match withdrawal {
            Some(w) => {
                let epoch = self.epoch(participant) + 1;
                self.withdraw_inner(participant, w, epoch)
            }
            None => Vec::new(),
        };
        if may_send && (!could_send || send_reopens) {
            effects.extend(self.enable_sending(participant));
        }
        effects
    }

    /// Boundary exception, feature `store-projection`: connect-service's
    /// registry projection publishes the Store's authorization of
    /// `participant` at the Store's membership `epoch`
    /// (`NativeMediaOrigin::membership_epoch`). Goes away when membership
    /// commands move to the runtime owner and the service joins through
    /// `membership::SessionMembership`. `tests/boundary.rs` fails if anything
    /// but `connect-service/src/session_runtime.rs` calls it.
    ///
    /// Refused (`NotPermitted`):
    /// * for any participant membership has published for, revoked or
    ///   departed ones included: membership's word is final;
    /// * at or below the participant's high-water epoch (the highest epoch
    ///   this projection ever granted), so a stale authorization never
    ///   reopens anything, and epoch 0.
    ///
    /// The same epoch again is a no-op; a higher one replaces the permit as
    /// a membership rejoin would.
    #[cfg(feature = "store-projection")]
    pub fn project_permit(
        &mut self,
        participant: &ParticipantId,
        epoch: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        if self.published.contains(participant) {
            return Err(MoveError::NotPermitted);
        }
        if self
            .permits
            .get(participant)
            .is_some_and(|p| p.epoch == epoch)
        {
            return Ok(Vec::new());
        }
        let floor = self.projected.get(participant).copied().unwrap_or(0);
        if epoch <= floor {
            return Err(MoveError::NotPermitted);
        }
        self.projected.insert(participant.clone(), epoch);
        Ok(self.apply_permit(
            participant,
            Some(Permit {
                epoch,
                may_send: true,
                may_receive: true,
            }),
        ))
    }

    /// Integration-test fixtures only (feature `test-support`, never on in
    /// production): publish a permit as the membership owner would.
    #[cfg(feature = "test-support")]
    pub fn permit_for_test(
        &mut self,
        participant: &ParticipantId,
        permit: Option<Permit>,
    ) -> Vec<Effect> {
        self.permit(participant, permit)
    }

    pub fn permit_of(&self, participant: &ParticipantId) -> Option<Permit> {
        self.permits.get(participant).copied()
    }

    /// Every published permit.
    pub fn permits(&self) -> impl Iterator<Item = (&ParticipantId, &Permit)> {
        self.permits.iter()
    }

    /// Re-open the send gate of the participant's active attachments.
    fn enable_sending(&mut self, participant: &ParticipantId) -> Vec<Effect> {
        let reopen: Vec<ConnectionId> = self
            .attachments
            .iter()
            .filter(|(c, a)| {
                &a.participant == participant
                    && a.state == AttachmentState::Active
                    && !a.sends
                    && !self.cut_in_flight(c)
                    && !self.pending_detach.contains(*c)
                    && !self.withdrawn.get(participant).is_some_and(|w| w.0)
            })
            .map(|(c, _)| c.clone())
            .collect();
        if reopen.is_empty() {
            return Vec::new();
        }
        for c in &reopen {
            let g = self.generation();
            if let Some(a) = self.attachments.get_mut(c) {
                a.sends = true;
                a.generation = g;
            }
        }
        self.route_generation += 1;
        vec![Effect::Hint {
            route_generation: self.route_generation,
            participants: BTreeSet::from([participant.clone()]),
        }]
    }

    /// Set or clear `connection`'s private-floor state. The handoff family's
    /// hook: in one owner turn, set new floors before installing routes that
    /// need them, and on rollback put old floors back before old programmes.
    #[allow(dead_code)] // The handoff family adopts the hook in its own change.
    pub(crate) fn set_floor(&mut self, connection: &ConnectionId, floor: Option<Floor>) {
        match floor {
            Some(f) => self.floors.insert(connection.clone(), f),
            None => self.floors.remove(connection),
        };
    }

    pub fn floor(&self, connection: &ConnectionId) -> Option<&Floor> {
        self.floors.get(connection)
    }

    /// The connection is named by a move of the executor (consult admission
    /// refuses such a connection).
    pub fn in_move(&self, connection: &ConnectionId) -> bool {
        self.busy.contains_key(connection)
    }

    /// The floor rule for an added route.
    fn floor_admits(&self, source: &ConnectionId, receiver: &ConnectionId) -> bool {
        let (fs, fr) = (self.floors.get(source), self.floors.get(receiver));
        if matches!(fs, Some(Floor::Muted(_))) || matches!(fr, Some(Floor::Muted(_))) {
            return false;
        }
        match (fs, fr) {
            (Some(Floor::Private(a)), Some(Floor::Private(b))) => a == b,
            (Some(Floor::Private(_)), _) | (_, Some(Floor::Private(_))) => false,
            _ => true,
        }
    }

    /// The owner's clock for this turn. `Runtime::turn` (and `fire_due`
    /// through `expire`) sets it before the turn runs, so a host cannot
    /// forget it; `begin_cut` and `complete_cut` also take it. Install sites
    /// (`attach`, `subscribe`, `set_programme`, `admit`) check lease
    /// deadlines against it. It never moves backwards.
    pub(crate) fn at(&mut self, now: u64) {
        self.now = self.now.max(now);
    }

    /// Record `connection`'s source lease deadline from its credential
    /// binding (at bind and at every applied refresh). From that tick the
    /// gate refuses both directions for it, even before the binding's expiry
    /// timer delivers the fence.
    pub fn lease(&mut self, connection: &ConnectionId, expires_at: u64) {
        self.leases.insert(connection.clone(), expires_at);
    }

    /// A credential binding fence (revocation or passed lease) for
    /// `connection`: it may neither send nor receive again, in this turn,
    /// whatever any caller asks later. Outside a cut it is detached at once.
    /// During a cut in flight its send gate and receive routes close now,
    /// the published table stops delivering to it, and the cut's outcome
    /// settles the move `Revoked` without installing routes for it; the
    /// attachment retires in that turn.
    pub fn fence_connection(&mut self, connection: &ConnectionId) -> Vec<Effect> {
        self.fenced.insert(connection.clone());
        if !self.attachments.contains_key(connection) {
            return Vec::new();
        }
        if !self.cut_in_flight(connection) {
            return self.detach(connection);
        }
        let mut effects = self.detach(connection);
        effects.extend(self.fence_receive_in_cut(connection));
        effects
    }

    /// Whether `connection` was fenced by its credential binding.
    pub fn is_fenced(&self, connection: &ConnectionId) -> bool {
        self.fenced.contains(connection)
    }

    /// Close receiving for a connection a cut in flight names: drop the
    /// routes into it now. The plan stays as it is; `publish` checks the
    /// gate again before it installs anything for the successor.
    fn fence_receive_in_cut(&mut self, connection: &ConnectionId) -> Vec<Effect> {
        let removed: Vec<Edge> = self
            .edges_of(connection)
            .into_iter()
            .filter(|e| &e.receiver == connection)
            .collect();
        // Delivery already stops through the receive gate (`receivers`);
        // the effect tells the adapter which listed routes went.
        if removed.is_empty() {
            return Vec::new();
        }
        for edge in &removed {
            self.remove_edge(edge);
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let mut touched = BTreeSet::from([connection.clone()]);
        touched.extend(removed.iter().map(|e| e.source.clone()));
        vec![
            Effect::FenceRoutes {
                route_generation,
                removed,
                senders: Vec::new(),
            },
            Effect::Hint {
                route_generation,
                participants: self.participants_of(&touched),
            },
        ]
    }

    /// The connection's own authority: not fenced, and its lease (if bound)
    /// has not passed at the host's latest tick.
    fn connection_authorized(&self, connection: &ConnectionId) -> bool {
        !self.fenced.contains(connection)
            && self
                .leases
                .get(connection)
                .is_none_or(|&until| until > self.now)
    }

    /// The send direction of the gate for one attachment.
    fn may_send(&self, connection: &ConnectionId) -> bool {
        let Some(a) = self.attachments.get(connection) else {
            return false;
        };
        self.connection_authorized(connection)
            && self.permits.get(&a.participant).is_some_and(|p| p.may_send)
            && !self.withdrawn.get(&a.participant).is_some_and(|w| w.0)
    }

    /// The receive direction of the gate for one attachment.
    fn may_receive(&self, connection: &ConnectionId) -> bool {
        let Some(a) = self.attachments.get(connection) else {
            return false;
        };
        self.connection_authorized(connection)
            && self
                .permits
                .get(&a.participant)
                .is_some_and(|p| p.may_receive)
            && !self.withdrawn.get(&a.participant).is_some_and(|w| w.1)
    }

    /// The permission gate for an added route, by direction: the source's
    /// participant may send and its send gate is open, and the receiver's
    /// participant may receive. Withdrawing only send therefore never cuts
    /// what a participant hears. Removals never pass through it.
    fn route_permitted(&self, source: &ConnectionId, receiver: &ConnectionId) -> bool {
        self.attachments.get(source).is_some_and(|s| s.sends)
            && self.may_send(source)
            && self.may_receive(receiver)
    }

    // ---- topology -------------------------------------------------------

    /// Admit a device attachment for a permitted participant. Its sending is
    /// enabled only if the participant's permit allows sending.
    pub fn attach(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError> {
        if self.attachments.contains_key(&connection) {
            return Err(MoveError::Conflict);
        }
        if !self.connection_authorized(&connection) {
            return Err(MoveError::NotPermitted);
        }
        let Some(permit) = self
            .permits
            .get(&participant)
            .copied()
            .filter(|p| p.may_send || p.may_receive)
        else {
            return Err(MoveError::NotPermitted);
        };
        let generation = self.generation();
        self.epochs.entry(participant.clone()).or_insert(0);
        self.attachments.insert(
            connection,
            Attachment {
                participant,
                generation,
                sends: permit.may_send,
                state: AttachmentState::Active,
            },
        );
        Ok(generation)
    }

    /// Install a subscription between two live attachments that the
    /// permission gate admits.
    pub fn subscribe(&mut self, edge: Edge) -> Result<bool, MoveError> {
        let live = |c: &ConnectionId| {
            self.attachments
                .get(c)
                .is_some_and(|a| a.state != AttachmentState::Retired)
        };
        if edge.source == edge.receiver || !live(&edge.source) || !live(&edge.receiver) {
            return Err(MoveError::UnknownAttachment);
        }
        if self.cut_in_flight(&edge.source) || self.cut_in_flight(&edge.receiver) {
            return Err(MoveError::Busy);
        }
        if !self.floor_admits(&edge.source, &edge.receiver) {
            return Err(MoveError::Busy);
        }
        if !self.route_permitted(&edge.source, &edge.receiver) {
            return Err(MoveError::NotPermitted);
        }
        Ok(self.insert_edge(edge))
    }

    /// Replace one receiver's complete programme, as a media audience does:
    /// `sources` is every (source, track) it may receive. Removed routes are
    /// withdrawn in this turn; only affected participants get a hint.
    ///
    /// The programme is clipped to the permission gate: a pair the gate does
    /// not admit is not installed (an existing one is removed), so a caller
    /// restoring an old programme cannot bring back a revoked route, and
    /// every permitted route of the same change still goes in. A private
    /// floor is different: an added route it forbids refuses the whole call
    /// with `Busy`, so the handoff family's multi-receiver rollback holds.
    pub fn set_programme(
        &mut self,
        receiver: &ConnectionId,
        sources: &[(ConnectionId, TrackId)],
    ) -> Result<Vec<Effect>, MoveError> {
        let live = |c: &ConnectionId| {
            self.attachments
                .get(c)
                .is_some_and(|a| a.state != AttachmentState::Retired)
        };
        if !live(receiver) || sources.iter().any(|(s, _)| s == receiver || !live(s)) {
            return Err(MoveError::UnknownAttachment);
        }
        if self.cut_in_flight(receiver) || sources.iter().any(|(s, _)| self.cut_in_flight(s)) {
            return Err(MoveError::Busy);
        }
        let wanted: BTreeSet<Edge> = sources
            .iter()
            .filter(|(source, _)| self.route_permitted(source, receiver))
            .map(|(source, track)| Edge {
                source: source.clone(),
                receiver: receiver.clone(),
                track: track.clone(),
            })
            .collect();
        let current: BTreeSet<Edge> = self
            .edges_of(receiver)
            .into_iter()
            .filter(|e| &e.receiver == receiver)
            .collect();
        let removed: Vec<Edge> = current.difference(&wanted).cloned().collect();
        let added: Vec<Edge> = wanted.difference(&current).cloned().collect();
        if !added
            .iter()
            .all(|e| self.floor_admits(&e.source, &e.receiver))
        {
            return Err(MoveError::Busy);
        }
        // A route that a cut in flight may switch stays until its outcome.
        if removed.iter().any(|e| self.cut_in_flight(&e.source)) {
            return Err(MoveError::Busy);
        }
        if removed.is_empty() && added.is_empty() {
            return Ok(Vec::new());
        }
        let mut touched = BTreeSet::from([receiver.clone()]);
        for edge in &removed {
            self.remove_edge(edge);
            touched.insert(edge.source.clone());
        }
        for edge in added {
            touched.insert(edge.source.clone());
            self.insert_edge(edge);
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let mut effects = Vec::new();
        if !removed.is_empty() {
            effects.push(Effect::FenceRoutes {
                route_generation,
                removed,
                senders: Vec::new(),
            });
        }
        effects.push(Effect::Hint {
            route_generation,
            participants: self.participants_of(&touched),
        });
        Ok(effects)
    }

    /// The attachment's connection ended. Its routes and sending stop in this
    /// turn and a move that has not cut is revoked. A cut in flight keeps its
    /// exact plan: sending is fenced now and the attachment is detached in
    /// the turn that learns the cut's outcome. A draining receiver retires.
    pub fn detach(&mut self, connection: &ConnectionId) -> Vec<Effect> {
        match self.attachments.get(connection) {
            None => return Vec::new(),
            Some(a) if a.state == AttachmentState::Retired => return Vec::new(),
            Some(_) => {}
        }
        let mut effects = Vec::new();
        if let Some(original) = self.busy.get(connection).cloned() {
            match self.moves.get(&original).map(|m| m.phase.clone()) {
                Some(MovePhase::Reserving | MovePhase::Preparing) => effects.extend(self.abandon(
                    &original,
                    MovePhase::Revoked,
                    ReceiptState::Revoked,
                )),
                Some(MovePhase::Draining { .. })
                    if self.moves[&original].request.variant.incumbent() == connection =>
                {
                    effects.extend(self.retire(&original, RetireReason::Ended));
                }
                _ => {}
            }
        }
        if self.cut_in_flight(connection) {
            self.pending_detach.insert(connection.clone());
            let g = self.generation();
            if let Some(a) = self.attachments.get_mut(connection) {
                a.generation = g;
                if a.sends {
                    a.sends = false;
                    effects.push(Effect::FenceSenders {
                        senders: vec![connection.clone()],
                    });
                }
            }
            return effects;
        }
        let removed = self.edges_of(connection);
        let mut touched = BTreeSet::from([connection.clone()]);
        for edge in &removed {
            self.remove_edge(edge);
            touched.insert(edge.source.clone());
            touched.insert(edge.receiver.clone());
        }
        let sends = self.attachments.get(connection).is_some_and(|a| a.sends);
        let g = self.generation();
        self.set_attachment(connection, g, false, AttachmentState::Retired);
        if removed.is_empty() && !sends {
            return effects;
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let participants = self.participants_of(&touched);
        effects.push(Effect::FenceRoutes {
            route_generation,
            removed,
            senders: if sends {
                vec![connection.clone()]
            } else {
                Vec::new()
            },
        });
        effects.push(Effect::Hint {
            route_generation,
            participants,
        });
        effects
    }

    fn cut_in_flight(&self, connection: &ConnectionId) -> bool {
        self.busy
            .get(connection)
            .and_then(|o| self.moves.get(o))
            .is_some_and(|m| {
                matches!(
                    m.phase,
                    MovePhase::CutInFlight { .. } | MovePhase::Uncertain { .. }
                )
            })
    }

    fn insert_edge(&mut self, edge: Edge) -> bool {
        if !self.edges.insert(edge.clone()) {
            return false;
        }
        self.by_connection
            .entry(edge.source.clone())
            .or_default()
            .insert(edge.clone());
        self.by_connection
            .entry(edge.receiver.clone())
            .or_default()
            .insert(edge);
        self.work.edges_changed += 1;
        true
    }

    fn remove_edge(&mut self, edge: &Edge) -> bool {
        if !self.edges.remove(edge) {
            return false;
        }
        for end in [&edge.source, &edge.receiver] {
            if let Some(set) = self.by_connection.get_mut(end) {
                set.remove(edge);
                if set.is_empty() {
                    self.by_connection.remove(end);
                }
            }
        }
        self.work.edges_changed += 1;
        true
    }

    fn edges_of(&self, connection: &ConnectionId) -> Vec<Edge> {
        self.by_connection
            .get(connection)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }

    // ---- admission ------------------------------------------------------

    /// Reserve a move under its original and dispatch private preparation.
    /// The incumbent keeps serving.
    pub fn admit(&mut self, request: MoveRequest) -> Result<AdmitOutcome, MoveError> {
        if let Some(receipt) = self.receipts.get(&request.original) {
            return if receipt.digest == request.digest {
                Ok(AdmitOutcome::Replay(receipt.clone()))
            } else {
                Err(MoveError::Conflict)
            };
        }
        if request.required.is_empty() || request.digest.is_empty() {
            return Err(MoveError::InvalidRequest);
        }
        let incumbent = request.variant.incumbent().clone();
        let successor = request.variant.successor().clone();
        if incumbent == successor {
            return Err(MoveError::InvalidRequest);
        }
        // A connection under a private floor moves only by its own
        // consultation's handoff: a transfer between its two Private ends.
        match (self.floors.get(&incumbent), self.floors.get(&successor)) {
            (None, None) => {}
            (Some(Floor::Private(a)), Some(Floor::Private(b)))
                if a == b
                    && matches!(request.variant, MoveVariant::TransferResponsibility { .. }) => {}
            _ => return Err(MoveError::Busy),
        }
        // The successor serves after the cut: its participant must hold the
        // send permission now (the cut makes it a source), and the receive
        // permission if the move gives it receive routes. A permission lost
        // later revokes the move through `withdraw`.
        if self.attachments.contains_key(&successor)
            && (!self.may_send(&successor)
                || (!request.successor_may_receive.is_empty() && !self.may_receive(&successor)))
        {
            return Err(MoveError::NotPermitted);
        }
        let (inc, suc) = match (
            self.attachments.get(&incumbent),
            self.attachments.get(&successor),
        ) {
            (Some(i), Some(s)) => (i, s),
            _ => return Err(MoveError::UnknownAttachment),
        };
        if inc.state != AttachmentState::Active || suc.state != AttachmentState::Active {
            return Err(MoveError::Busy);
        }
        let participants = match &request.variant {
            MoveVariant::ReplaceAttachment { participant, .. } => {
                if &inc.participant != participant || &suc.participant != participant {
                    return Err(MoveError::WrongParticipant);
                }
                vec![participant.clone()]
            }
            MoveVariant::TransferResponsibility { from, to, .. } => {
                if &inc.participant != from || &suc.participant != to || from == to {
                    return Err(MoveError::WrongParticipant);
                }
                vec![from.clone(), to.clone()]
            }
        };
        if self.busy.contains_key(&incumbent) || self.busy.contains_key(&successor) {
            return Err(MoveError::Busy);
        }
        let expected = Expected {
            attachments: vec![
                (incumbent.clone(), inc.generation),
                (successor.clone(), suc.generation),
            ],
            epochs: participants
                .iter()
                .map(|p| (p.clone(), self.epochs.get(p).copied().unwrap_or(0)))
                .collect(),
        };
        let candidate_generation = suc.generation;
        let original = request.original.clone();
        let mut effects = vec![
            Effect::RecordIntent {
                original: original.clone(),
                digest: request.digest.clone(),
            },
            Effect::Schedule {
                original: original.clone(),
                at: request.deadline,
                timer: TimerKind::Preparation,
            },
        ];
        let phase = if request.durable {
            MovePhase::Reserving
        } else {
            effects.insert(
                1,
                Effect::Prepare {
                    original: original.clone(),
                    candidate: successor.clone(),
                    generation: candidate_generation,
                    required: request.required.clone(),
                },
            );
            MovePhase::Preparing
        };
        self.scheduled
            .push((original.clone(), request.deadline, TimerKind::Preparation));
        let admitted = self.receipts.accept(&original, &request.digest);
        debug_assert!(
            matches!(admitted, Admission::New),
            "a held original reached accept"
        );
        if phase == MovePhase::Preparing {
            let changed = self.receipts.set(&original, ReceiptState::Preparing);
            debug_assert!(changed, "a new receipt moves on");
        }
        self.busy.insert(incumbent, original.clone());
        self.busy.insert(successor.clone(), original.clone());
        if let MoveVariant::ReplaceAttachment { .. } = request.variant {
            if let Some(a) = self.attachments.get_mut(&successor) {
                a.state = AttachmentState::Candidate(original.clone());
            }
        }
        let readiness = Readiness::new(candidate_generation, &request.required);
        let durable = request.durable;
        self.moves.insert(
            original,
            Move {
                request,
                phase,
                readiness,
                expected,
                plan: None,
                deferred: Vec::new(),
                awaiting_reservation: durable,
            },
        );
        Ok(AdmitOutcome::Accepted(effects))
    }

    /// The Store worker committed the durable reservation. Preparation starts
    /// now. A reservation that lands after the move was abandoned is released
    /// and can never activate a route.
    pub fn reserved(&mut self, original: &OriginalId) -> Vec<Effect> {
        let Some(m) = self.moves.get_mut(original) else {
            return Vec::new();
        };
        if !std::mem::take(&mut m.awaiting_reservation) {
            // No reservation outstanding: an ephemeral move, a duplicate
            // answer, or a commit after the store already refused it.
            return Vec::new();
        }
        match m.phase {
            MovePhase::Reserving => {
                m.phase = MovePhase::Preparing;
                let effect = Effect::Prepare {
                    original: original.clone(),
                    candidate: m.request.variant.successor().clone(),
                    generation: m.readiness.generation(),
                    required: m.request.required.clone(),
                };
                self.receipts.set(original, ReceiptState::Preparing);
                vec![effect]
            }
            MovePhase::Cancelled | MovePhase::Expired | MovePhase::Revoked | MovePhase::Refused => {
                vec![Effect::ReleaseReservation {
                    original: original.clone(),
                }]
            }
            _ => Vec::new(),
        }
    }

    /// The store refused the durable reservation (duplicate original, quota).
    /// Model row ORCH-REPLACE/abort-reserve (`move.reserve-refused`, from
    /// `reserving` or `cancellingReservation`, guards `correlated` and
    /// `noSubmission`, to `incumbent`, no effects).
    ///
    /// Nothing was prepared (`noSubmission` holds: preparation starts only in
    /// [`Self::reserved`]), so the incumbent simply keeps serving: the
    /// affected attachments are released for other moves and the original's
    /// receipt says `Refused("reservation")`. No effect is emitted: there is
    /// no candidate to discard and no reservation to release or settle.
    /// Without this input a refused reservation held both attachments busy
    /// until the preparation deadline.
    ///
    /// A move already abandoned while reserving (the model's
    /// `cancellingReservation`: cancelled, expired or revoked) only learns
    /// that no late reservation will arrive. An answer for a move that is not
    /// awaiting its reservation (`correlated` fails) changes nothing.
    pub fn reserve_refused(&mut self, original: &OriginalId) -> Vec<Effect> {
        let Some(m) = self.moves.get_mut(original) else {
            return Vec::new();
        };
        if !std::mem::take(&mut m.awaiting_reservation) {
            return Vec::new();
        }
        if m.phase != MovePhase::Reserving {
            return Vec::new();
        }
        let effects = self.abandon(
            original,
            MovePhase::Refused,
            ReceiptState::Refused("reservation"),
        );
        // `abandon` from Reserving reports how the reservation ended; here
        // the store itself refused it, so there is nothing to settle.
        debug_assert!(matches!(effects[..], [Effect::Settle { .. }]));
        Vec::new()
    }

    /// The adapter definitely refused to prepare the successor.
    pub fn prepare_refused(&mut self, original: &OriginalId) -> Vec<Effect> {
        match self.moves.get(original).map(|m| &m.phase) {
            Some(MovePhase::Preparing) => self.abandon(
                original,
                MovePhase::Refused,
                ReceiptState::Refused("preparation"),
            ),
            _ => Vec::new(),
        }
    }

    // ---- readiness ------------------------------------------------------

    /// One adapter observation for one track of one candidate generation.
    pub fn observe_ready(
        &mut self,
        original: &OriginalId,
        track: &TrackKey,
        generation: u64,
    ) -> (ReadyOutcome, Vec<Effect>) {
        let Some(m) = self.moves.get_mut(original) else {
            return (ReadyOutcome::Stale, Vec::new());
        };
        if m.phase != MovePhase::Preparing {
            return (ReadyOutcome::Stale, Vec::new());
        }
        let outcome = m.readiness.observe(track, generation);
        if matches!(
            outcome,
            ReadyOutcome::Satisfied { .. } | ReadyOutcome::AllReady
        ) {
            self.work.readiness_updates += 1;
        }
        let effects = if outcome == ReadyOutcome::AllReady {
            vec![Effect::Runnable {
                original: original.clone(),
            }]
        } else {
            Vec::new()
        };
        (outcome, effects)
    }

    // ---- the guarded cut ------------------------------------------------

    /// Compare the move's recorded generations with the current ones and, if
    /// nothing changed, hand the adapter one exact cut plan.
    pub fn begin_cut(&mut self, original: &OriginalId, now: u64) -> Result<CutPlan, CutRefusal> {
        self.at(now);
        let Some(m) = self.moves.get(original) else {
            return Err(CutRefusal::NotPreparing);
        };
        match m.phase {
            MovePhase::Preparing => {}
            MovePhase::CutInFlight { .. } | MovePhase::Uncertain { .. } => {
                return Err(CutRefusal::InFlight)
            }
            _ => return Err(CutRefusal::NotPreparing),
        }
        if now >= m.request.deadline {
            return Err(CutRefusal::Expired);
        }
        if !m.readiness.ready() {
            return Err(CutRefusal::NotReady);
        }
        let current = |c: &ConnectionId| self.attachments.get(c).map(|a| a.generation);
        let changed = m
            .expected
            .attachments
            .iter()
            .any(|(c, g)| current(c) != Some(*g))
            || m.expected
                .epochs
                .iter()
                .any(|(p, e)| self.epochs.get(p) != Some(e))
            || self
                .attachments
                .get(m.request.variant.successor())
                .map(|a| a.generation)
                != Some(m.readiness.generation())
            // The gate must still admit the successor as a source (and as a
            // receiver if it gets receive routes): a lease that passed before
            // its timer turn ran refuses here.
            || !self.may_send(m.request.variant.successor())
            || (!m.request.successor_may_receive.is_empty()
                && !self.may_receive(m.request.variant.successor()));
        if changed {
            return Err(CutRefusal::Changed);
        }
        self.work.cut_attempts += 1;
        let incumbent = m.request.variant.incumbent().clone();
        let successor = m.request.variant.successor().clone();
        let keep_receive = match &m.request.variant {
            MoveVariant::ReplaceAttachment { .. } => m.request.drain.is_some(),
            MoveVariant::TransferResponsibility { disposition, .. } => {
                *disposition == Disposition::Observe
            }
        };
        let may_receive = m.request.successor_may_receive.clone();
        let route_generation = self.route_generation + 1;
        let mut plan = CutPlan {
            original: original.clone(),
            route_generation,
            switch_sources: Vec::new(),
            add_receivers: Vec::new(),
            remove: Vec::new(),
            fence_senders: vec![incumbent.clone()],
        };
        for edge in self.edges_of(&incumbent) {
            if edge.source == incumbent {
                if edge.receiver == successor {
                    // The private leg between the transfer parties closes.
                    plan.remove.push(edge);
                } else {
                    plan.switch_sources.push(edge);
                }
            } else {
                if edge.source != successor && may_receive.contains(&edge.source) {
                    let added = Edge {
                        source: edge.source.clone(),
                        receiver: successor.clone(),
                        track: edge.track.clone(),
                    };
                    if !self.edges.contains(&added) {
                        plan.add_receivers.push(added);
                    }
                }
                if !keep_receive {
                    plan.remove.push(edge);
                }
            }
        }
        let m = self.moves.get_mut(original).expect("checked above");
        m.phase = MovePhase::CutInFlight { route_generation };
        m.plan = Some(plan.clone());
        self.receipts.set(original, ReceiptState::Publishing);
        Ok(plan)
    }

    /// Feed the adapter's physical publication result back to its original.
    pub fn complete_cut(
        &mut self,
        original: &OriginalId,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        self.at(now);
        let mut effects = self.complete_cut_inner(original, outcome, now)?;
        let ready: Vec<ConnectionId> = self
            .pending_detach
            .iter()
            .filter(|c| !self.cut_in_flight(c))
            .cloned()
            .collect();
        for connection in ready {
            self.pending_detach.remove(&connection);
            effects.extend(self.detach(&connection));
        }
        Ok(effects)
    }

    fn complete_cut_inner(
        &mut self,
        original: &OriginalId,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        let m = self
            .moves
            .get_mut(original)
            .ok_or(MoveError::UnknownOriginal)?;
        let route_generation = match m.phase {
            MovePhase::CutInFlight { route_generation }
            | MovePhase::Uncertain { route_generation } => route_generation,
            _ => return Err(MoveError::NotPreparing),
        };
        match outcome {
            CutOutcome::Uncertain => {
                m.phase = MovePhase::Uncertain { route_generation };
                self.receipts.set(original, ReceiptState::Uncertain);
                Ok(vec![Effect::Reconcile {
                    original: original.clone(),
                    route_generation,
                }])
            }
            CutOutcome::Unpublished => {
                m.phase = MovePhase::Preparing;
                m.plan = None;
                let deferred = std::mem::take(&mut m.deferred);
                if deferred.is_empty() {
                    self.receipts.set(original, ReceiptState::Preparing);
                    return Ok(Vec::new());
                }
                // Authority changed while the cut was in flight and it did not
                // publish: the move can never activate on the old grant.
                let mut effects = self.abandon(original, MovePhase::Revoked, ReceiptState::Revoked);
                for (participant, withdrawal, _) in deferred {
                    effects.extend(self.fence_participant(&participant, withdrawal));
                }
                Ok(effects)
            }
            CutOutcome::Published => Ok(self.publish(original, route_generation, now)),
        }
    }

    fn publish(&mut self, original: &OriginalId, route_generation: u64, now: u64) -> Vec<Effect> {
        // A successor whose connection was fenced while the cut was in
        // flight never gets routes, nor one whose receiving was revoked when
        // the move gives it receive routes. Otherwise the cut publishes and
        // the withdrawal fences by direction after it (a send-only loss:
        // reference trace M03; a receive-only loss with no receive routes in
        // the plan keeps the successor speaking).
        let m = &self.moves[original];
        let successor = m.request.variant.successor().clone();
        let gets_receive = m
            .plan
            .as_ref()
            .is_some_and(|plan| !plan.add_receivers.is_empty());
        if !self.connection_authorized(&successor)
            || (gets_receive && !self.may_receive(&successor))
        {
            return self.publish_revoked(original);
        }
        let m = self.moves.get_mut(original).expect("caller checked");
        let plan = m.plan.take().expect("a cut in flight carries its plan");
        let deferred = std::mem::take(&mut m.deferred);
        let variant = m.request.variant.clone();
        let drain = m.request.drain;
        self.work.publications += 1;
        let incumbent = variant.incumbent().clone();
        let successor = variant.successor().clone();
        let mut touched: BTreeSet<ConnectionId> = BTreeSet::new();
        for edge in &plan.switch_sources {
            self.remove_edge(edge);
            touched.insert(edge.receiver.clone());
            self.insert_edge(Edge {
                source: successor.clone(),
                receiver: edge.receiver.clone(),
                track: edge.track.clone(),
            });
        }
        for edge in &plan.add_receivers {
            touched.insert(edge.source.clone());
            self.insert_edge(edge.clone());
        }
        for edge in &plan.remove {
            touched.insert(edge.source.clone());
            touched.insert(edge.receiver.clone());
            self.remove_edge(edge);
        }
        touched.insert(incumbent.clone());
        touched.insert(successor.clone());
        self.route_generation = route_generation;
        let g_inc = self.generation();
        let g_suc = self.generation();
        let mut effects = vec![Effect::Settle {
            original: original.clone(),
            state: ReceiptState::Published { route_generation },
        }];
        let phase = match (&variant, drain) {
            (MoveVariant::ReplaceAttachment { .. }, Some(drain)) => {
                let until = now.saturating_add(drain.duration);
                effects.push(Effect::ArmDrain {
                    original: original.clone(),
                    receiver: incumbent.clone(),
                    until,
                });
                effects.push(Effect::Schedule {
                    original: original.clone(),
                    at: until,
                    timer: TimerKind::Drain,
                });
                self.scheduled
                    .push((original.clone(), until, TimerKind::Drain));
                self.set_attachment(
                    &incumbent,
                    g_inc,
                    false,
                    AttachmentState::ReceiveOnly(original.clone()),
                );
                MovePhase::Draining {
                    route_generation,
                    until,
                }
            }
            (MoveVariant::ReplaceAttachment { .. }, None) => {
                self.set_attachment(&incumbent, g_inc, false, AttachmentState::Retired);
                self.busy.remove(&incumbent);
                MovePhase::Alone {
                    route_generation,
                    retired: RetireReason::AtCut,
                }
            }
            (MoveVariant::TransferResponsibility { disposition, .. }, _) => {
                let state = if *disposition == Disposition::Observe {
                    AttachmentState::Active
                } else {
                    AttachmentState::Retired
                };
                self.set_attachment(&incumbent, g_inc, false, state);
                self.busy.remove(&incumbent);
                MovePhase::Alone {
                    route_generation,
                    retired: RetireReason::AtCut,
                }
            }
        };
        self.set_attachment(&successor, g_suc, true, AttachmentState::Active);
        self.busy.remove(&successor);
        self.moves.get_mut(original).expect("present").phase = phase;
        self.receipts
            .set(original, ReceiptState::Published { route_generation });
        effects.push(Effect::Hint {
            route_generation,
            participants: self.participants_of(&touched),
        });
        for (participant, withdrawal, _) in deferred {
            effects.extend(self.fence_participant(&participant, withdrawal));
        }
        effects
    }

    /// The cut published physically, but the gate no longer admits its
    /// successor (revoked, lease passed or fenced while the cut was in
    /// flight). Nothing is installed for the successor: the incumbent's old
    /// routes go (the adapter already cut them), no route switches to or is
    /// added for the successor, and the move settles `Revoked`. An observing
    /// transfer's incumbent stays attached and receives again only through
    /// the gate (the handoff family's restoration).
    fn publish_revoked(&mut self, original: &OriginalId) -> Vec<Effect> {
        let m = self.moves.get_mut(original).expect("caller checked");
        let plan = m.plan.take().expect("a cut in flight carries its plan");
        let deferred = std::mem::take(&mut m.deferred);
        let variant = m.request.variant.clone();
        let incumbent = variant.incumbent().clone();
        let successor = variant.successor().clone();
        self.work.publications += 1;
        let mut removed = Vec::new();
        for edge in plan.switch_sources.iter().chain(plan.remove.iter()) {
            if self.remove_edge(edge) {
                removed.push(edge.clone());
            }
        }
        // Whatever the successor still holds stops too: its send gate and
        // the routes leaving it (its receive routes are already gone if its
        // receive was withdrawn; a send-only loss keeps what it hears).
        for edge in self.edges_of(&successor) {
            let receive_lost = edge.receiver == successor && !self.may_receive(&successor);
            if (edge.source == successor || receive_lost) && self.remove_edge(&edge) {
                removed.push(edge);
            }
        }
        let mut senders = Vec::new();
        for c in [&incumbent, &successor] {
            if self.attachments.get(c).is_some_and(|a| a.sends) {
                senders.push(c.clone());
            }
        }
        let incumbent_state = match &variant {
            MoveVariant::TransferResponsibility { disposition, .. }
                if *disposition == Disposition::Observe =>
            {
                AttachmentState::Active
            }
            _ => AttachmentState::Retired,
        };
        let g_inc = self.generation();
        let g_suc = self.generation();
        self.set_attachment(&incumbent, g_inc, false, incumbent_state);
        self.set_attachment(&successor, g_suc, false, AttachmentState::Active);
        self.busy.remove(&incumbent);
        self.busy.remove(&successor);
        self.receipts.set(original, ReceiptState::Revoked);
        self.route_generation = self.route_generation.max(plan.route_generation) + 1;
        let route_generation = self.route_generation;
        // The cut did happen: the phase says so (a restoring caller such as
        // the handoff family proceeds, and the gate clips anything it maps
        // onto the successor), while the receipt says `Revoked`.
        self.moves.get_mut(original).expect("present").phase = MovePhase::Alone {
            route_generation,
            retired: RetireReason::Revoked,
        };
        let mut touched: BTreeSet<ConnectionId> = BTreeSet::from([incumbent, successor]);
        for e in &removed {
            touched.insert(e.source.clone());
            touched.insert(e.receiver.clone());
        }
        let mut effects = vec![
            Effect::Settle {
                original: original.clone(),
                state: ReceiptState::Revoked,
            },
            Effect::FenceRoutes {
                route_generation,
                removed,
                senders,
            },
            Effect::Hint {
                route_generation,
                participants: self.participants_of(&touched),
            },
        ];
        for (participant, withdrawal, _) in deferred {
            effects.extend(self.fence_participant(&participant, withdrawal));
        }
        effects
    }

    fn set_attachment(
        &mut self,
        c: &ConnectionId,
        generation: u64,
        sends: bool,
        state: AttachmentState,
    ) {
        if let Some(a) = self.attachments.get_mut(c) {
            a.generation = generation;
            a.sends = sends;
            a.state = state;
        }
    }

    fn participants_of(&self, connections: &BTreeSet<ConnectionId>) -> BTreeSet<ParticipantId> {
        connections
            .iter()
            .filter_map(|c| self.attachments.get(c))
            .map(|a| a.participant.clone())
            .collect()
    }

    // ---- retirement -----------------------------------------------------

    /// The successor presented media. Retires the draining receiver only if
    /// `presented` names exactly the move's required receive tracks.
    pub fn presented(&mut self, original: &OriginalId, presented: &[TrackKey]) -> Vec<Effect> {
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        if !matches!(m.phase, MovePhase::Draining { .. }) {
            return Vec::new();
        }
        let required: BTreeSet<&TrackKey> = m
            .request
            .required
            .iter()
            .filter(|k| k.direction == Direction::Receive)
            .collect();
        let given: BTreeSet<&TrackKey> = presented.iter().collect();
        if required.is_empty() || given.len() != presented.len() || given != required {
            return Vec::new();
        }
        self.retire(original, RetireReason::Takeover)
    }

    fn retire(&mut self, original: &OriginalId, reason: RetireReason) -> Vec<Effect> {
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        let MovePhase::Draining {
            route_generation, ..
        } = m.phase
        else {
            return Vec::new();
        };
        let receiver = m.request.variant.incumbent().clone();
        let removed = self.edges_of(&receiver);
        for edge in &removed {
            self.remove_edge(edge);
        }
        let g = self.generation();
        self.set_attachment(&receiver, g, false, AttachmentState::Retired);
        self.busy.remove(&receiver);
        self.moves.get_mut(original).expect("present").phase = MovePhase::Alone {
            route_generation,
            retired: reason,
        };
        vec![Effect::RetireReceiver {
            original: original.clone(),
            receiver,
            reason,
            removed,
        }]
    }

    /// A typed deadline fired for this original. A timer of another kind,
    /// an early, late or repeated wakeup is a no-op.
    pub fn expire(&mut self, original: &OriginalId, timer: TimerKind, now: u64) -> Vec<Effect> {
        self.at(now);
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        match (timer, &m.phase) {
            (TimerKind::Preparation, MovePhase::Reserving | MovePhase::Preparing)
                if now >= m.request.deadline =>
            {
                self.abandon(original, MovePhase::Expired, ReceiptState::Expired)
            }
            (TimerKind::Drain, MovePhase::Draining { until, .. }) if now >= *until => {
                self.retire(original, RetireReason::Deadline)
            }
            _ => Vec::new(),
        }
    }

    /// Cancel before the cut. A cut in flight or published cannot be cancelled.
    pub fn cancel(&mut self, original: &OriginalId) -> Result<Vec<Effect>, MoveError> {
        let m = self.moves.get(original).ok_or(MoveError::UnknownOriginal)?;
        match m.phase {
            MovePhase::Reserving | MovePhase::Preparing => {
                Ok(self.abandon(original, MovePhase::Cancelled, ReceiptState::Cancelled))
            }
            MovePhase::Cancelled => Ok(Vec::new()),
            MovePhase::CutInFlight { .. } | MovePhase::Uncertain { .. } => {
                Err(MoveError::NotPreparing)
            }
            _ => Err(MoveError::AlreadyPublished),
        }
    }

    fn abandon(
        &mut self,
        original: &OriginalId,
        phase: MovePhase,
        state: ReceiptState,
    ) -> Vec<Effect> {
        let m = self.moves.get_mut(original).expect("caller checked");
        let was_reserving = m.phase == MovePhase::Reserving;
        m.phase = phase;
        let incumbent = m.request.variant.incumbent().clone();
        let successor = m.request.variant.successor().clone();
        let replace = matches!(m.request.variant, MoveVariant::ReplaceAttachment { .. });
        self.busy.remove(&incumbent);
        self.busy.remove(&successor);
        if replace {
            if let Some(a) = self.attachments.get_mut(&successor) {
                if a.state == AttachmentState::Candidate(original.clone()) {
                    a.state = AttachmentState::Active;
                }
            }
        }
        self.receipts.set(original, state.clone());
        if was_reserving {
            // Nothing was prepared. The durable writer always reports how the
            // reservation ended; a late success is released in `reserved`.
            // No run-time read of durable state.
            return vec![Effect::Settle {
                original: original.clone(),
                state,
            }];
        }
        vec![
            Effect::Discard {
                original: original.clone(),
                candidate: successor,
            },
            Effect::ReleaseReservation {
                original: original.clone(),
            },
            Effect::Settle {
                original: original.clone(),
                state,
            },
        ]
    }

    // ---- authority ------------------------------------------------------

    /// A policy owner withdrew a permission from `participant` and published
    /// `epoch`. Only that participant's routes and moves are affected.
    /// Revocation before the cut denies activation; a cut in flight is
    /// withdrawn in the turn that learns it published; a stale (older or equal)
    /// epoch changes nothing.
    pub fn withdraw(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
        epoch: u64,
    ) -> Vec<Effect> {
        if epoch > self.epoch(participant) {
            // Fail closed: the permission gate keeps this direction shut
            // until membership publishes a new epoch for the participant.
            let w = self.withdrawn.entry(participant.clone()).or_default();
            w.0 |= withdrawal.send();
            w.1 |= withdrawal.receive();
        }
        self.withdraw_inner(participant, withdrawal, epoch)
    }

    fn withdraw_inner(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
        epoch: u64,
    ) -> Vec<Effect> {
        let current = self.epochs.get(participant).copied().unwrap_or(0);
        let mut effects = Vec::new();
        let involved: Vec<OriginalId> = self
            .moves
            .iter()
            .filter(|(_, m)| !m.phase.is_terminal())
            .filter(|(_, m)| m.expected.epochs.iter().any(|(p, _)| p == participant))
            .map(|(o, _)| o.clone())
            .collect();
        if epoch <= current {
            return effects;
        }
        self.epochs.insert(participant.clone(), epoch);
        for original in involved {
            let phase = self.moves[&original].phase.clone();
            match phase {
                MovePhase::Reserving | MovePhase::Preparing => {
                    effects.extend(self.abandon(
                        &original,
                        MovePhase::Revoked,
                        ReceiptState::Revoked,
                    ));
                }
                MovePhase::CutInFlight { .. } | MovePhase::Uncertain { .. } => {
                    let m = self.moves.get_mut(&original).expect("present");
                    m.deferred.push((participant.clone(), withdrawal, epoch));
                    if withdrawal.send() {
                        let gated: Vec<ConnectionId> =
                            [m.request.variant.incumbent(), m.request.variant.successor()]
                                .into_iter()
                                .filter(|c| {
                                    self.attachments
                                        .get(*c)
                                        .is_some_and(|a| &a.participant == participant && a.sends)
                                })
                                .cloned()
                                .collect();
                        for c in &gated {
                            if let Some(a) = self.attachments.get_mut(c) {
                                a.sends = false;
                            }
                        }
                        if !gated.is_empty() {
                            effects.push(Effect::FenceSenders { senders: gated });
                        }
                    }
                    if withdrawal.receive() {
                        // The participant stops receiving in this turn: its
                        // cut connections drop out of the published
                        // receivers (`receivers` reads the gate) and lose
                        // the routes into them now.
                        let m = &self.moves[&original];
                        let cut: Vec<ConnectionId> =
                            [m.request.variant.incumbent(), m.request.variant.successor()]
                                .into_iter()
                                .filter(|c| {
                                    self.attachments
                                        .get(*c)
                                        .is_some_and(|a| &a.participant == participant)
                                })
                                .cloned()
                                .collect();
                        for c in &cut {
                            effects.extend(self.fence_receive_in_cut(c));
                        }
                    }
                }
                MovePhase::Draining { .. } => {
                    let receiver_owner = self
                        .attachments
                        .get(self.moves[&original].request.variant.incumbent())
                        .map(|a| &a.participant);
                    if withdrawal.receive() && receiver_owner == Some(participant) {
                        effects.extend(self.retire(&original, RetireReason::Revoked));
                    }
                }
                _ => {}
            }
        }
        effects.extend(self.fence_participant(participant, withdrawal));
        effects
    }

    fn fence_participant(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
    ) -> Vec<Effect> {
        let connections: Vec<ConnectionId> = self
            .attachments
            .iter()
            .filter(|(c, a)| {
                &a.participant == participant
                    && a.state != AttachmentState::Retired
                    && !self.cut_in_flight(c)
            })
            .map(|(c, _)| c.clone())
            .collect();
        let mut removed = Vec::new();
        let mut senders = Vec::new();
        for c in &connections {
            for edge in self.edges_of(c) {
                let drop = (withdrawal.send() && &edge.source == c)
                    || (withdrawal.receive() && &edge.receiver == c);
                if drop && self.remove_edge(&edge) {
                    removed.push(edge);
                }
            }
            if withdrawal.send() {
                let g = self.generation();
                if let Some(a) = self.attachments.get_mut(c) {
                    if a.sends {
                        senders.push(c.clone());
                    }
                    a.sends = false;
                    a.generation = g;
                }
            }
        }
        if removed.is_empty() && senders.is_empty() {
            return Vec::new();
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let mut touched: BTreeSet<ConnectionId> = BTreeSet::new();
        for e in &removed {
            touched.insert(e.source.clone());
            touched.insert(e.receiver.clone());
        }
        vec![
            Effect::FenceRoutes {
                route_generation,
                removed,
                senders,
            },
            Effect::Hint {
                route_generation,
                participants: self.participants_of(&touched),
            },
        ]
    }

    /// End the Session: fence every route at once, then report cleanup work.
    /// Access stops in this turn; teardown confirmation is the caller's.
    pub fn end(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        let originals: Vec<OriginalId> = self.moves.keys().cloned().collect();
        for original in originals {
            match self.moves[&original].phase {
                MovePhase::Reserving | MovePhase::Preparing => effects.extend(self.abandon(
                    &original,
                    MovePhase::Cancelled,
                    ReceiptState::Cancelled,
                )),
                MovePhase::Draining { .. } => {
                    effects.extend(self.retire(&original, RetireReason::Ended))
                }
                _ => {}
            }
        }
        let removed: Vec<Edge> = self.edges.iter().cloned().collect();
        for edge in &removed {
            self.remove_edge(edge);
        }
        let senders: Vec<ConnectionId> = self
            .attachments
            .iter()
            .filter(|(_, a)| a.sends)
            .map(|(c, _)| c.clone())
            .collect();
        for a in self.attachments.values_mut() {
            a.sends = false;
            a.state = AttachmentState::Retired;
        }
        self.route_generation += 1;
        effects.push(Effect::FenceRoutes {
            route_generation: self.route_generation,
            removed,
            senders,
        });
        effects
    }

    // ---- reads ----------------------------------------------------------

    /// Ordinary status: one scoped lookup, no journal.
    pub fn receipt(&self, original: &OriginalId) -> Option<&Receipt> {
        self.receipts.get(original)
    }

    pub fn phase(&self, original: &OriginalId) -> Option<&MovePhase> {
        self.moves.get(original).map(|m| &m.phase)
    }

    pub fn attachment(&self, connection: &ConnectionId) -> Option<&Attachment> {
        self.attachments.get(connection)
    }

    pub fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.edges.iter()
    }

    pub fn route_generation(&self) -> u64 {
        self.route_generation
    }

    pub fn epoch(&self, participant: &ParticipantId) -> u64 {
        self.epochs.get(participant).copied().unwrap_or(0)
    }

    pub fn work(&self) -> SessionWork {
        self.work
    }

    pub fn receipt_count(&self) -> usize {
        self.receipts.len()
    }
}

#[cfg(test)]
mod gate_tests {
    //! The permission gate and the private-floor hook, exercised by callers
    //! that skip every other module's checks.
    use super::*;
    use crate::moves::{Disposition, MoveRequest, MoveVariant, RoleScope};

    fn c(x: &str) -> ConnectionId {
        ConnectionId::new(x).unwrap()
    }
    fn p(x: &str) -> ParticipantId {
        ParticipantId::new(x).unwrap()
    }
    fn o(x: &str) -> OriginalId {
        OriginalId::new(x).unwrap()
    }
    fn e(s: &str, r: &str) -> Edge {
        Edge {
            source: c(s),
            receiver: c(r),
            track: TrackId::new("audio").unwrap(),
        }
    }
    fn full(epoch: u64) -> Option<Permit> {
        Some(Permit {
            epoch,
            may_send: true,
            may_receive: true,
        })
    }

    /// r (customer), a (agent), x (supervisor), b (consultant).
    fn session() -> Session {
        let mut s = Session::new(16);
        for (conn, who) in [
            ("r", "customer"),
            ("a", "agent"),
            ("x", "supervisor"),
            ("b", "consultant"),
        ] {
            s.permit(&p(who), full(1));
            s.attach(c(conn), p(who)).unwrap();
        }
        s
    }

    #[test]
    fn nothing_attaches_or_routes_without_a_permit() {
        let mut s = Session::new(4);
        assert_eq!(s.attach(c("m"), p("mallory")), Err(MoveError::NotPermitted));
        let mut s2 = session();
        s2.permit(&p("customer"), None);
        assert_eq!(s2.subscribe(e("a", "r")), Err(MoveError::NotPermitted));
        assert_eq!(s2.subscribe(e("r", "a")), Err(MoveError::NotPermitted));
        assert!(s.edges().next().is_none());
    }

    #[test]
    fn a_policy_withdrawal_stays_shut_until_a_new_epoch() {
        let mut s = session();
        s.subscribe(e("a", "r")).unwrap();
        s.withdraw(&p("customer"), Withdrawal::Receive, 1);
        assert!(s.edges().next().is_none());
        // The permit still says may_receive; the withdrawal wins.
        assert_eq!(s.subscribe(e("a", "r")), Err(MoveError::NotPermitted));
        s.set_programme(&c("r"), &[(c("a"), TrackId::new("audio").unwrap())])
            .unwrap();
        assert!(s.edges().next().is_none(), "restoration clipped");
        // The customer still speaks: only receive was withdrawn.
        s.subscribe(e("r", "a")).unwrap();
        // Membership publishes a new epoch: the gate opens again.
        s.permit(&p("customer"), full(2));
        s.subscribe(e("a", "r")).unwrap();
    }

    #[test]
    fn a_send_withdrawal_holds_at_the_gate_whatever_the_permit_says() {
        let mut s = session();
        s.subscribe(e("r", "a")).unwrap();
        let next = s.epoch(&p("customer")) + 1;
        s.withdraw(&p("customer"), Withdrawal::Send, next);
        assert!(s.edges().next().is_none());
        // Membership republishes the same epoch (a role refresh): the
        // policy withdrawal still wins, no send gate reopens.
        s.permit(&p("customer"), full(1));
        assert!(!s.attachment(&c("r")).unwrap().sends);
        assert_eq!(s.subscribe(e("r", "a")), Err(MoveError::NotPermitted));
        // A new attachment of the customer starts muted and cannot route.
        s.attach(c("r2"), p("customer")).unwrap();
        // The gate itself refuses, even with the send gate forced open.
        s.attachments.get_mut(&c("r2")).unwrap().sends = true;
        assert_eq!(s.subscribe(e("r2", "a")), Err(MoveError::NotPermitted));
        s.set_programme(&c("a"), &[(c("r2"), TrackId::new("audio").unwrap())])
            .unwrap();
        assert!(s.edges().next().is_none(), "programme clipped");
        // The customer still hears: only send was withdrawn.
        s.subscribe(e("a", "r")).unwrap();
        // A new epoch opens it again.
        s.permit(&p("customer"), full(2));
        s.subscribe(e("r", "x")).unwrap();
    }

    #[test]
    fn floors_mute_and_seal_against_any_caller() {
        let mut s = session();
        let k = o("k1");
        s.set_floor(&c("b"), Some(Floor::Muted(k.clone())));
        s.set_floor(&c("r"), Some(Floor::Held(k.clone())));
        assert_eq!(s.subscribe(e("a", "b")), Err(MoveError::Busy), "muted");
        assert_eq!(s.subscribe(e("b", "x")), Err(MoveError::Busy), "muted");
        s.subscribe(e("a", "r")).unwrap();
        s.subscribe(e("r", "x")).unwrap();
        // Apply: primary and candidate become Private.
        s.set_floor(&c("a"), Some(Floor::Private(k.clone())));
        s.set_floor(&c("b"), Some(Floor::Private(k.clone())));
        s.subscribe(e("a", "b")).unwrap();
        s.subscribe(e("b", "a")).unwrap();
        assert_eq!(
            s.subscribe(e("a", "x")),
            Err(MoveError::Busy),
            "no leak out"
        );
        assert_eq!(s.subscribe(e("x", "b")), Err(MoveError::Busy), "no leak in");
        assert_eq!(
            s.set_programme(&c("x"), &[(c("a"), TrackId::new("audio").unwrap())]),
            Err(MoveError::Busy)
        );
        // Removal always passes: the outside receiver's programme can drop a.
        s.set_programme(&c("r"), &[]).unwrap();
        // Another consultation's private connection does not join this one.
        s.set_floor(&c("x"), Some(Floor::Private(o("k2"))));
        assert_eq!(s.subscribe(e("a", "x")), Err(MoveError::Busy));
        s.set_floor(&c("a"), None);
        s.set_floor(&c("x"), None);
        s.subscribe(e("a", "x")).unwrap();
    }

    #[test]
    fn floors_refuse_moves_except_the_consultations_own_transfer() {
        use crate::session::{Direction, TrackKey};
        let mut s = session();
        s.permit(&p("customer"), full(1));
        s.attach(c("r2"), p("customer")).unwrap();
        let k = o("k1");
        s.set_floor(&c("r"), Some(Floor::Held(k.clone())));
        let req = |variant, original: &str| MoveRequest {
            original: o(original),
            digest: "d".into(),
            variant,
            required: vec![TrackKey {
                track: TrackId::new("audio").unwrap(),
                direction: Direction::Receive,
            }],
            deadline: 10,
            drain: None,
            durable: false,
            successor_may_receive: BTreeSet::new(),
        };
        assert_eq!(
            s.admit(req(
                MoveVariant::ReplaceAttachment {
                    participant: p("customer"),
                    old: c("r"),
                    new: c("r2"),
                },
                "m1"
            )),
            Err(MoveError::Busy),
            "a held remote cannot replace its device mid-consultation"
        );
        s.set_floor(&c("a"), Some(Floor::Private(k.clone())));
        s.set_floor(&c("b"), Some(Floor::Private(k.clone())));
        let transfer = MoveVariant::TransferResponsibility {
            from: p("agent"),
            from_connection: c("a"),
            to: p("consultant"),
            to_connection: c("b"),
            disposition: Disposition::Observe,
            scope: RoleScope::Session,
        };
        assert!(s.admit(req(transfer, "h1")).is_ok());
        assert!(s.in_move(&c("a")) && s.in_move(&c("b")));
    }

    #[test]
    fn a_move_cannot_make_an_unpermitted_participant_a_source() {
        use crate::session::{Direction, TrackKey};
        let mut s = session();
        // The consultant is an Observer: attached muted, may not send.
        s.permit(
            &p("consultant"),
            Some(Permit {
                epoch: 1,
                may_send: false,
                may_receive: true,
            }),
        );
        let transfer = MoveVariant::TransferResponsibility {
            from: p("agent"),
            from_connection: c("a"),
            to: p("consultant"),
            to_connection: c("b"),
            disposition: Disposition::Observe,
            scope: RoleScope::Session,
        };
        let request = MoveRequest {
            original: o("h1"),
            digest: "d".into(),
            variant: transfer,
            required: vec![TrackKey {
                track: TrackId::new("audio").unwrap(),
                direction: Direction::Receive,
            }],
            deadline: 10,
            drain: None,
            durable: false,
            successor_may_receive: BTreeSet::from([c("r")]),
        };
        assert_eq!(s.admit(request.clone()), Err(MoveError::NotPermitted));
        // A receive-only policy withdrawal blocks a move that adds receive routes.
        s.permit(&p("consultant"), full(1));
        let next = s.epoch(&p("consultant")) + 1;
        s.withdraw(&p("consultant"), Withdrawal::Receive, next);
        assert_eq!(s.admit(request), Err(MoveError::NotPermitted));
    }

    /// A transfer from the agent to the consultant is cut in flight; the
    /// adapter already holds the post-cut table.
    fn transfer_cut_in_flight() -> (Session, std::sync::Arc<crate::routes::RouteView>) {
        transfer_cut_with(BTreeSet::from([c("r")]))
    }

    fn transfer_cut_with(
        successor_may_receive: BTreeSet<ConnectionId>,
    ) -> (Session, std::sync::Arc<crate::routes::RouteView>) {
        use crate::session::{Direction, TrackKey};
        let mut s = session();
        let view = s.route_view();
        for (src, rcv) in [("r", "a"), ("a", "r"), ("x", "b")] {
            s.subscribe(e(src, rcv)).unwrap();
        }
        let request = MoveRequest {
            original: o("h1"),
            digest: "d".into(),
            variant: MoveVariant::TransferResponsibility {
                from: p("agent"),
                from_connection: c("a"),
                to: p("consultant"),
                to_connection: c("b"),
                disposition: Disposition::Leave,
                scope: RoleScope::Session,
            },
            required: vec![TrackKey {
                track: TrackId::new("audio").unwrap(),
                direction: Direction::Receive,
            }],
            deadline: 100,
            drain: None,
            durable: false,
            successor_may_receive: successor_may_receive.clone(),
        };
        let AdmitOutcome::Accepted(effects) = s.admit(request).unwrap() else {
            panic!("accepted")
        };
        let generation = effects
            .iter()
            .find_map(|e| match e {
                Effect::Prepare { generation, .. } => Some(*generation),
                _ => None,
            })
            .unwrap();
        let rx = TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        };
        s.observe_ready(&o("h1"), &rx, generation);
        s.begin_cut(&o("h1"), 1).unwrap();
        s.publish_routes();
        let pending = view.pending(&o("h1")).expect("post-cut table");
        assert_eq!(
            pending.admits(&c("r"), &c("b"), &TrackId::new("audio").unwrap()),
            !successor_may_receive.is_empty()
        );
        (s, view)
    }

    fn no_media_reaches(view: &crate::routes::RouteView, who: &str) {
        let audio = TrackId::new("audio").unwrap();
        let tables: Vec<_> = std::iter::once(view.current())
            .chain(view.pending(&o("h1")))
            .collect();
        for t in tables {
            assert!(t.fences_receive(who), "{who} still receives");
            for src in ["r", "a", "x", "b"] {
                assert!(!t.admits(&c(src), &c(who), &audio), "{src} reaches {who}");
            }
        }
    }

    #[test]
    fn a_successor_revoked_during_the_cut_stops_receiving_in_the_revoking_turn() {
        // Membership revokes the consultant (permit gone) while the cut that
        // makes it the agent's successor is in flight.
        let (mut s, view) = transfer_cut_in_flight();
        let effects = s.permit(&p("consultant"), None);
        assert!(effects
            .iter()
            .any(|x| matches!(x, Effect::FenceRoutes { removed, .. }
                if removed.contains(&e("x", "b")))));
        s.publish_routes();
        no_media_reaches(&view, "b");
        // The adapter reports the publication: settled Revoked, no route for
        // the successor, and the customer's old leg to the agent is cut.
        let out = s.complete_cut(&o("h1"), CutOutcome::Published, 2).unwrap();
        assert!(out.contains(&Effect::Settle {
            original: o("h1"),
            state: ReceiptState::Revoked,
        }));
        s.publish_routes();
        no_media_reaches(&view, "b");
        assert!(!s
            .edges()
            .any(|x| x.source == c("b") || x.receiver == c("b")));
        assert!(!s
            .edges()
            .any(|x| x.source == c("a") || x.receiver == c("a")));
        // An unguarded caller cannot put it back.
        assert_eq!(s.subscribe(e("r", "b")), Err(MoveError::NotPermitted));
        s.set_programme(&c("b"), &[(c("r"), TrackId::new("audio").unwrap())])
            .unwrap();
        assert!(!s.edges().any(|x| x.receiver == c("b")));
    }

    #[test]
    fn a_policy_receive_withdrawal_during_the_cut_fences_the_successor_now() {
        let (mut s, view) = transfer_cut_in_flight();
        let next = s.epoch(&p("consultant")) + 1;
        s.withdraw(&p("consultant"), Withdrawal::Receive, next);
        s.publish_routes();
        no_media_reaches(&view, "b");
        s.complete_cut(&o("h1"), CutOutcome::Published, 2).unwrap();
        assert_eq!(s.receipt(&o("h1")).unwrap().state, ReceiptState::Revoked);
        s.publish_routes();
        no_media_reaches(&view, "b");
    }

    #[test]
    fn a_receive_only_loss_without_receive_routes_publishes_and_fences_by_direction() {
        // The move gives the consultant no receive routes: losing receive
        // during the cut does not undo the transfer. The consultant speaks
        // to the customer and hears nothing.
        let (mut s, view) = transfer_cut_with(BTreeSet::new());
        let next = s.epoch(&p("consultant")) + 1;
        s.withdraw(&p("consultant"), Withdrawal::Receive, next);
        s.publish_routes();
        no_media_reaches(&view, "b");
        s.complete_cut(&o("h1"), CutOutcome::Published, 2).unwrap();
        assert!(matches!(
            s.receipt(&o("h1")).unwrap().state,
            ReceiptState::Published { .. }
        ));
        s.publish_routes();
        no_media_reaches(&view, "b");
        let audio = TrackId::new("audio").unwrap();
        assert!(view.current().admits(&c("b"), &c("r"), &audio));
    }

    #[test]
    fn a_binding_fence_during_the_cut_withdraws_the_routes_into_the_successor() {
        let (mut s, view) = transfer_cut_in_flight();
        let effects = s.fence_connection(&c("b"));
        assert!(effects
            .iter()
            .any(|x| matches!(x, Effect::FenceRoutes { removed, .. }
                if removed.contains(&e("x", "b")))));
        s.publish_routes();
        no_media_reaches(&view, "b");
        s.complete_cut(&o("h1"), CutOutcome::Published, 2).unwrap();
        assert_eq!(s.receipt(&o("h1")).unwrap().state, ReceiptState::Revoked);
        s.publish_routes();
        no_media_reaches(&view, "b");
        assert_eq!(
            s.attachment(&c("b")).map(|a| &a.state),
            Some(&AttachmentState::Retired)
        );
    }

    #[test]
    fn a_binding_fence_clears_the_connection_for_every_caller() {
        let mut s = session();
        s.subscribe(e("r", "a")).unwrap();
        s.subscribe(e("a", "r")).unwrap();
        let effects = s.fence_connection(&c("a"));
        assert!(effects
            .iter()
            .any(|x| matches!(x, Effect::FenceRoutes { removed, senders, .. }
            if removed.len() == 2 && senders == &vec![c("a")])));
        assert!(s.is_fenced(&c("a")));
        assert!(s.edges().next().is_none());
        // The agent's permit is untouched, yet nothing reaches or leaves `a`.
        assert!(s.permit_of(&p("agent")).is_some());
        assert!(s.subscribe(e("r", "a")).is_err());
        let _ = s.set_programme(&c("r"), &[(c("a"), TrackId::new("audio").unwrap())]);
        assert!(!s.edges().any(|x| x.source == c("a")));
        assert_eq!(s.attach(c("a"), p("agent")), Err(MoveError::Conflict));
        // A fence that arrives before the attach refuses the attach.
        s.fence_connection(&c("late"));
        assert_eq!(
            s.attach(c("late"), p("agent")),
            Err(MoveError::NotPermitted)
        );
        // Another device of the same participant is unaffected.
        s.attach(c("a2"), p("agent")).unwrap();
        s.subscribe(e("a2", "r")).unwrap();
    }
}
