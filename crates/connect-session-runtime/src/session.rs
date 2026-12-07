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
use crate::receipts::{Receipt, ReceiptIndex, ReceiptState};
use std::collections::{BTreeSet, HashMap};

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
    /// Durable: the reservation is still committing; inspect its outcome
    /// before releasing it.
    InspectReservation { original: OriginalId },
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
}

impl Session {
    pub fn new(receipt_capacity: usize) -> Self {
        Self {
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
        }
    }

    /// The Session's published routes. Media bindings keep this handle; it
    /// stays valid across turns and answers without the owner.
    pub fn route_view(&self) -> std::sync::Arc<crate::routes::RouteView> {
        self.view.clone()
    }

    fn senders(&self) -> BTreeSet<ConnectionId> {
        self.attachments
            .iter()
            .filter(|(_, a)| a.sends && a.state != AttachmentState::Retired)
            .map(|(c, _)| c.clone())
            .collect()
    }

    fn receivers(&self) -> BTreeSet<ConnectionId> {
        self.attachments
            .iter()
            .filter(|(_, a)| a.state != AttachmentState::Retired)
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
        senders.insert(successor.clone());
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
        receivers.insert(successor.clone());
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
                matches!(m.phase, MovePhase::CutInFlight { .. }) && m.deferred.is_empty()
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

    // ---- topology -------------------------------------------------------

    /// Admit a device attachment for a participant. Its sending is enabled.
    pub fn attach(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError> {
        if self.attachments.contains_key(&connection) {
            return Err(MoveError::Conflict);
        }
        let generation = self.generation();
        self.epochs.entry(participant.clone()).or_insert(0);
        self.attachments.insert(
            connection,
            Attachment {
                participant,
                generation,
                sends: true,
                state: AttachmentState::Active,
            },
        );
        Ok(generation)
    }

    /// Install a subscription between two live attachments.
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
        Ok(self.insert_edge(edge))
    }

    /// Replace one receiver's complete programme, as a media audience does:
    /// `sources` is every (source, track) it may receive. Removed routes are
    /// withdrawn in this turn; only affected participants get a hint.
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
        self.receipts.accept(&original, &request.digest);
        if phase == MovePhase::Preparing {
            self.receipts.set(&original, ReceiptState::Preparing);
        }
        self.busy.insert(incumbent, original.clone());
        self.busy.insert(successor.clone(), original.clone());
        if let MoveVariant::ReplaceAttachment { .. } = request.variant {
            if let Some(a) = self.attachments.get_mut(&successor) {
                a.state = AttachmentState::Candidate(original.clone());
            }
        }
        let readiness = Readiness::new(candidate_generation, &request.required);
        self.moves.insert(
            original,
            Move {
                request,
                phase,
                readiness,
                expected,
                plan: None,
                deferred: Vec::new(),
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
                != Some(m.readiness.generation());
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
            // Nothing was prepared. The durable reservation may still commit:
            // inspect it, and release it if it lands (see `reserved`).
            return vec![
                Effect::InspectReservation {
                    original: original.clone(),
                },
                Effect::Settle {
                    original: original.clone(),
                    state,
                },
            ];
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
