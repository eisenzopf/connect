//! One live Session: its attachments, the directed subscriptions between them,
//! membership epochs, in-flight moves and current receipts.
//!
//! Every method is one bounded synchronous step. None waits, performs I/O or
//! touches storage. Work is proportional to the named attachments and their
//! edges, never to the size of the deployment.
mod admission;
mod offers;
pub use offers::Negotiation;
mod appearance;
mod authority;
pub(crate) mod consultation;
mod cut;
#[cfg(test)]
mod gate_tests;
mod publication;
mod retirement;
mod selected;
mod target;
mod topology;
use selected::EdgeVersion;
pub use selected::{DirectedEdgeWitness, ProjectionEpoch};
#[cfg(any(test, feature = "store-projection"))]
pub use selected::{DirectionObservation, ProjectedEdge};

use crate::ids::{ConnectionId, OriginalId, ParticipantId, TrackId};
use crate::moves::selection::Witness;
use crate::moves::{
    CutAttempt, CutOutcome, CutPlan, CutRefusal, Disposition, Expected, Move, MovePhase,
    MoveRequest, MoveVariant, Readiness, ReadyOutcome, RetireReason, TimerKind,
};
use crate::receipts::{Admission, Receipt, ReceiptIndex, ReceiptState};
use connect_orchestration::{
    typed::{
        connection_selection::{
            step as chart_step, ConnectionSelection as Selection, Event, GuardValues,
            SessionConsultation, State,
        },
        Refusal, Step,
    },
    Effect as Command,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Exact queue edits produced by one turn. A cut suspends the preparation
/// timer until the adapter reports a definite non-publication.
pub(crate) enum DeadlineChange {
    Arm(OriginalId, u64, TimerKind),
    Disarm(OriginalId, u64, TimerKind),
}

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
    pub membership_epoch: u64,
    pub participant: ParticipantId,
    /// Advances on every role or lifecycle change of this attachment.
    pub generation: u64,
    /// This device's stay in the call. A changed right to speak keeps it. It
    /// advances once the device is asked to leave, also while a cut is still
    /// in flight, or once its person may no longer listen.
    pub stay: u64,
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
    Reconcile { attempt: CutAttempt },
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
    /// Media first: what one row of a private consultation asks for. The
    /// answer to a shut-off or a restore carries `request`.
    Consultation {
        original: OriginalId,
        row: &'static str,
        effects: &'static [Command],
        request: Option<consultation::Request>,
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
    /// This result names a different attempt or version.
    StaleAttempt,
    StaleRevision,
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
    offers: Option<Box<crate::connection::ConnectionBook<offers::Authority>>>,
    attachments: HashMap<ConnectionId, Attachment>,
    appearances: appearance::Appearances,
    edges: BTreeMap<Edge, EdgeVersion>,
    last_edge_version: u64,
    #[cfg(any(test, feature = "store-projection"))]
    observing: std::sync::Weak<Edge>,
    by_connection: HashMap<ConnectionId, BTreeSet<Edge>>,
    epochs: HashMap<ParticipantId, u64>,
    route_generation: u64,
    conversation: Option<Box<str>>,
    next_generation: u64,
    next_cut: u64,
    // Moves editing opposite ends of one edge wait on each other's
    // physical outcome. Independent cuts may proceed in the same Session.
    publishing: BTreeSet<OriginalId>,
    cut_waiters: HashMap<OriginalId, OriginalId>,
    /// A move being ended in this turn because the call changed under it.
    outdated: Option<OriginalId>,
    ended: bool,
    /// Holds the fenced incarnation until its terminal journal commit.
    pub(crate) interrupted_end: bool,
    pub(crate) terminal_commit: Option<std::sync::Arc<()>>,
    pub(crate) membership_claimed: bool,
    /// A roster handoff whose media cut is published holds revision base+1
    /// until its own signed commit records it: (attempt, base).
    pub(crate) handoff_reservation: Option<(CutAttempt, u64)>,
    pub(crate) roster: Option<Box<crate::membership::Owner>>,
    // Priority closures can race an in-flight journal result. Until the
    // ordered withdrawal turn runs, even a confirmed grant cannot reopen it.
    pub(crate) closing_epochs: Option<std::collections::BTreeMap<ParticipantId, u64>>,
    /// Silenced by an end (`None`, everybody) or a leave that still waits for
    /// the record of an earlier change. No permit comes back meanwhile.
    pub(crate) hushed: BTreeMap<Option<ParticipantId>, u64>,
    moves: HashMap<OriginalId, Move>,
    busy: HashMap<ConnectionId, OriginalId>,
    consultations: consultation::Consultations,
    receipts: ReceiptIndex,
    work: SessionWork,
    scheduled: Vec<DeadlineChange>,
    /// Attachments whose connection ended while a cut that names them was in
    /// flight. They are detached in the turn that learns the cut's outcome.
    pending_detach: BTreeSet<ConnectionId>,
    /// The lock-free route publication media delivery reads.
    view: std::sync::Arc<crate::routes::RouteView>,
    /// Participants the membership owner currently permits. `attach`,
    /// `subscribe` and `set_programme` refuse or clip anything outside it.
    permits: HashMap<ParticipantId, Permit>,
    /// How often each participant's role changed between speaking and
    /// listening, or was granted again under another epoch.
    role_generations: HashMap<ParticipantId, u64>,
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
            offers: None,
            attachments: HashMap::new(),
            appearances: Default::default(),
            edges: BTreeMap::new(),
            last_edge_version: 0,
            #[cfg(any(test, feature = "store-projection"))]
            observing: std::sync::Weak::new(),
            by_connection: HashMap::new(),
            epochs: HashMap::new(),
            route_generation: 0,
            conversation: None,
            next_generation: 0,
            next_cut: 0,
            publishing: BTreeSet::new(),
            cut_waiters: HashMap::new(),
            outdated: None,
            ended: false,
            interrupted_end: false,
            terminal_commit: None,
            membership_claimed: false,
            handoff_reservation: None,
            roster: None,
            closing_epochs: None,
            hushed: BTreeMap::new(),
            moves: HashMap::new(),
            busy: HashMap::new(),
            consultations: consultation::Consultations::default(),
            receipts: ReceiptIndex::new(receipt_capacity),
            work: SessionWork::default(),
            scheduled: Vec::new(),
            pending_detach: BTreeSet::new(),
            view: crate::RouteView::for_session().into(),
            permits: HashMap::new(),
            role_generations: HashMap::new(),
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

    /// A roster can only be installed once for this incarnation. A reused
    /// public name never reuses the physical publication identity.
    pub(crate) fn can_claim_membership(&self, conversation: &str, revision: u64) -> bool {
        !(self.ended
            || self.roster.is_some()
            || self.membership_claimed
            || !self.projected.is_empty()
            || !self.permits.is_empty()
            || self.next_cut != 0
            || self.conversation().is_some_and(|current| {
                current != conversation || self.topology_revision() != revision
            }))
    }

    pub(crate) fn claim_membership(&mut self, conversation: &str, revision: u64) -> bool {
        if !self.can_claim_membership(conversation, revision) {
            return false;
        }
        // The first topology belongs to this roster even before its first
        // attachment. Never inherit a grant from the transition projection.
        self.conversation.get_or_insert_with(|| conversation.into());
        self.view.set_revision(revision);
        self.membership_claimed = true;
        true
    }

    pub(crate) fn has_membership(&self, owner: &std::sync::Weak<crate::RouteView>) -> bool {
        self.membership_claimed && std::ptr::eq(owner.as_ptr(), std::sync::Arc::as_ptr(&self.view))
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
        let mut edges: BTreeSet<_> = self.edges.keys().cloned().collect();
        for edge in &plan.switch_sources {
            if !edges.remove(edge) {
                continue;
            }
            edges.insert(Edge {
                source: successor.clone(),
                receiver: edge.receiver.clone(),
                track: edge.track.clone(),
            });
        }
        for edge in &plan.add_receivers {
            if self.retains_source(incumbent, edge) {
                edges.insert(edge.clone());
            }
        }
        for edge in &plan.remove {
            edges.remove(edge);
        }
        let mut senders = self.senders();
        senders.remove(incumbent);
        if m.issued_sender && self.may_send(successor) {
            senders.insert(successor.clone());
        } else {
            senders.remove(successor);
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
            self.route_generation + 1,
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
            self.edges.keys().cloned().collect(),
            self.senders(),
            self.known(),
            self.receivers(),
        );
        let pending = self
            .publishing
            .iter()
            .filter_map(|original| self.moves.get(original))
            .filter(|m| {
                // A detached participant still owns its in-flight attempt for
                // reconciliation. It can no longer enter a physical cut.
                let incumbent = m.request.variant.incumbent();
                let successor = m.request.variant.successor();
                matches!(m.flow.phase(), MovePhase::CutInFlight { .. })
                    && m.deferred.is_empty()
                    && !self.pending_detach.contains(incumbent)
                    && !self.pending_detach.contains(successor)
                    && self.connection_authorized(incumbent)
                    && self.connection_authorized(successor)
            })
            .filter_map(|m| {
                let plan = m.plan.as_ref()?;
                Some((plan.attempt.clone(), self.projected(m, plan)))
            })
            .collect();
        self.view.publish(current, pending)
    }

    /// Deadline requests emitted by the last turn, for the directory's queue.
    pub(crate) fn take_scheduled(&mut self) -> Vec<DeadlineChange> {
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
        self.permit_at(participant, permit, self.topology_revision())
    }

    pub(crate) fn permit_at(
        &mut self,
        participant: &ParticipantId,
        permit: Option<Permit>,
        revision: u64,
    ) -> Vec<Effect> {
        let Ok(effects) = self.apply_permit(participant, permit, revision) else {
            return Vec::new();
        };
        self.published.insert(participant.clone());
        effects
    }

    fn apply_permit(
        &mut self,
        participant: &ParticipantId,
        permit: Option<Permit>,
        revision: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        use connect_orchestration::{
            typed::session_permit::{step, Event, GuardValues, SessionPermit, State},
            Effect as RuleEffect,
        };
        let hushed = (!self.hushed.is_empty())
            .then(|| [None, Some(participant.clone())])
            .and_then(|who| who.iter().filter_map(|w| self.hushed.get(w)).max().copied());
        let permit = permit.filter(|p| hushed.is_none_or(|epoch| p.epoch > epoch));
        let permit = permit.filter(|p| {
            self.closing_epochs
                .as_ref()
                .and_then(|blocked| blocked.get(participant))
                .is_none_or(|epoch| p.epoch > *epoch)
        });
        let before = self.permits.get(participant).copied();
        if before == permit {
            return Ok(Vec::new());
        }
        // A permit has its own generation. Losing and regaining a role need
        // not change the membership epoch carried by an attachment.
        let previous = self.role_generations.get(participant).copied().unwrap_or(0);
        let state = State {
            session_permit: match (before, previous) {
                (Some(_), _) => SessionPermit::Permitted,
                (None, 0) => SessionPermit::Absent,
                (None, _) => SessionPermit::Withdrawn,
            },
        };
        let next = previous.checked_add(1);
        // At exhaustion even a demotion must remove the previous role.
        // Refuse fresh grants once the last active role is gone.
        let permit = if next.is_none() && before.is_some() {
            None
        } else {
            permit
        };
        let event = if permit.is_some() {
            Event::SessionPermit
        } else {
            Event::SessionPermitWithdrawn
        };
        let guards = GuardValues {
            event_epoch: next,
            fact_epoch: Some(previous),
            event_revision: Some(revision),
            fact_revision: Some(self.topology_revision()),
        };
        match (step(state, event, &guards), permit, next) {
            (Ok((state, row)), Some(_), Some(_))
                if state.session_permit == SessionPermit::Permitted
                    && row.effects == [RuleEffect::AuthorityInstallRoleDelta] => {}
            (Ok((state, row)), None, Some(_))
                if state.session_permit == SessionPermit::Withdrawn
                    && row.effects == [RuleEffect::AuthorityWithdrawSessionPermit] => {}
            // Exhaustion must never preserve an active grant. A subsequent
            // grant cannot wrap the generation and revive an old route.
            (_, None, None) => {}
            _ => return Err(MoveError::NotPermitted),
        }
        self.role_generations
            .insert(participant.clone(), next.unwrap_or(u64::MAX));
        // A new epoch clears policy withdrawals; a send gate one of them
        // closed reopens below if the new permit allows sending.
        let mut send_reopens = false;
        if permit.map(|p| p.epoch) != before.map(|p| p.epoch) {
            self.forget_appearance(participant);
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
                let epoch = self.epoch(participant).saturating_add(1);
                self.withdraw_inner(participant, w, epoch)
            }
            None => Vec::new(),
        };
        if may_send && (!could_send || send_reopens) {
            effects.extend(self.enable_sending(participant));
        }
        Ok(effects)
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
        if self.membership_claimed || self.roster.is_some() || self.published.contains(participant)
        {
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
        let effects = self.apply_permit(
            participant,
            Some(Permit {
                epoch,
                may_send: true,
                may_receive: true,
            }),
            self.topology_revision(),
        )?;
        self.projected.insert(participant.clone(), epoch);
        Ok(effects)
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

    /// The person behind `connection` has a role that listens and may not
    /// speak. The number changes with every change of that role.
    ///
    /// This states the role alone. A person whose membership, credential or
    /// permission ended, or who never had a published role, gives `None`, as
    /// does a speaker, muted or not.
    pub fn listens_only(
        &self,
        connection: &ConnectionId,
        participant: &ParticipantId,
        epoch: u64,
    ) -> Option<u64> {
        let attached = self.attachments.get(connection)?;
        let permit = self.permits.get(participant)?;
        (&attached.participant == participant
            && attached.membership_epoch == epoch
            && matches!(
                attached.state,
                AttachmentState::Active | AttachmentState::Candidate(_)
            )
            && self.published.contains(participant)
            && !self.withdrawn.contains_key(participant)
            && self.connection_authorized(connection)
            && permit.epoch == epoch
            && permit.may_receive
            && !permit.may_send)
            .then(|| self.role_generations.get(participant).copied())
            .flatten()
    }

    /// `source` may only listen, and `receiver` chose to hear them. A listener
    /// has no stream, so neither an edge nor a right to send can be asked for.
    /// What remains is the receiver's own right to hear the public call. This
    /// admits no route.
    fn silent_choice(&self, source: &ConnectionId, receiver: &ConnectionId) -> bool {
        source != receiver
            && self.attachments.get(source).is_some_and(|a| {
                self.listens_only(source, &a.participant, a.membership_epoch)
                    .is_some()
            })
            && self.may_receive(receiver)
            && self.floor_admits(source, receiver)
    }

    /// Both are in the call and `source` only listens. What `receiver` chose to
    /// hear of them stays chosen while a move is prepared: the mover's own, whose
    /// old device this is, or somebody else's. `permits_replacement_silence`
    /// says the same for the device that replaces it. This admits no route.
    pub fn permits_silence(&self, source: &ConnectionId, receiver: &ConnectionId) -> bool {
        [source, receiver].into_iter().all(|id| {
            self.attachments
                .get(id)
                .is_some_and(|a| a.state == AttachmentState::Active)
        }) && self.silent_choice(source, receiver)
    }

    /// The same when one of the two is the device that takes over and the other
    /// stays, as `permits_replacement_receive` says it for a speaker.
    pub fn permits_replacement_silence(
        &self,
        original: &OriginalId,
        source: &ConnectionId,
        receiver: &ConnectionId,
    ) -> bool {
        let Some(MoveVariant::ReplaceAttachment { old, new, .. }) =
            self.moves.get(original).map(|m| &m.request.variant)
        else {
            return false;
        };
        let (kept, before) = if source == new {
            (receiver, (old, receiver))
        } else if receiver == new {
            (source, (source, old))
        } else {
            return false;
        };
        ![old, new].contains(&kept)
            && matches!(
                self.phase(original),
                Some(MovePhase::Preparing | MovePhase::CutInFlight { .. })
            )
            && self.attachments.get(new).is_some_and(
                |a| matches!(&a.state, AttachmentState::Candidate(id) if id == original),
            )
            && self.floor_admits(before.0, before.1)
            && self.silent_choice(source, receiver)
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
        self.retire_blocked_witnesses(connection);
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

    pub(crate) fn owner_tick(&self) -> u64 {
        self.now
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
        // Membership must see the last public device disappear in this turn.
        // A later physical disconnect can only observe an already closed flow.
        let in_flight = self.cut_in_flight(connection);
        let mut effects = self.detach_device(connection);
        if in_flight {
            effects.extend(self.fence_receive_in_cut(connection));
        }
        effects
    }

    // Permanent fences only grow for this Session incarnation.
    pub(crate) fn fence_count(&self) -> usize {
        self.fenced.len()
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
        !self.ended
            && !self.fenced.contains(connection)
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

    // ---- reads ----------------------------------------------------------

    /// Stable chart row that last advanced this move. Refused requests and
    /// duplicate observations do not overwrite the accepted decision.
    pub fn move_transition(&self, original: &OriginalId) -> Option<&'static str> {
        self.moves.get(original).map(|m| m.flow.transition())
    }

    /// Ordinary status: one scoped lookup, no journal.
    pub fn receipt(&self, original: &OriginalId) -> Option<&Receipt> {
        self.receipts.get(original)
    }

    pub fn phase(&self, original: &OriginalId) -> Option<&MovePhase> {
        self.moves.get(original).map(|m| m.flow.phase())
    }

    /// Every attachment this incarnation holds, in any state.
    pub fn attachment_ids(&self) -> Vec<ConnectionId> {
        let mut ids: Vec<_> = self.attachments.keys().cloned().collect();
        ids.sort_unstable();
        ids
    }

    pub fn attachment(&self, connection: &ConnectionId) -> Option<&Attachment> {
        self.attachments.get(connection)
    }

    pub fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.edges.keys()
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
