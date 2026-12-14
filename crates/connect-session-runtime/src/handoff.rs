//! The handoff family in memory: `session.consult` prepares a private
//! consultation, `session.handoff` commits a responsibility transfer, and
//! `session.consult.return` brings the primary back to the retained remote.
//!
//! - **Prepare** (`session.consult`). The primary and a fresh candidate (the
//!   consultant's device) form a private audience. The candidate is prepared
//!   muted: no route reaches or leaves it until the audience applies. Applying
//!   is one owner step: every outside receiver loses the primary as a source
//!   (the exclusion fence), the primary and candidate hear only each other,
//!   and the retained remote gets its hold treatment. The removed routes are
//!   kept in memory as the held programme. Nothing transient is written: the
//!   durable side sees the accepted intent and the outcome only.
//! - **Commit** (`session.handoff`). The consultant takes the speaking role.
//!   This is the shared move executor's [`MoveVariant::TransferResponsibility`]
//!   with the primary as incumbent and the candidate as successor: the guarded
//!   cut fences the primary's sending and closes the private leg. In the turn
//!   that learns the cut published, the held programme is restored mapped
//!   through the transfer (the remote hears the successor; an observing
//!   primary keeps its authorized receive routes) and the hold ends. A handoff
//!   with no consultation is the plain warm transfer and goes straight to the
//!   executor.
//! - **Return** (`session.consult.return`). A new original linked to the
//!   consultation. The held programme is restored exactly, limited to the
//!   pairs the policy owner authorized at admission, the hold ends and the
//!   candidate, which stays private for life, is detached and closed. The
//!   return completes when the candidate's retirement is observed.
//!
//! Return is not a device replacement or a role transfer, so it does not use
//! the move plan's variants; it has its own small typed phase.
//!
//! Permissions. Every route this module installs after a wait (the mapped
//! routes after a handoff cut, the restored routes of a return) needs both
//! ends still under the participant epochs recorded when the policy owner
//! resolved the permission sets. A withdrawal before, during or after the
//! cut therefore drops the route; it is never installed again from a stale
//! grant.
//!
//! Durable boundary. The module emits intents and outcomes only and never
//! asks to read durable state at run time: an abandoned durable reservation
//! waits for the ordered writer's own report on its `RecordIntent`.
//!
//! Seams. Credential binding and the source lease come from the shared
//! `binding` module: its fences arrive at [`Handoffs::binding_lost`], which
//! fences the connection at once and ends an applied context when the agent
//! or the consultant lost its credential. The private floor is
//! enforced by [`Handoffs::admits`] until the Session's permitted-set gate
//! carries it.
//!
//! [`Handoffs`] is per Session and sits beside its [`Session`]. Each method is
//! one bounded synchronous step inside the caller's owner turn: no I/O, no
//! clock, no storage. Work is proportional to the routes of the three named
//! attachments, never to the number of resident Sessions. A programme change
//! that a guarded cut in flight blocks is not polled: it is retried in
//! [`Handoffs::cut_completed`], the event that unblocks it.
use crate::ids::{ConnectionId, OriginalId, ParticipantId, TrackId};
use crate::moves::{
    CutAttempt, CutOutcome, Disposition, MovePhase, MoveRequest, MoveVariant, Readiness,
    ReadyOutcome, RoleScope, TimerKind,
};
use crate::receipts::{Admission, Receipt, ReceiptIndex, ReceiptState};
use crate::session::{
    AdmitOutcome, AttachmentState, Edge, Effect, MoveError, Session, TrackKey, Withdrawal,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// What the retained remote hears while the consultation holds the primary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldTreatment {
    Silence,
    ConfiguredMedia,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsultRequest {
    pub original: OriginalId,
    /// Canonical intent digest. A retry with another digest conflicts.
    pub digest: String,
    /// The retained remote (the customer's connection). It never receives
    /// private media.
    pub remote: ConnectionId,
    /// The consulting primary's connection.
    pub primary: ConnectionId,
    /// The consultant's fresh connection. It must have no route at admission
    /// and stays private for its whole life.
    pub candidate: ConnectionId,
    /// Tracks of the primary the candidate receives in the private bridge.
    pub primary_tracks: Vec<TrackId>,
    /// Tracks of the candidate the primary receives in the private bridge.
    pub candidate_tracks: Vec<TrackId>,
    /// Tracks the candidate must prove usable before the audience applies.
    pub required: Vec<TrackKey>,
    /// Preparation deadline in caller ticks.
    pub deadline: u64,
    pub hold: HoldTreatment,
    /// As [`MoveRequest::durable`]: preparation waits for the Store worker to
    /// confirm the original.
    pub durable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HandoffRequest {
    /// Expected Session topology revision of the operation.
    pub expected_revision: u64,
    pub original: OriginalId,
    pub digest: String,
    /// The applied consultation this handoff commits, if any. Without one this
    /// is a plain warm transfer between two attached participants.
    pub consultation: Option<OriginalId>,
    pub from: ParticipantId,
    pub from_connection: ConnectionId,
    pub to: ParticipantId,
    pub to_connection: ConnectionId,
    pub disposition: Disposition,
    pub scope: RoleScope,
    pub required: Vec<TrackKey>,
    pub deadline: u64,
    pub durable: bool,
    /// Sources the successor may receive, as the policy owner resolved them.
    pub successor_may_receive: BTreeSet<ConnectionId>,
    /// Receivers that may receive the successor when a held route is mapped
    /// to it. No inherit-everything default.
    pub successor_audience: BTreeSet<ConnectionId>,
    /// Sources an observing former speaker may keep receiving when its held
    /// receive routes are restored.
    pub observer_may_receive: BTreeSet<ConnectionId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReturnRequest {
    pub original: OriginalId,
    pub digest: String,
    pub consultation: OriginalId,
    /// Must name the consultation's retained remote.
    pub retained: ConnectionId,
    /// Held routes (source, receiver) the policy owner authorizes again at
    /// this admission. A held route outside this set stays withdrawn.
    pub authorized: BTreeSet<(ConnectionId, ConnectionId)>,
}

/// The consultation's lifecycle. The private floor holds from `Active`
/// until the context ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsultPhase {
    /// The durable reservation is committing; nothing is prepared.
    Reserving,
    /// The candidate is being prepared muted.
    Preparing,
    /// The private audience is applied.
    Active { route_generation: u64 },
    /// A handoff from this context is between admission and its outcome.
    Committing { handoff: OriginalId },
    /// The handoff published; the held programme waits for a cut in flight
    /// on one of its receivers to finish.
    Restoring { handoff: OriginalId },
    /// A return is restoring the held programme.
    Returning { ret: OriginalId },
    /// A private party's credential was revoked and the context is ending;
    /// the agent's held routes wait for a cut in flight on a receiver.
    Ending { revoked: ConnectionId },
}

impl ConsultPhase {
    /// The private floor: edges touching the primary or the candidate stay
    /// inside the private set.
    pub fn private_floor(&self) -> bool {
        !matches!(self, Self::Reserving | Self::Preparing)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnPhase {
    /// A guarded cut in flight blocks a restored route; retried when it ends.
    Restoring,
    /// Restored; the candidate's retirement is awaited.
    AwaitingRetirement {
        route_generation: u64,
        remote_continuing: bool,
    },
}

/// The operation a durable intent records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Consult,
    Handoff,
    Return,
}

/// A durable outcome of a consultation or return. Handoff outcomes are the
/// executor's [`Effect::Settle`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The private audience applied.
    Applied {
        route_generation: u64,
    },
    /// The primary is back with the remote and the candidate retired.
    Returned {
        route_generation: u64,
        /// False when the remote had already departed: the old engagement is
        /// settled without inventing a continuing call.
        remote_continuing: bool,
    },
    Cancelled,
    Expired,
    Revoked,
    /// A linked handoff's cut published, but its successor's credential was
    /// revoked while the cut was in flight. The cut cannot be undone; no
    /// route was installed for the successor.
    RevokedAtCut {
        route_generation: u64,
    },
    Refused(&'static str),
}

impl Outcome {
    fn receipt(&self) -> ReceiptState {
        match self {
            Self::Applied { route_generation }
            | Self::Returned {
                route_generation, ..
            } => ReceiptState::Published {
                route_generation: *route_generation,
            },
            Self::Cancelled => ReceiptState::Cancelled,
            Self::Expired => ReceiptState::Expired,
            Self::Revoked | Self::RevokedAtCut { .. } => ReceiptState::Revoked,
            Self::Refused(why) => ReceiptState::Refused(why),
        }
    }
}

/// Work the caller dispatches after the turn, routed like [`Effect`]:
/// durable effects to the Store worker, media effects to the adapter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandoffEffect {
    /// An effect of the shared Session executor, unchanged.
    Session(Effect),
    /// Durable: the accepted original, its verb and the consultation it is
    /// linked to. Replaces the executor's `RecordIntent` for a handoff, so
    /// one admission is one intent.
    RecordIntent {
        original: OriginalId,
        digest: String,
        verb: Verb,
        linked: Option<OriginalId>,
    },
    /// Media: prepare the candidate muted for these tracks.
    PrepareMuted {
        original: OriginalId,
        candidate: ConnectionId,
        generation: u64,
        required: Vec<TrackKey>,
    },
    /// The last required track cleared; call [`Handoffs::apply`].
    Runnable { original: OriginalId },
    /// Wake this original at the given tick with a typed timer.
    Schedule {
        original: OriginalId,
        at: u64,
        timer: TimerKind,
    },
    /// Media: release a prepared candidate that will never apply.
    Discard {
        original: OriginalId,
        candidate: ConnectionId,
    },
    /// Durable: release the original's reservation.
    ReleaseReservation { original: OriginalId },
    /// Media: play the hold treatment to the retained remote.
    StartHold {
        original: OriginalId,
        remote: ConnectionId,
        treatment: HoldTreatment,
    },
    /// Media: end the hold treatment.
    StopHold {
        original: OriginalId,
        remote: ConnectionId,
    },
    /// Media: close the private candidate. Its retirement observation
    /// ([`Handoffs::candidate_retired`]) completes the return.
    CloseCandidate {
        original: OriginalId,
        candidate: ConnectionId,
    },
    /// Durable, journal only: an applied consultation's private context
    /// ended because a private party's credential was revoked. One journal
    /// append for the parties and no write to the operation row. It exists
    /// because such an end has no admission of its own: a second `Settle` on
    /// the consultation's original would give one admission two finish
    /// records. The consultation's receipt keeps its `Applied` outcome.
    ContextEnded {
        consultation: OriginalId,
        revoked: ConnectionId,
    },
    /// Notice to the application, not durable: the retained remote has no
    /// party left to talk to (the agent was revoked, or a handoff's
    /// successor was revoked at the cut). What to do (for example requeue
    /// the caller) is the application's decision.
    RemoteAlone {
        original: OriginalId,
        remote: ConnectionId,
    },
    /// Durable: record the outcome. Scheduled outside the media turn.
    Settle {
        original: OriginalId,
        outcome: Outcome,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admitted {
    Accepted(Vec<HandoffEffect>),
    /// The same original with the same intent: read its current receipt.
    Replay(Receipt),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandoffError {
    /// Refused by the shared executor.
    Move(MoveError),
    /// The original exists with another intent digest or as another verb.
    Conflict,
    /// A named attachment belongs to another live consultation.
    Busy,
    UnknownAttachment,
    WrongParticipant,
    InvalidRequest,
    UnknownOriginal,
    /// The consultation is not applied, or already committing or returning.
    NotActive,
    /// Only a consultation that has not applied can be cancelled.
    NotPreparing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyRefusal {
    NotReady,
    NotPreparing,
    Expired,
    /// An affected attachment or participant generation changed, or the
    /// candidate is no longer private.
    Changed,
    /// A guarded cut in flight blocks an affected route. The apply is retried
    /// in [`Handoffs::cut_completed`].
    Busy,
}

#[derive(Clone, Debug)]
struct Consultation {
    request: ConsultRequest,
    /// Participants of the remote, primary and candidate, in that order.
    participants: [ParticipantId; 3],
    phase: ConsultPhase,
    readiness: Readiness,
    attachments: [(ConnectionId, u64); 3],
    epochs: [(ParticipantId, u64); 3],
    /// Routes the exclusion fence removed: every route that touched the
    /// primary when the audience applied.
    held: Vec<Edge>,
    applied_generation: u64,
    /// A private party's credential was revoked while a linked handoff cut
    /// was in flight: if the cut does not publish, the context ends instead
    /// of going back to `Active`.
    ending: Option<ConnectionId>,
    /// Permissions of the held routes as they stood at apply, minus the
    /// withdrawals reported since: an end after a revocation puts back only
    /// what still passes.
    grants: Grants,
}

/// What a consultation-linked handoff needs after it publishes.
#[derive(Clone, Debug)]
struct Link {
    consultation: OriginalId,
    disposition: Disposition,
    successor_may_receive: BTreeSet<ConnectionId>,
    successor_audience: BTreeSet<ConnectionId>,
    observer_may_receive: BTreeSet<ConnectionId>,
    /// Permissions as the policy owner resolved the sets above.
    grants: Grants,
}

#[derive(Clone, Debug)]
struct Return {
    request: ReturnRequest,
    phase: ReturnPhase,
    /// Permissions as the policy owner resolved `request.authorized`.
    grants: Grants,
}

/// Per-Session handoff state. Live records only: a consultation or return
/// leaves memory when it ends, and its bounded receipt answers status.
pub struct Handoffs {
    consultations: HashMap<OriginalId, Consultation>,
    /// The live consultation of each of its three connections.
    by_connection: HashMap<ConnectionId, OriginalId>,
    /// Consultation-linked handoffs until their restoration is done.
    links: HashMap<OriginalId, Link>,
    returns: HashMap<OriginalId, Return>,
    /// Consultations abandoned while their reservation was committing. A
    /// reservation that lands later is released, never activated.
    abandoned_reservations: HashSet<OriginalId>,
    /// Originals whose programme change a cut in flight blocked.
    pending: BTreeSet<OriginalId>,
    receipts: ReceiptIndex,
}

fn live(s: &Session, c: &ConnectionId) -> bool {
    s.attachment(c)
        .is_some_and(|a| a.state != AttachmentState::Retired)
}

type Programme = BTreeSet<(ConnectionId, TrackId)>;

fn programme(s: &Session, receiver: &ConnectionId) -> Programme {
    s.edges()
        .filter(|e| &e.receiver == receiver)
        .map(|e| (e.source.clone(), e.track.clone()))
        .collect()
}

/// Set every receiver's programme, or none. A refusal part-way restores the
/// programmes this call already replaced and drops their effects. The route
/// view publishes once at the end of the owner turn, so media never sees the
/// partial state.
fn set_programmes(
    s: &mut Session,
    changes: BTreeMap<ConnectionId, Programme>,
) -> Result<Vec<Effect>, MoveError> {
    let mut done: Vec<(ConnectionId, Programme)> = Vec::new();
    let mut effects = Vec::new();
    for (receiver, wanted) in changes {
        let before = programme(s, &receiver);
        if before == wanted {
            continue;
        }
        let sources: Vec<_> = wanted.into_iter().collect();
        match s.set_programme(&receiver, &sources) {
            Ok(e) => {
                effects.extend(e);
                done.push((receiver, before));
            }
            Err(err) => {
                for (r, previous) in done.into_iter().rev() {
                    let sources: Vec<_> = previous.into_iter().collect();
                    s.set_programme(&r, &sources)
                        .expect("a programme replaced in this turn can be put back");
                }
                return Err(err);
            }
        }
    }
    Ok(effects)
}

/// The participant epochs a set of permissions was resolved under, and the
/// withdrawals reported since, by direction. A route installed after a wait
/// needs its source still allowed to send and its receiver still allowed to
/// receive: a muted customer keeps hearing the person it was handed to.
#[derive(Clone, Debug, Default)]
struct Grants {
    epochs: BTreeMap<ParticipantId, u64>,
    /// Participant -> (send withdrawn, receive withdrawn, latest epoch).
    withdrawn: BTreeMap<ParticipantId, (bool, bool, u64)>,
}

impl Grants {
    /// Record the current epoch of each participant behind these connections.
    fn resolve<'a>(s: &Session, connections: impl IntoIterator<Item = &'a ConnectionId>) -> Self {
        let epochs = connections
            .into_iter()
            .filter_map(|c| s.attachment(c))
            .map(|a| (a.participant.clone(), s.epoch(&a.participant)))
            .collect();
        Self {
            epochs,
            withdrawn: BTreeMap::new(),
        }
    }

    fn record(&mut self, participant: &ParticipantId, withdrawal: Withdrawal, epoch: u64) {
        if !self.epochs.contains_key(participant) {
            return;
        }
        let entry = self
            .withdrawn
            .entry(participant.clone())
            .or_insert((false, false, 0));
        entry.0 |= matches!(withdrawal, Withdrawal::Send | Withdrawal::All);
        entry.1 |= matches!(withdrawal, Withdrawal::Receive | Withdrawal::All);
        entry.2 = entry.2.max(epoch);
    }

    /// Whether the connection's participant still holds the permission in
    /// one direction (`send` true for the source end of a route). An epoch
    /// change that no reported withdrawal explains fails closed.
    fn allows(&self, s: &Session, c: &ConnectionId, send: bool) -> bool {
        let Some(a) = s.attachment(c) else {
            return false;
        };
        if a.state == AttachmentState::Retired {
            return false;
        }
        let Some(recorded) = self.epochs.get(&a.participant) else {
            return false;
        };
        let now = s.epoch(&a.participant);
        if now == *recorded {
            return true;
        }
        match self.withdrawn.get(&a.participant) {
            Some((send_gone, receive_gone, epoch)) if *epoch == now => {
                if send {
                    !send_gone
                } else {
                    !receive_gone
                }
            }
            _ => false,
        }
    }

    /// Whether the route source -> receiver may be installed now.
    fn route(&self, s: &Session, source: &ConnectionId, receiver: &ConnectionId) -> bool {
        self.allows(s, source, true) && self.allows(s, receiver, false)
    }
}

fn session(effects: Vec<Effect>) -> impl Iterator<Item = HandoffEffect> {
    effects.into_iter().map(HandoffEffect::Session)
}

impl Handoffs {
    pub fn new(receipt_capacity: usize) -> Self {
        Self {
            consultations: HashMap::new(),
            by_connection: HashMap::new(),
            links: HashMap::new(),
            returns: HashMap::new(),
            abandoned_reservations: HashSet::new(),
            pending: BTreeSet::new(),
            receipts: ReceiptIndex::new(receipt_capacity),
        }
    }

    fn replay(
        &self,
        original: &OriginalId,
        digest: &str,
    ) -> Option<Result<Admitted, HandoffError>> {
        self.receipts.get(original).map(|r| {
            if r.digest == digest {
                Ok(Admitted::Replay(r.clone()))
            } else {
                Err(HandoffError::Conflict)
            }
        })
    }

    // ---- prepare: session.consult ---------------------------------------

    /// Admit a consultation. The remote keeps its call; nothing changes on
    /// any route until [`Handoffs::apply`].
    pub fn consult(
        &mut self,
        s: &Session,
        request: ConsultRequest,
    ) -> Result<Admitted, HandoffError> {
        if let Some(answer) = self.replay(&request.original, &request.digest) {
            return answer;
        }
        if s.receipt(&request.original).is_some() || self.links.contains_key(&request.original) {
            return Err(HandoffError::Conflict);
        }
        let named = [&request.remote, &request.primary, &request.candidate];
        if request.digest.is_empty()
            || request.required.is_empty()
            || request.primary_tracks.is_empty()
            || request.candidate_tracks.is_empty()
            || named[0] == named[1]
            || named[0] == named[2]
            || named[1] == named[2]
        {
            return Err(HandoffError::InvalidRequest);
        }
        let mut attachments = Vec::with_capacity(3);
        for c in named {
            match s.attachment(c) {
                None => return Err(HandoffError::UnknownAttachment),
                Some(a) if a.state != AttachmentState::Active => return Err(HandoffError::Busy),
                Some(a) => attachments.push((c.clone(), a.generation, a.participant.clone())),
            }
        }
        // The private set holds two distinct participants and excludes the
        // remote's participant.
        let (rp, pp, cp) = (&attachments[0].2, &attachments[1].2, &attachments[2].2);
        if rp == pp || rp == cp || pp == cp {
            return Err(HandoffError::WrongParticipant);
        }
        if named.iter().any(|c| self.by_connection.contains_key(*c)) {
            return Err(HandoffError::Busy);
        }
        if s.edges()
            .any(|e| e.source == request.candidate || e.receiver == request.candidate)
        {
            return Err(HandoffError::InvalidRequest);
        }
        let participants = [rp.clone(), pp.clone(), cp.clone()];
        let epochs = participants.clone().map(|p| {
            let e = s.epoch(&p);
            (p, e)
        });
        let mut it = attachments.into_iter().map(|(c, g, _)| (c, g));
        let attachments = [
            it.next().expect("three"),
            it.next().expect("three"),
            it.next().expect("three"),
        ];
        let candidate_generation = attachments[2].1;
        let original = request.original.clone();
        let mut effects = vec![HandoffEffect::RecordIntent {
            original: original.clone(),
            digest: request.digest.clone(),
            verb: Verb::Consult,
            linked: None,
        }];
        let phase = if request.durable {
            ConsultPhase::Reserving
        } else {
            effects.push(HandoffEffect::PrepareMuted {
                original: original.clone(),
                candidate: request.candidate.clone(),
                generation: candidate_generation,
                required: request.required.clone(),
            });
            ConsultPhase::Preparing
        };
        effects.push(HandoffEffect::Schedule {
            original: original.clone(),
            at: request.deadline,
            timer: TimerKind::Preparation,
        });
        let admitted = self.receipts.accept(&original, &request.digest);
        debug_assert!(
            matches!(admitted, Admission::New),
            "a held original reached accept"
        );
        if phase == ConsultPhase::Preparing {
            let changed = self.receipts.set(&original, ReceiptState::Preparing);
            debug_assert!(changed, "a new receipt moves on");
        }
        for c in named {
            self.by_connection.insert(c.clone(), original.clone());
        }
        let readiness = Readiness::new(candidate_generation, &request.required);
        self.consultations.insert(
            original,
            Consultation {
                request,
                participants,
                phase,
                readiness,
                attachments,
                epochs,
                held: Vec::new(),
                applied_generation: 0,
                ending: None,
                grants: Grants::default(),
            },
        );
        Ok(Admitted::Accepted(effects))
    }

    /// The Store worker committed the reservation. Preparation starts now; a
    /// reservation that lands after the consultation was abandoned is released.
    pub fn reserved(&mut self, original: &OriginalId) -> Vec<HandoffEffect> {
        if self.abandoned_reservations.remove(original) {
            return vec![HandoffEffect::ReleaseReservation {
                original: original.clone(),
            }];
        }
        let Some(k) = self.consultations.get_mut(original) else {
            return Vec::new();
        };
        if k.phase != ConsultPhase::Reserving {
            return Vec::new();
        }
        k.phase = ConsultPhase::Preparing;
        self.receipts.set(original, ReceiptState::Preparing);
        vec![HandoffEffect::PrepareMuted {
            original: original.clone(),
            candidate: k.request.candidate.clone(),
            generation: k.readiness.generation(),
            required: k.request.required.clone(),
        }]
    }

    /// The Store worker reports that an abandoned reservation never committed.
    pub fn reservation_absent(&mut self, original: &OriginalId) {
        self.abandoned_reservations.remove(original);
    }

    /// One adapter observation for one track of the candidate generation.
    pub fn observe_ready(
        &mut self,
        original: &OriginalId,
        track: &TrackKey,
        generation: u64,
    ) -> (ReadyOutcome, Vec<HandoffEffect>) {
        let Some(k) = self.consultations.get_mut(original) else {
            return (ReadyOutcome::Stale, Vec::new());
        };
        if k.phase != ConsultPhase::Preparing {
            return (ReadyOutcome::Stale, Vec::new());
        }
        let outcome = k.readiness.observe(track, generation);
        let effects = if outcome == ReadyOutcome::AllReady {
            vec![HandoffEffect::Runnable {
                original: original.clone(),
            }]
        } else {
            Vec::new()
        };
        (outcome, effects)
    }

    fn changed(s: &Session, k: &Consultation) -> bool {
        k.attachments
            .iter()
            .any(|(c, g)| s.attachment(c).map(|a| a.generation) != Some(*g))
            || k.epochs.iter().any(|(p, e)| s.epoch(p) != *e)
            || s.attachment(&k.request.candidate).map(|a| a.generation)
                != Some(k.readiness.generation())
    }

    /// Apply the private audience in this owner turn: the exclusion fence,
    /// the private bridge and the hold, published together.
    pub fn apply(
        &mut self,
        s: &mut Session,
        original: &OriginalId,
        now: u64,
    ) -> Result<Vec<HandoffEffect>, ApplyRefusal> {
        let k = self
            .consultations
            .get(original)
            .ok_or(ApplyRefusal::NotPreparing)?;
        if k.phase != ConsultPhase::Preparing {
            return Err(ApplyRefusal::NotPreparing);
        }
        if now >= k.request.deadline {
            return Err(ApplyRefusal::Expired);
        }
        if !k.readiness.ready() {
            return Err(ApplyRefusal::NotReady);
        }
        let (primary, candidate) = (&k.request.primary, &k.request.candidate);
        if Self::changed(s, k)
            || s.edges()
                .any(|e| &e.source == candidate || &e.receiver == candidate)
        {
            return Err(ApplyRefusal::Changed);
        }
        let held: Vec<Edge> = s
            .edges()
            .filter(|e| &e.source == primary || &e.receiver == primary)
            .cloned()
            .collect();
        let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
        for edge in held.iter().filter(|e| &e.source == primary) {
            changes
                .entry(edge.receiver.clone())
                .or_insert_with(|| programme(s, &edge.receiver))
                .remove(&(primary.clone(), edge.track.clone()));
        }
        changes.insert(
            primary.clone(),
            k.request
                .candidate_tracks
                .iter()
                .map(|t| (candidate.clone(), t.clone()))
                .collect(),
        );
        changes.insert(
            candidate.clone(),
            k.request
                .primary_tracks
                .iter()
                .map(|t| (primary.clone(), t.clone()))
                .collect(),
        );
        let applied = match set_programmes(s, changes) {
            Ok(effects) => effects,
            Err(MoveError::Busy) => {
                self.pending.insert(original.clone());
                return Err(ApplyRefusal::Busy);
            }
            Err(_) => return Err(ApplyRefusal::Changed),
        };
        self.pending.remove(original);
        let route_generation = s.route_generation();
        let k = self.consultations.get_mut(original).expect("checked above");
        k.grants = Grants::resolve(s, held.iter().flat_map(|e| [&e.source, &e.receiver]));
        k.held = held;
        k.applied_generation = route_generation;
        k.phase = ConsultPhase::Active { route_generation };
        let outcome = Outcome::Applied { route_generation };
        self.receipts.set(original, outcome.receipt());
        let mut effects: Vec<HandoffEffect> = session(applied).collect();
        effects.push(HandoffEffect::StartHold {
            original: original.clone(),
            remote: k.request.remote.clone(),
            treatment: k.request.hold,
        });
        effects.push(HandoffEffect::Settle {
            original: original.clone(),
            outcome,
        });
        Ok(effects)
    }

    /// The adapter definitely refused to prepare the candidate.
    pub fn prepare_refused(&mut self, original: &OriginalId) -> Vec<HandoffEffect> {
        match self.consultations.get(original).map(|k| &k.phase) {
            Some(ConsultPhase::Preparing) => {
                self.abandon(original, Outcome::Refused("preparation"))
            }
            _ => Vec::new(),
        }
    }

    /// A typed deadline fired. Another kind, an early, late or repeated
    /// wakeup is a no-op.
    pub fn expire(
        &mut self,
        original: &OriginalId,
        timer: TimerKind,
        now: u64,
    ) -> Vec<HandoffEffect> {
        match self.consultations.get(original) {
            Some(k)
                if timer == TimerKind::Preparation
                    && !k.phase.private_floor()
                    && now >= k.request.deadline =>
            {
                self.abandon(original, Outcome::Expired)
            }
            _ => Vec::new(),
        }
    }

    /// Cancel a consultation that has not applied. An applied one ends only
    /// by handoff or return.
    pub fn cancel(&mut self, original: &OriginalId) -> Result<Vec<HandoffEffect>, HandoffError> {
        match self.consultations.get(original) {
            Some(k) if !k.phase.private_floor() => Ok(self.abandon(original, Outcome::Cancelled)),
            Some(_) => Err(HandoffError::NotPreparing),
            None => match self.receipts.get(original).map(|r| &r.state) {
                Some(ReceiptState::Cancelled) => Ok(Vec::new()),
                Some(_) => Err(HandoffError::NotPreparing),
                None => Err(HandoffError::UnknownOriginal),
            },
        }
    }

    fn abandon(&mut self, original: &OriginalId, outcome: Outcome) -> Vec<HandoffEffect> {
        let k = self.forget(original).expect("caller checked");
        self.receipts.set(original, outcome.receipt());
        let settle = HandoffEffect::Settle {
            original: original.clone(),
            outcome,
        };
        if k.phase == ConsultPhase::Reserving {
            // Nothing was prepared. The ordered writer reports how the
            // RecordIntent turned out: a reservation that lands later is
            // released by `reserved`; one that never lands is reported to
            // `reservation_absent`. No durable state is read at run time.
            self.abandoned_reservations.insert(original.clone());
            return vec![settle];
        }
        vec![
            HandoffEffect::Discard {
                original: original.clone(),
                candidate: k.request.candidate.clone(),
            },
            HandoffEffect::ReleaseReservation {
                original: original.clone(),
            },
            settle,
        ]
    }

    /// Remove an ended consultation and its index entries.
    fn forget(&mut self, original: &OriginalId) -> Option<Consultation> {
        let k = self.consultations.remove(original)?;
        for c in [&k.request.remote, &k.request.primary, &k.request.candidate] {
            if self.by_connection.get(c) == Some(original) {
                self.by_connection.remove(c);
            }
        }
        self.pending.remove(original);
        Some(k)
    }

    // ---- commit: session.handoff ----------------------------------------

    /// Admit a handoff as a [`MoveVariant::TransferResponsibility`] move on
    /// the shared executor. Readiness, the guarded cut and its outcome are the
    /// executor's; feed cut outcomes through [`Handoffs::cut_completed`].
    pub fn handoff(
        &mut self,
        s: &mut Session,
        request: HandoffRequest,
    ) -> Result<Admitted, HandoffError> {
        if self.receipts.get(&request.original).is_some() {
            return Err(HandoffError::Conflict);
        }
        let link = match &request.consultation {
            None => {
                if self.by_connection.contains_key(&request.from_connection)
                    || self.by_connection.contains_key(&request.to_connection)
                {
                    return Err(HandoffError::Busy);
                }
                None
            }
            Some(cid) => {
                let k = self
                    .consultations
                    .get(cid)
                    .ok_or(HandoffError::UnknownOriginal)?;
                match &k.phase {
                    ConsultPhase::Active { .. } => {}
                    // The executor answers the replay of this same handoff.
                    ConsultPhase::Committing { handoff } if handoff == &request.original => {}
                    _ => return Err(HandoffError::NotActive),
                }
                if request.from_connection != k.request.primary
                    || request.to_connection != k.request.candidate
                {
                    return Err(HandoffError::InvalidRequest);
                }
                if request.from != k.participants[1] || request.to != k.participants[2] {
                    return Err(HandoffError::WrongParticipant);
                }
                // The epochs the audience sets were resolved under: every
                // connection a mapped route can touch.
                let grants = Grants::resolve(
                    s,
                    k.held
                        .iter()
                        .flat_map(|e| [&e.source, &e.receiver])
                        .chain([&k.request.primary, &k.request.candidate]),
                );
                Some(Link {
                    grants,
                    consultation: cid.clone(),
                    disposition: request.disposition,
                    successor_may_receive: request.successor_may_receive.clone(),
                    successor_audience: request.successor_audience.clone(),
                    observer_may_receive: request.observer_may_receive.clone(),
                })
            }
        };
        let original = request.original.clone();
        let linked = request.consultation.clone();
        let admitted = s
            .admit_move(
                MoveRequest {
                    expected_revision: request.expected_revision,
                    original: original.clone(),
                    digest: request.digest,
                    variant: MoveVariant::TransferResponsibility {
                        from: request.from,
                        from_connection: request.from_connection,
                        to: request.to,
                        to_connection: request.to_connection,
                        disposition: request.disposition,
                        scope: request.scope,
                    },
                    required: request.required,
                    deadline: request.deadline,
                    drain: None,
                    durable: request.durable,
                    successor_may_receive: request.successor_may_receive,
                },
                linked.as_ref(),
            )
            .map_err(HandoffError::Move)?;
        let effects = match admitted {
            AdmitOutcome::Replay(receipt) => return Ok(Admitted::Replay(receipt)),
            AdmitOutcome::Accepted(effects) => effects,
        };
        if let Some(link) = link {
            let k = self
                .consultations
                .get_mut(&link.consultation)
                .expect("checked above");
            k.phase = ConsultPhase::Committing {
                handoff: original.clone(),
            };
            self.links.insert(original, link);
        }
        let effects = effects
            .into_iter()
            .map(|e| match e {
                Effect::RecordIntent { original, digest } => HandoffEffect::RecordIntent {
                    original,
                    digest,
                    verb: Verb::Handoff,
                    linked: linked.clone(),
                },
                other => HandoffEffect::Session(other),
            })
            .collect();
        Ok(Admitted::Accepted(effects))
    }

    /// Feed the adapter's publication result for any move in this Session.
    /// A consultation-linked handoff that published restores its held
    /// programme in this turn; programme changes a finished cut was blocking
    /// are retried here.
    pub fn cut_completed(
        &mut self,
        s: &mut Session,
        attempt: &CutAttempt,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<HandoffEffect>, MoveError> {
        let original = &attempt.original;
        let mut effects: Vec<HandoffEffect> =
            session(s.complete_cut(attempt, outcome, now)?).collect();
        // A linked handoff whose successor was revoked while its cut was in
        // flight settles as revoked, not as a success, with the generation
        // the cut published.
        let revoked_successor = self.links.get(original).is_some_and(|l| {
            self.consultations
                .get(&l.consultation)
                .is_some_and(|k| k.ending.as_ref() == Some(&k.request.candidate))
        });
        if revoked_successor {
            let published = s.phase(original).and_then(|p| match p {
                MovePhase::Draining {
                    route_generation, ..
                }
                | MovePhase::Alone {
                    route_generation, ..
                } => Some(*route_generation),
                _ => None,
            });
            if let Some(route_generation) = published {
                let digest = s
                    .receipt(original)
                    .map(|r| r.digest.clone())
                    .unwrap_or_default();
                effects.retain(|e| {
                    !matches!(e, HandoffEffect::Session(Effect::Settle { original: o, .. }) if o == original)
                });
                let outcome = Outcome::RevokedAtCut { route_generation };
                let admitted = self.receipts.accept(original, &digest);
                debug_assert!(
                    matches!(admitted, Admission::New),
                    "a held original reached accept"
                );
                let changed = self.receipts.set(original, outcome.receipt());
                debug_assert!(changed, "a new receipt moves on");
                effects.push(HandoffEffect::Settle {
                    original: original.clone(),
                    outcome,
                });
                let k = &self.consultations[&self.links[original].consultation];
                if live(s, &k.request.remote) {
                    effects.push(HandoffEffect::RemoteAlone {
                        original: original.clone(),
                        remote: k.request.remote.clone(),
                    });
                }
            }
        }
        effects.extend(self.observe_move(s, original));
        effects.extend(self.retry_pending(s, now));
        Ok(effects)
    }

    /// Learn the current phase of a handoff move after any executor call that
    /// can end it (`cancel`, `expire`, `withdraw`, `detach`, `end`). A move
    /// that ended without publishing gives the consultation back to `Active`.
    pub fn observe_move(&mut self, s: &mut Session, original: &OriginalId) -> Vec<HandoffEffect> {
        let Some(link) = self.links.get(original) else {
            return Vec::new();
        };
        let cid = link.consultation.clone();
        match s.phase(original) {
            Some(p) if p.published() => {
                if let Some(k) = self.consultations.get_mut(&cid) {
                    if k.phase
                        == (ConsultPhase::Committing {
                            handoff: original.clone(),
                        })
                    {
                        k.phase = ConsultPhase::Restoring {
                            handoff: original.clone(),
                        };
                        return self.restore_after_handoff(s, &cid);
                    }
                }
                Vec::new()
            }
            Some(p) if p.is_terminal() => {
                self.links.remove(original);
                let Some(k) = self.consultations.get_mut(&cid) else {
                    return Vec::new();
                };
                if let Some(revoked) = k.ending.clone() {
                    return self.end_context(s, &cid, revoked);
                }
                k.phase = ConsultPhase::Active {
                    route_generation: k.applied_generation,
                };
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Map the held programme through the transfer: routes from the primary
    /// now come from the successor, routes into the primary now reach the
    /// successor, and an observing primary keeps its authorized receive
    /// routes. Each mapped route needs the policy owner's permission.
    fn restore_after_handoff(&mut self, s: &mut Session, cid: &OriginalId) -> Vec<HandoffEffect> {
        let k = &self.consultations[cid];
        let ConsultPhase::Restoring { handoff } = &k.phase else {
            return Vec::new();
        };
        let handoff = handoff.clone();
        let link = &self.links[&handoff];
        let (primary, successor) = (&k.request.primary, &k.request.candidate);
        // The successor's connection may have ended while the cut was in
        // flight: then nothing is mapped onto it.
        let successor_live = live(s, successor);
        // Each mapped route needs its source still allowed to send and its
        // receiver still allowed to receive, as resolved at admission: a
        // withdrawal before, during or after the cut drops only the routes
        // in the withdrawn direction.
        let ok = |from: &ConnectionId, to: &ConnectionId| link.grants.route(s, from, to);
        let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
        let mut add =
            |s: &Session, receiver: &ConnectionId, source: &ConnectionId, track: &TrackId| {
                changes
                    .entry(receiver.clone())
                    .or_insert_with(|| programme(s, receiver))
                    .insert((source.clone(), track.clone()));
            };
        for edge in &k.held {
            if &edge.source == primary {
                let y = &edge.receiver;
                if successor_live
                    && y != successor
                    && ok(successor, y)
                    && link.successor_audience.contains(y)
                {
                    add(s, y, successor, &edge.track);
                }
            } else {
                // Held routes never touch the candidate (it had none when the
                // audience applied), and `ok` refuses a source that has ended.
                let x = &edge.source;
                if successor_live && ok(x, successor) && link.successor_may_receive.contains(x) {
                    add(s, successor, x, &edge.track);
                }
                if link.disposition == Disposition::Observe
                    && ok(x, primary)
                    && link.observer_may_receive.contains(x)
                {
                    add(s, primary, x, &edge.track);
                }
            }
        }
        let restored = match set_programmes(s, changes) {
            Ok(effects) => effects,
            Err(MoveError::Busy) => {
                self.pending.insert(cid.clone());
                return Vec::new();
            }
            // Liveness is checked above, so only a cut in flight can refuse.
            // Never panic inside an owner turn: restore nothing instead.
            Err(other) => {
                debug_assert!(false, "restoration refused: {other:?}");
                Vec::new()
            }
        };
        self.links.remove(&handoff);
        let k = self.forget(cid).expect("present");
        let mut effects: Vec<HandoffEffect> = session(restored).collect();
        if live(s, &k.request.remote) {
            effects.push(HandoffEffect::StopHold {
                original: handoff,
                remote: k.request.remote,
            });
        }
        effects
    }

    // ---- return: session.consult.return ---------------------------------

    /// Admit a return and restore the held programme in this turn when no cut
    /// in flight blocks it.
    pub fn return_to_retained(
        &mut self,
        s: &mut Session,
        request: ReturnRequest,
    ) -> Result<Admitted, HandoffError> {
        if let Some(answer) = self.replay(&request.original, &request.digest) {
            return answer;
        }
        if s.receipt(&request.original).is_some() || self.links.contains_key(&request.original) {
            return Err(HandoffError::Conflict);
        }
        if request.digest.is_empty() {
            return Err(HandoffError::InvalidRequest);
        }
        let k = self
            .consultations
            .get_mut(&request.consultation)
            .ok_or(HandoffError::UnknownOriginal)?;
        if !matches!(k.phase, ConsultPhase::Active { .. }) {
            return Err(HandoffError::NotActive);
        }
        if request.retained != k.request.remote {
            return Err(HandoffError::InvalidRequest);
        }
        let original = request.original.clone();
        k.phase = ConsultPhase::Returning {
            ret: original.clone(),
        };
        let admitted = self.receipts.accept(&original, &request.digest);
        debug_assert!(
            matches!(admitted, Admission::New),
            "a held original reached accept"
        );
        let changed = self.receipts.set(&original, ReceiptState::Publishing);
        debug_assert!(changed, "a new receipt moves on");
        let mut effects = vec![HandoffEffect::RecordIntent {
            original: original.clone(),
            digest: request.digest.clone(),
            verb: Verb::Return,
            linked: Some(request.consultation.clone()),
        }];
        let grants = Grants::resolve(s, k.held.iter().flat_map(|e| [&e.source, &e.receiver]));
        self.returns.insert(
            original.clone(),
            Return {
                request,
                phase: ReturnPhase::Restoring,
                grants,
            },
        );
        effects.extend(self.restore_for_return(s, &original));
        Ok(Admitted::Accepted(effects))
    }

    fn restore_for_return(&mut self, s: &mut Session, ret: &OriginalId) -> Vec<HandoffEffect> {
        let r = &self.returns[ret];
        if r.phase != ReturnPhase::Restoring {
            return Vec::new();
        }
        let cid = r.request.consultation.clone();
        let k = &self.consultations[&cid];
        let (candidate, remote) = (&k.request.candidate, &k.request.remote);
        // The candidate's routes are removed by its detach below, in this
        // same turn, so the primary's programme only gains held routes.
        let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
        for edge in &k.held {
            if r.grants.route(s, &edge.source, &edge.receiver)
                && r.request
                    .authorized
                    .contains(&(edge.source.clone(), edge.receiver.clone()))
            {
                changes
                    .entry(edge.receiver.clone())
                    .or_insert_with(|| programme(s, &edge.receiver))
                    .insert((edge.source.clone(), edge.track.clone()));
            }
        }
        let restored = match set_programmes(s, changes) {
            Ok(effects) => effects,
            Err(MoveError::Busy) => {
                self.pending.insert(ret.clone());
                return Vec::new();
            }
            Err(other) => {
                debug_assert!(false, "return restoration refused: {other:?}");
                Vec::new()
            }
        };
        let candidate = candidate.clone();
        let remote = remote.clone();
        let candidate_live = live(s, &candidate);
        // The candidate stays private for life: detach fences its sending and
        // removes its routes in this same turn.
        let detached = s.detach(&candidate);
        let remote_continuing = live(s, &remote);
        let route_generation = s.route_generation();
        self.forget(&cid);
        self.pending.remove(ret);
        let mut effects: Vec<HandoffEffect> = session(restored).chain(session(detached)).collect();
        if remote_continuing {
            effects.push(HandoffEffect::StopHold {
                original: ret.clone(),
                remote,
            });
        }
        self.returns.get_mut(ret).expect("present").phase = ReturnPhase::AwaitingRetirement {
            route_generation,
            remote_continuing,
        };
        if candidate_live {
            effects.push(HandoffEffect::CloseCandidate {
                original: ret.clone(),
                candidate,
            });
        } else {
            // Its retirement was already observed when it departed.
            effects.extend(self.candidate_retired(ret));
        }
        effects
    }

    /// The candidate's native lifetime is observed retired. The return
    /// completes.
    pub fn candidate_retired(&mut self, ret: &OriginalId) -> Vec<HandoffEffect> {
        let Some(Return {
            phase:
                ReturnPhase::AwaitingRetirement {
                    route_generation,
                    remote_continuing,
                },
            ..
        }) = self.returns.get(ret).cloned()
        else {
            return Vec::new();
        };
        self.returns.remove(ret);
        let outcome = Outcome::Returned {
            route_generation,
            remote_continuing,
        };
        self.receipts.set(ret, outcome.receipt());
        vec![HandoffEffect::Settle {
            original: ret.clone(),
            outcome,
        }]
    }

    // ---- events ---------------------------------------------------------

    /// Retry programme changes that a cut in flight was blocking. Called by
    /// [`Handoffs::cut_completed`]; call it after any other executor step
    /// that ends a cut in flight.
    pub fn retry_pending(&mut self, s: &mut Session, now: u64) -> Vec<HandoffEffect> {
        let mut effects = Vec::new();
        for original in std::mem::take(&mut self.pending) {
            if self.returns.contains_key(&original) {
                effects.extend(self.restore_for_return(s, &original));
                continue;
            }
            let Some(k) = self.consultations.get(&original) else {
                continue;
            };
            match k.phase {
                ConsultPhase::Restoring { .. } => {
                    effects.extend(self.restore_after_handoff(s, &original))
                }
                ConsultPhase::Ending { ref revoked } => {
                    let revoked = revoked.clone();
                    effects.extend(self.end_context(s, &original, revoked))
                }
                ConsultPhase::Preparing => {
                    // Busy re-queues itself; any other refusal waits for its
                    // deadline, cancellation or revocation.
                    if let Ok(applied) = self.apply(s, &original, now) {
                        effects.extend(applied);
                    }
                }
                _ => {}
            }
        }
        effects
    }

    /// The connection ended (call after [`Session::detach`]). A consultation
    /// that has not applied is revoked. After it applied, the private floor
    /// stays until an authorized return or handoff ends it.
    pub fn connection_ended(&mut self, connection: &ConnectionId) -> Vec<HandoffEffect> {
        let Some(cid) = self.by_connection.get(connection).cloned() else {
            return Vec::new();
        };
        if self.consultations[&cid].phase.private_floor() {
            return Vec::new();
        }
        self.abandon(&cid, Outcome::Revoked)
    }

    /// Seam for the shared `binding` module: a `Fence` whose holder is a
    /// consultation party's entry (credential revoked or source lease ended)
    /// lands here with the fenced connection.
    ///
    /// - Before the audience applies, the consultation is revoked.
    /// - After it applied, the connection's routes and sending are fenced in
    ///   this turn ([`Session::detach`]). If it was the agent (primary) or the
    ///   consultant (candidate), the private context ends: at once when it is
    ///   `Active`; after the outcome of a linked handoff cut in flight; and a
    ///   handoff that has not cut is revoked with it. A handoff or return
    ///   already restoring finishes without the fenced connection. If it was
    ///   the remote, the floor stays, as for a departure.
    ///
    /// Ending the context closes the candidate (private for life) and stops
    /// the hold. If the consultant was revoked it works like an automatic
    /// return: the agent's held routes come back where they still pass the
    /// current direction-aware checks. If the agent was revoked the remote
    /// is left alone and [`HandoffEffect::RemoteAlone`] tells the
    /// application. A linked handoff whose successor was revoked while its
    /// cut was in flight settles as [`Outcome::RevokedAtCut`] when the cut
    /// publishes; read its status from [`Handoffs::receipt`], which then
    /// holds the revoked answer while the executor's receipt still says
    /// published.
    pub fn binding_lost(
        &mut self,
        s: &mut Session,
        consultation: &OriginalId,
        connection: &ConnectionId,
    ) -> Vec<HandoffEffect> {
        let Some(k) = self.consultations.get_mut(consultation) else {
            return Vec::new();
        };
        let private = connection == &k.request.primary || connection == &k.request.candidate;
        if !private && connection != &k.request.remote {
            return Vec::new();
        }
        if !k.phase.private_floor() {
            return self.abandon(consultation, Outcome::Revoked);
        }
        let phase = k.phase.clone();
        if private {
            k.ending = Some(connection.clone());
        }
        let mut effects: Vec<HandoffEffect> = session(s.detach(connection)).collect();
        if !private {
            return effects;
        }
        match phase {
            ConsultPhase::Active { .. } => {
                effects.extend(self.end_context(s, consultation, connection.clone()))
            }
            // The detach revoked a move that had not cut; one in flight ends
            // the context when its outcome is known.
            ConsultPhase::Committing { handoff } => effects.extend(self.observe_move(s, &handoff)),
            // Restoration skips connections that are no longer live and ends
            // the context when it completes.
            _ => {}
        }
        effects
    }

    /// End an applied context after a private party's credential was revoked.
    fn end_context(
        &mut self,
        s: &mut Session,
        cid: &OriginalId,
        revoked: ConnectionId,
    ) -> Vec<HandoffEffect> {
        let Some(k) = self.consultations.get(cid) else {
            return Vec::new();
        };
        let (primary, candidate, remote) = (
            k.request.primary.clone(),
            k.request.candidate.clone(),
            k.request.remote.clone(),
        );
        // The consultant was revoked: end like an automatic return. The
        // agent's held routes come back where they still pass the current
        // direction-aware checks; none is restored on the old grant alone.
        let mut restored = Vec::new();
        // A revoked agent was detached before this point, so `live` covers
        // it; the candidate's routes go with its detach below.
        if live(s, &primary) {
            let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
            for edge in &k.held {
                if k.grants.route(s, &edge.source, &edge.receiver) {
                    changes
                        .entry(edge.receiver.clone())
                        .or_insert_with(|| programme(s, &edge.receiver))
                        .insert((edge.source.clone(), edge.track.clone()));
                }
            }
            match set_programmes(s, changes) {
                Ok(effects) => restored = effects,
                Err(MoveError::Busy) => {
                    if let Some(k) = self.consultations.get_mut(cid) {
                        k.phase = ConsultPhase::Ending { revoked };
                    }
                    self.pending.insert(cid.clone());
                    return Vec::new();
                }
                Err(other) => debug_assert!(false, "end restoration refused: {other:?}"),
            }
        }
        self.forget(cid);
        let candidate_live = live(s, &candidate);
        let mut effects: Vec<HandoffEffect> = session(restored)
            .chain(session(s.detach(&candidate)))
            .collect();
        if candidate_live {
            effects.push(HandoffEffect::CloseCandidate {
                original: cid.clone(),
                candidate,
            });
        }
        if live(s, &remote) {
            effects.push(HandoffEffect::StopHold {
                original: cid.clone(),
                remote: remote.clone(),
            });
            // Nobody is left for the remote: the agent was revoked, or it had
            // already departed when the consultant was revoked.
            if !live(s, &primary) {
                effects.push(HandoffEffect::RemoteAlone {
                    original: cid.clone(),
                    remote,
                });
            }
        }
        effects.push(HandoffEffect::ContextEnded {
            consultation: cid.clone(),
            revoked,
        });
        effects
    }

    /// A policy owner published a new epoch for `participant` (call after
    /// [`Session::withdraw`]). A consultation that has not applied and
    /// involves the participant is revoked; the executor already withdrew
    /// exactly the affected routes of an applied one.
    /// The direction is recorded for the routes linked handoffs and returns
    /// install later, so only routes in the withdrawn direction are dropped.
    pub fn withdrawn(
        &mut self,
        s: &Session,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
    ) -> Vec<HandoffEffect> {
        let epoch = s.epoch(participant);
        for link in self.links.values_mut() {
            link.grants.record(participant, withdrawal, epoch);
        }
        for r in self.returns.values_mut() {
            r.grants.record(participant, withdrawal, epoch);
        }
        for k in self.consultations.values_mut() {
            k.grants.record(participant, withdrawal, epoch);
        }
        let revoked: Vec<OriginalId> = self
            .consultations
            .iter()
            .filter(|(_, k)| !k.phase.private_floor())
            .filter(|(_, k)| {
                k.epochs
                    .iter()
                    .any(|(p, e)| p == participant && s.epoch(p) != *e)
            })
            .map(|(o, _)| o.clone())
            .collect();
        let mut effects = Vec::new();
        for o in &revoked {
            effects.extend(self.abandon(o, Outcome::Revoked));
        }
        effects
    }

    // ---- guards and reads ----------------------------------------------

    /// Whether a new subscription may be installed. Until the Session's
    /// permitted-set gate carries this private floor (see the report), every
    /// path that calls [`Session::subscribe`] or [`Session::set_programme`]
    /// outside this module must ask first: a candidate stays muted until its audience
    /// applies, and under the private floor a route touching the primary or
    /// the candidate stays inside the private set.
    pub fn admits(&self, edge: &Edge) -> bool {
        for end in [&edge.source, &edge.receiver] {
            let Some(cid) = self.by_connection.get(end) else {
                continue;
            };
            let k = &self.consultations[cid];
            let private = [&k.request.primary, &k.request.candidate];
            let touches = |c: &ConnectionId| private.contains(&c);
            if !k.phase.private_floor() {
                if edge.source == k.request.candidate || edge.receiver == k.request.candidate {
                    return false;
                }
            } else if (touches(&edge.source) || touches(&edge.receiver))
                && !(touches(&edge.source) && touches(&edge.receiver))
            {
                return false;
            }
        }
        true
    }

    /// The live consultation that holds this connection, if any. A move
    /// admission on such a connection (for example `connection.replace`) must
    /// be refused while it is live, except this module's own handoff.
    pub fn consultation_of(&self, connection: &ConnectionId) -> Option<&OriginalId> {
        self.by_connection.get(connection)
    }

    pub fn phase(&self, consultation: &OriginalId) -> Option<&ConsultPhase> {
        self.consultations.get(consultation).map(|k| &k.phase)
    }

    pub fn return_phase(&self, ret: &OriginalId) -> Option<&ReturnPhase> {
        self.returns.get(ret).map(|r| &r.phase)
    }

    /// Ordinary status of a consultation or return: one lookup.
    pub fn receipt(&self, original: &OriginalId) -> Option<&Receipt> {
        self.receipts.get(original)
    }

    /// Live records held in memory (consultations, linked handoffs, returns).
    pub fn live_records(&self) -> usize {
        self.consultations.len() + self.links.len() + self.returns.len()
    }

    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }
}

#[cfg(test)]
mod tests;
