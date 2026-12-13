//! E-d: a telephone replace (C4) over the SIP stack, driven by the owner.
//!
//! connect-media's [`telephone`](connect_media::replace::telephone) decides
//! every step from the owner's [`ReplaceLive`] snapshot; this adapter keeps
//! one [`Leg`] per replace in owner memory and asks the SIP stack, through
//! [`SipLegs`], for the work each decision allows. Outcomes come back from
//! rvoip callbacks as the completion methods below or as [`OwnerEvent`]s;
//! nothing here polls, sleeps or reads the Store.
//!
//! Durable rule (DialBegun ruling): the dial's begin, carrying the SIP
//! Call-ID, is a durable [`MediaEffect::DialBegun`] that the carriers write
//! on their durable lane (effect row, Committing mark and Call-ID in one
//! commit). The INVITE is sent only when that write reports
//! [`OwnerEvent::BeginRecorded`] with `recorded`; a failed write sends no
//! INVITE and the replace finishes failed. The cut is sent only after its
//! [`MediaEffect::CutBegun`] is recorded the same way. Finishes are C4's
//! [`Durable::Finish`], written through G5's typed mapping
//! (`replace_finish`) only. A deadline after the dial finishes expired only
//! once C4 proved the call gone; otherwise it is Unknown.
//!
//! The owner's cancel, deadline and the route credential's revocation reach
//! the leg as [`ReplaceMedia::settle`](connect_media::replace::ReplaceMedia::settle)
//! and [`OwnerEvent::Deadline`] / [`OwnerEvent::RouteRevoked`]: a dialed call
//! is torn down by its Call-ID (CANCEL while ringing, BYE once established)
//! before the replace finishes. After a restart, [`TelephoneLegs::recovered`]
//! tears down every begun dial by its recorded Call-ID and never redials.
use super::replace_recovery::Teardown;
use connect_media::replace::effect::Begun;
use connect_media::replace::live::LiveRoute;
use connect_media::replace::telephone::{
    self as c4, Acceptance, CutObservation, Durable, ExternalReference, Gate, Leg, Member,
    Progress, Refusal, ResourcesObservation, Stage, Step,
};
use connect_media::replace::{
    FinishOutcome, FinishProblem, Lease, LeaseKind, MediaEffect, OwnerEvent, ReplaceLive,
};
use connect_protocol::provisioning::EndpointTransport;
use connect_session_runtime::{CutOutcome, ReceiptState, SlotRef};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// The SIP work a telephone replace asks for. Calls return at once; the
/// outcome of `invite`, `teardown`, `resources`, `phase` and `cut` comes back
/// through the matching [`TelephoneLegs`] completion from an rvoip callback.
pub(crate) trait SipLegs: Send + Sync + 'static {
    /// Allocate the dormant SIP resource for `target`. The stack pre-records
    /// its SIP Call-ID and returns it; nothing is sent.
    fn allocate(&self, original: &str, target: &c4::Target) -> Option<ExternalReference>;
    /// Drop a dormant allocation whose INVITE was never sent.
    fn release(&self, original: &str);
    /// Send the INVITE of the allocated call. Called only after its
    /// DialBegun record committed.
    fn invite(&self, original: &str, call_id: &str);
    /// End the call by its SIP Call-ID: CANCEL while ringing, BYE once
    /// established. `original` is empty for a call a restart found.
    fn teardown(&self, original: &str, call_id: &str);
    /// Prepare the negotiated audio (configure, then mute).
    fn resources(&self, original: &str);
    /// Run one private phase.
    fn phase(&self, original: &str, step: Step);
    /// Stage the final programme and commit the cut. Called only after its
    /// CutBegun record committed.
    fn cut(&self, original: &str);
}

/// Where a completion takes the owner's current snapshot and hands its
/// effects (the replace carriers).
pub(crate) trait LegHost: Send + Sync + 'static {
    fn live(&self, original: &str) -> Option<(SlotRef, ReplaceLive)>;
    fn report(&self, slot: SlotRef, effects: Vec<MediaEffect>);
}

/// D2: the route as the owner fills [`ReplaceLive::route`], from the
/// configured route and its credential (subject, recipients, expiry) and the
/// route policy's SIP authority. `target_secret_ref` is the target's secret
/// reference from the replace context. The credential's own identity is
/// always a permitted recipient (as `Actor::permits_recipient`).
pub(crate) fn live_route(
    route_ref: &str,
    sip_authority: &str,
    actor: &connect_store::Actor,
    target_secret_ref: Option<String>,
) -> LiveRoute {
    let mut recipients: BTreeSet<String> = actor.scope.recipients.iter().cloned().collect();
    recipients.insert(actor.identity_id.clone());
    // A wildcard scope grants sip_dial as `Actor::permits` does.
    let mut credential_scopes = actor.scope.operations.clone();
    if actor.permits("sip_dial") && !credential_scopes.iter().any(|s| s == "sip_dial") {
        credential_scopes.push("sip_dial".into());
    }
    LiveRoute {
        route_ref: route_ref.to_owned(),
        credential_scopes,
        target_secret_ref,
        credential_id: actor.credential_id.clone(),
        identity_id: actor.identity_id.clone(),
        recipients,
        expires_at: actor.expires_at,
        sip_authority: sip_authority.to_owned(),
    }
}

/// Where the dial's INVITE stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dial {
    /// The DialBegun record is being written; nothing is sent.
    Recording,
    /// The record committed and the INVITE was handed to the stack.
    Sent,
    /// Nothing was or will be sent (the record failed, or the replace ended
    /// before it committed).
    Unsent,
}

struct Entry {
    leg: Leg,
    /// The lease every step runs under; the owner revokes it.
    lease: Lease,
    route_ref: String,
    route_credential: String,
    dial: Option<Dial>,
}

/// SIP work decided under the lock and done after it is released, so a
/// synchronous callback never re-enters a held lock.
enum Act {
    Invite(String),
    Teardown(String),
    Release,
    Resources,
    Phase(Step),
    Cut,
}

pub(crate) struct TelephoneLegs<P: SipLegs> {
    sip: Arc<P>,
    legs: Mutex<HashMap<String, Entry>>,
    host: OnceLock<Weak<dyn LegHost>>,
    now: fn() -> i64,
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// The lease of `kind` the snapshot holds now.
fn lease_of(live: &ReplaceLive, kind: LeaseKind) -> Option<Lease> {
    live.leases
        .get(&(kind, live.original.clone()))
        .map(|generation| Lease {
            kind,
            original: live.original.clone(),
            generation: *generation,
        })
}

fn gate(entry: &Entry, live: &ReplaceLive) -> Gate {
    // The snapshot handed in is the owner's current one; staleness across
    // calls is the lease, which the owner revokes.
    Gate {
        lease: entry.lease.clone(),
        expected_revision: live.revision,
        busy: false,
    }
}

impl<P: SipLegs> TelephoneLegs<P> {
    pub(crate) fn new(sip: Arc<P>) -> Arc<Self> {
        Self::with_clock(sip, unix_now)
    }

    pub(crate) fn with_clock(sip: Arc<P>, now: fn() -> i64) -> Arc<Self> {
        Arc::new(Self {
            sip,
            legs: Mutex::new(HashMap::new()),
            host: OnceLock::new(),
            now,
        })
    }

    pub(crate) fn set_host(&self, host: Weak<dyn LegHost>) {
        let _ = self.host.set(host);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Entry>> {
        self.legs.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether this snapshot is a telephone replace (its target transport).
    pub(crate) fn claims(&self, live: &ReplaceLive) -> bool {
        live.context
            .as_ref()
            .is_some_and(|c| c.target_transport == EndpointTransport::Telephone)
            || self.lock().contains_key(&live.original)
    }

    /// Whether a leg exists for `original`.
    pub(crate) fn holds(&self, original: &str) -> bool {
        self.lock().contains_key(original)
    }

    fn run(&self, original: &str, acts: Vec<Act>) {
        for act in acts {
            match act {
                Act::Invite(call_id) => self.sip.invite(original, &call_id),
                Act::Teardown(call_id) => self.sip.teardown(original, &call_id),
                Act::Release => self.sip.release(original),
                Act::Resources => self.sip.resources(original),
                Act::Phase(step) => self.sip.phase(original, step),
                Act::Cut => self.sip.cut(original),
            }
        }
    }

    /// The owner-memory effects of `progress`, then the durable records the
    /// leg decided, in order.
    fn effects(entry: &mut Entry, original: &str, progress: &[Progress]) -> Vec<MediaEffect> {
        let mut effects: Vec<MediaEffect> = progress
            .iter()
            .flat_map(|p| p.effects(original, &entry.route_ref))
            .collect();
        effects.extend(
            entry
                .leg
                .take_durable()
                .iter()
                .map(|d: &Durable| d.effect(original)),
        );
        effects
    }

    /// A refusal before anything began: the replace finishes failed at
    /// allocation, as one durable finish.
    fn refused(original: &str, problem: FinishProblem) -> Vec<MediaEffect> {
        vec![MediaEffect::Finished {
            original: original.to_owned(),
            outcome: FinishOutcome::Failed {
                stage: "allocation".into(),
                problem,
            },
        }]
    }

    /// The owner prepares the target: allocate the dormant SIP resource and
    /// begin the dial (DialBegun with its Call-ID). The INVITE waits for the
    /// record. Once per replace.
    pub(crate) fn prepare(&self, live: &ReplaceLive) -> Vec<MediaEffect> {
        let original = live.original.clone();
        if self.holds(&original) {
            return Vec::new();
        }
        let resolved = (|| -> Result<(c4::Target, Lease, Lease, LiveRoute), Refusal> {
            let context = ReplaceLive::need(&live.context, "context")?;
            let route = ReplaceLive::need(&live.route, "route")?;
            // The moving member is the owner's, never the request's.
            let current = live.current_member(&context.participant_id, context.membership_epoch)?;
            let member = Member {
                identity_id: context.identity_id.clone(),
                participant_id: current.participant_id.clone(),
                epoch: current.membership_epoch,
            };
            let preparation =
                lease_of(live, LeaseKind::Preparation).ok_or(Refusal::Missing("preparation"))?;
            let scene =
                lease_of(live, LeaseKind::SceneSnapshot).ok_or(Refusal::Missing("scene lease"))?;
            let destination = route.destination(&context.target_address);
            // D3: sip_dial and the target's secret naming this route.
            let target = c4::target(live, &preparation, &member, &destination, (self.now)())?;
            Ok((target, preparation, scene, route.clone()))
        })();
        let (target, _preparation, scene, route) = match resolved {
            Ok(resolved) => resolved,
            Err(Refusal::Missing(_)) => return Vec::new(),
            Err(_) => return Self::refused(&original, FinishProblem::Forbidden),
        };
        let mut entry = Entry {
            leg: Leg::default(),
            lease: scene,
            route_ref: route.route_ref.clone(),
            route_credential: route.credential_id.clone(),
            dial: None,
        };
        let begun = match entry
            .leg
            .begin(live, &gate(&entry, live), Stage::Allocation)
        {
            Ok(begun) => begun,
            Err(_) => return Self::refused(&original, FinishProblem::Forbidden),
        };
        // Allocation is synchronous in Core and sends nothing.
        let reference = self.sip.allocate(&original, &target);
        let mut progress = vec![begun];
        let mut acts = Vec::new();
        match entry.leg.allocated(reference.is_some(), reference.as_ref()) {
            Ok(allocated) => {
                progress.push(allocated);
                match entry
                    .leg
                    .begin(live, &gate(&entry, live), Stage::Submission)
                {
                    Ok(dial) => {
                        progress.push(dial);
                        entry.dial = Some(Dial::Recording);
                    }
                    Err(_) => acts.push(Act::Release),
                }
            }
            // Unproven allocation: the leg finished failed (uncertain).
            Err(_) => acts.push(Act::Release),
        }
        let effects = Self::effects(&mut entry, &original, &progress);
        self.lock().insert(original.clone(), entry);
        self.run(&original, acts);
        effects
    }

    /// Follow a progress that may ask for a teardown. A dialed call is torn
    /// down by its Call-ID; a call never sent is proven gone at once; a dial
    /// whose record is still being written waits for it.
    fn ending(entry: &mut Entry, progress: &Progress, acts: &mut Vec<Act>) -> Vec<Progress> {
        let Progress::TelephoneAbandoned { call_id } = progress else {
            return Vec::new();
        };
        match entry.dial {
            Some(Dial::Sent) => acts.push(Act::Teardown(call_id.clone())),
            Some(Dial::Recording) => {}
            Some(Dial::Unsent) | None => {
                acts.push(Act::Release);
                let _ = entry.leg.torn_down(true);
            }
        }
        Vec::new()
    }

    /// An owner event: the begin records, the deadline, the route's
    /// revocation, the cut result and target loss.
    pub(crate) fn event(&self, live: &ReplaceLive, event: &OwnerEvent) -> Vec<MediaEffect> {
        let original = live.original.clone();
        let mut acts = Vec::new();
        let effects = {
            let mut legs = self.lock();
            let Some(entry) = legs.get_mut(&original) else {
                return Vec::new();
            };
            let mut progress = Vec::new();
            match event {
                OwnerEvent::BeginRecorded {
                    begun: Begun::Dial { call_id, .. },
                    recorded,
                    ..
                } if entry.dial == Some(Dial::Recording) => {
                    if *recorded && !entry.leg.abandoned() && !entry.leg.finished() {
                        entry.dial = Some(Dial::Sent);
                        acts.push(Act::Invite(call_id.clone()));
                    } else {
                        // No record, no INVITE. Nothing was sent, so the
                        // call is proven gone.
                        entry.dial = Some(Dial::Unsent);
                        acts.push(Act::Release);
                        if !entry.leg.abandoned() {
                            if let Ok(p) = entry.leg.uncertain(Stage::Submission) {
                                progress.push(p);
                            }
                            if let Ok(p) = entry.leg.abandon() {
                                progress.push(p);
                            }
                        }
                        let _ = entry.leg.torn_down(true);
                    }
                }
                OwnerEvent::BeginRecorded {
                    begun: Begun::Cut { .. },
                    recorded,
                    ..
                } => {
                    if *recorded {
                        acts.push(Act::Cut);
                    } else {
                        // The cut was never sent: it did not publish, and the
                        // dialed call is torn down before the failed finish.
                        let unpublished = OwnerEvent::CutResult {
                            original: original.clone(),
                            route_generation: 0,
                            outcome: CutOutcome::Unpublished,
                        };
                        if let Ok(Some(p)) = entry.leg.event(live, &unpublished) {
                            progress.push(p);
                        }
                        if let Ok(p) = entry.leg.abandon() {
                            Self::ending(entry, &p, &mut acts);
                            progress.push(p);
                        }
                    }
                }
                OwnerEvent::BeginRecorded { .. } => {}
                other => {
                    if let Ok(Some(p)) = entry.leg.event(live, other) {
                        if matches!(p, Progress::CutUnpublished) {
                            progress.push(p);
                            if let Ok(abandoned) = entry.leg.abandon() {
                                Self::ending(entry, &abandoned, &mut acts);
                                progress.push(abandoned);
                            }
                        } else {
                            Self::ending(entry, &p, &mut acts);
                            progress.push(p);
                        }
                    }
                }
            }
            Self::effects(entry, &original, &progress)
        };
        self.run(&original, acts);
        effects
    }

    /// The owner cut: begin the commit (CutBegun). The cut is sent when the
    /// record committed ([`OwnerEvent::BeginRecorded`]).
    pub(crate) fn cut(&self, live: &ReplaceLive) -> Vec<MediaEffect> {
        let original = live.original.clone();
        let mut legs = self.lock();
        let Some(entry) = legs.get_mut(&original) else {
            return Vec::new();
        };
        let progress: Vec<Progress> = entry
            .leg
            .begin(live, &gate(entry, live), Stage::Commit)
            .into_iter()
            .collect();
        Self::effects(entry, &original, &progress)
    }

    /// The owner settled the replace. A leg that exists writes its own
    /// finish: cancel (D1) and the deadline (D2) tear the dialed call down
    /// first; a revoked authority finishes `credential_revoked` the same
    /// way. `None` when this replace has no leg.
    pub(crate) fn settle(
        &self,
        live: &ReplaceLive,
        state: &ReceiptState,
    ) -> Option<Vec<MediaEffect>> {
        let original = live.original.clone();
        let credential = self.lock().get(&original)?.route_credential.clone();
        let event = match state {
            ReceiptState::Cancelled => {
                let mut acts = Vec::new();
                let effects = {
                    let mut legs = self.lock();
                    let entry = legs.get_mut(&original)?;
                    let progress: Vec<Progress> = match entry.leg.cancel() {
                        Ok(p) => {
                            Self::ending(entry, &p, &mut acts);
                            vec![p]
                        }
                        // The cut began (its result decides) or the leg is
                        // already ending or finished.
                        Err(_) => Vec::new(),
                    };
                    Self::effects(entry, &original, &progress)
                };
                self.run(&original, acts);
                return Some(effects);
            }
            ReceiptState::Expired => OwnerEvent::Deadline {
                original: original.clone(),
            },
            ReceiptState::Revoked => OwnerEvent::RouteRevoked {
                original: original.clone(),
                credential,
            },
            // Published, uncertain or refused: the leg's own cut result or
            // ending decides its finish; the owner's is not written.
            _ => return Some(Vec::new()),
        };
        Some(self.event(live, &event))
    }

    /// The route credential was revoked: every leg on it hears
    /// [`OwnerEvent::RouteRevoked`].
    pub(crate) fn route_revoked(&self, credential: &str) {
        let originals: Vec<String> = self
            .lock()
            .iter()
            .filter(|(_, e)| e.route_credential == credential && !e.leg.finished())
            .map(|(o, _)| o.clone())
            .collect();
        for original in originals {
            self.complete(&original, |legs, live| {
                legs.event(
                    live,
                    &OwnerEvent::RouteRevoked {
                        original: original.clone(),
                        credential: credential.to_owned(),
                    },
                )
            });
        }
    }

    /// Run a completion against the owner's current snapshot and hand its
    /// effects to the carriers.
    fn complete(&self, original: &str, body: impl FnOnce(&Self, &ReplaceLive) -> Vec<MediaEffect>) {
        let Some(host) = self.host.get().and_then(Weak::upgrade) else {
            return;
        };
        let Some((slot, live)) = host.live(original) else {
            return;
        };
        let effects = body(self, &live);
        if !effects.is_empty() {
            host.report(slot, effects);
        }
    }

    /// Apply one step result under the lock: the leg's decision, then the
    /// next step or, if it is uncertain, the teardown of the dialed call.
    fn step(
        &self,
        live: &ReplaceLive,
        decide: impl FnOnce(&mut Leg) -> Result<Progress, Refusal>,
        next: Option<(Stage, Act)>,
    ) -> Vec<MediaEffect> {
        let original = live.original.clone();
        let mut acts = Vec::new();
        let effects = {
            let mut legs = self.lock();
            let Some(entry) = legs.get_mut(&original) else {
                return Vec::new();
            };
            let mut progress = Vec::new();
            match decide(&mut entry.leg) {
                Ok(p) => {
                    progress.push(p);
                    match next {
                        Some((stage, act)) => {
                            if let Ok(p) = entry.leg.begin(live, &gate(entry, live), stage) {
                                progress.push(p);
                                acts.push(act);
                            }
                        }
                        None => {}
                    }
                }
                Err(Refusal::ReconciliationRequired) => {
                    if let Ok(p) = entry.leg.abandon() {
                        Self::ending(entry, &p, &mut acts);
                        progress.push(p);
                    }
                }
                Err(_) => {}
            }
            let mut effects = Self::effects(entry, &original, &progress);
            if entry.leg.status(Stage::Phase(Step::Readiness)) == Some(c4::Status::Applied)
                && progress
                    .iter()
                    .any(|p| matches!(p, Progress::TelephonePhase { ready: true, .. }))
            {
                effects.push(MediaEffect::Prepared {
                    original: original.clone(),
                });
            }
            effects
        };
        self.run(&original, acts);
        effects
    }

    /// The stack activated the call (the INVITE went out).
    pub(crate) fn submitted(&self, original: &str, references: Vec<ExternalReference>) {
        self.complete(original, |legs, live| {
            legs.step(
                live,
                |leg| leg.submitted(&references),
                Some((Stage::Resources, Act::Resources)),
            )
        });
    }

    /// The negotiated audio was prepared muted, or `None` if unproven.
    pub(crate) fn resources_done(
        &self,
        original: &str,
        acceptance: Acceptance,
        observed: Option<ResourcesObservation>,
    ) {
        self.complete(original, |legs, live| {
            legs.step(
                live,
                |leg| match &observed {
                    Some(observed) => leg.resources(&acceptance, observed),
                    None => leg
                        .uncertain(Stage::Resources)
                        .and(Err(Refusal::ReconciliationRequired)),
                },
                Some((Stage::Phase(Step::Attach), Act::Phase(Step::Attach))),
            )
        });
    }

    /// One private phase finished.
    pub(crate) fn phase_done(&self, original: &str, step: Step, applied: bool) {
        let next = match step {
            Step::Attach => Some((Stage::Phase(Step::Activate), Act::Phase(Step::Activate))),
            Step::Activate => Some((Stage::Phase(Step::Readiness), Act::Phase(Step::Readiness))),
            Step::Readiness => None,
        };
        self.complete(original, |legs, live| {
            legs.step(live, |leg| leg.phase(step, applied), next)
        });
    }

    /// The commit turn finished with this observation.
    pub(crate) fn cut_done(&self, original: &str, observed: CutObservation) {
        self.complete(original, |legs, live| {
            legs.step(
                live,
                |leg| {
                    leg.programme_staged()?;
                    leg.cut(observed)
                },
                None,
            )
        });
    }

    /// The teardown of the dialed call ended: `gone` when the stack proved
    /// the call ended (CANCEL answered, BYE answered or the call already
    /// over). Unproven finishes Unknown.
    pub(crate) fn torn_down(&self, original: &str, gone: bool) {
        self.complete(original, |legs, live| {
            let original = live.original.clone();
            let mut legs = legs.lock();
            let Some(entry) = legs.get_mut(&original) else {
                return Vec::new();
            };
            let _ = entry.leg.torn_down(gone);
            Self::effects(entry, &original, &[])
        });
    }

    /// Start-up (D4): every begun dial an earlier process left without a
    /// settled outcome is torn down by its recorded Call-ID. Its replace is
    /// already closed Unknown by recovery; nothing is dialed.
    pub(crate) fn recovered(&self, teardown: &[Teardown]) {
        for call in teardown {
            self.sip.teardown(&call.operation, &call.call_id);
        }
    }
}

/// The carriers are where completions take the owner's snapshot.
impl<S, M> LegHost for super::replace::ReplaceCarriers<S, M>
where
    S: super::durable_sink::DurableSink,
    M: connect_media::replace::ReplaceMedia,
{
    fn live(&self, original: &str) -> Option<(SlotRef, ReplaceLive)> {
        self.live_of(&connect_session_runtime::OriginalId::new(original).ok()?)
    }
    fn report(&self, slot: SlotRef, effects: Vec<MediaEffect>) {
        super::replace::ReplaceCarriers::report(self, slot, effects);
    }
}

/// The rvoip SIP stack as [`SipLegs`].
///
/// Allocation, the INVITE, resources, the phases and the cut run on the
/// canonical Core's staged device replacement (`SipAdapter::
/// device_replacement_context`, `Core::prepare_adapter_device_replacement_
/// with_held`, `start_adapter_device_replacement_with_held`), which needs the
/// Core replacement handle the participant control owns (E-a's
/// `RvoipParticipantControl`). Until that handle is handed over, `allocate`
/// answers `None`: the leg records the allocation as unproven and finishes
/// failed, and nothing is dialed. A teardown names a call no dialog of this
/// process holds (rvoip has no out-of-dialog CANCEL/BYE by Call-ID), so it
/// is reported unproven and the replace stays Unknown for reconciliation.
#[derive(Default)]
pub(crate) struct RvoipTelephone;

impl SipLegs for RvoipTelephone {
    fn allocate(&self, original: &str, _target: &c4::Target) -> Option<ExternalReference> {
        tracing::warn!(target: "connect_service::replace", %original,
            "Telephone allocation needs the Core replacement handle; not allocated");
        None
    }
    fn release(&self, _original: &str) {}
    fn invite(&self, original: &str, _call_id: &str) {
        tracing::warn!(target: "connect_service::replace", %original,
            "No allocated SIP resource to invite");
    }
    fn teardown(&self, original: &str, _call_id: &str) {
        tracing::warn!(target: "connect_service::replace", %original,
            "No SIP dialog holds this Call-ID in this process; teardown unproven");
    }
    fn resources(&self, _original: &str) {}
    fn phase(&self, _original: &str, _step: Step) {}
    fn cut(&self, _original: &str) {}
}

#[cfg(test)]
#[path = "replace_telephone_tests.rs"]
mod tests;
