//! C3: the replacement target's allocation, start and decoder readiness,
//! the Store-free form of connect-service
//! `canonical_replacement/{allocation,start,readiness}.rs`.
//!
//! Inputs are the owner's [`ReplaceLive`] snapshot, the owner-held
//! `TargetState` of this replace and plain values the adapter observed
//! (physical transport, liveness of the replacement connection). Outputs
//! are [`MediaEffect`]s and definite `Refusal`s. Core preparation goes
//! through [`ParticipantControl`]; nothing here calls rvoip or the Store.
//!
//! - **Owner memory only.** Every effect returned here is per-phase
//!   progress for the owner's memory. Only accept, `begin_effect` for the
//!   physical cut and the finish are durable, and none of them is made
//!   here (tested with a durable fake that panics on any write).
//! - **No retry loop.** The Store path retried allocation while a SQL guard
//!   was held. Here a second allocation of the same original while one is
//!   in flight is [`LiveRefusal::Busy`], and one against a lease the owner
//!   has since moved is [`LiveRefusal::Stale`]. Nothing waits or spins.
//! - **No records.** Replays answer `AllocationStep::Replay` or
//!   `StartStep::Replay`; the operation record comes from
//!   `Replacer::status` or `DurableBinding::stored` (ruling 2).
//!
//! Expiries and `now` are Unix seconds, as in [`ReplaceLive`].
#[cfg(test)]
use crate::replace::control::ParticipantControl;
use crate::replace::effect::MediaEffect;
use crate::replace::lease::{Lease, LeaseKind, LiveGenerations};
use crate::replace::live::{LiveRefusal, ReadyInputs, ReplaceLive};
use connect_protocol::connection_control::OfferIntent;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::EndpointTransport;
use connect_protocol::replacement_readiness::Observation;

/// A definite refusal with the service's error code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: &'static str,
}

impl Refusal {
    pub const fn new(code: &'static str, message: &'static str) -> Self {
        Self { code, message }
    }
    pub const fn forbidden() -> Self {
        Self::new("forbidden", "Forbidden")
    }
}

impl From<LiveRefusal> for Refusal {
    fn from(refusal: LiveRefusal) -> Self {
        match refusal {
            LiveRefusal::Missing(_) => Self::new("not-ready", "Replacement phase not reached"),
            LiveRefusal::Stale => Self::forbidden(),
            LiveRefusal::Busy => Self::new("authority-busy", "Replacement target is busy"),
            LiveRefusal::Forbidden => Self::forbidden(),
            LiveRefusal::Expired => Self::new("expired", "The replacement deadline has passed"),
        }
    }
}

pub type Result<T> = std::result::Result<T, Refusal>;

/// The diagnostic code a refusal is logged under.
pub fn refusal_code(code: &str) -> &'static str {
    match code {
        "authority-busy" => "authority-busy",
        "authority-unavailable" => "authority-unavailable",
        "storage-unavailable" => "storage-unavailable",
        "not-ready" => "not-ready",
        "forbidden" => "forbidden",
        "conflict" => "conflict",
        "expired" => "expired",
        "capacity-exceeded" => "capacity-exceeded",
        "reconciliation-required" => "reconciliation-required",
        _ => "other",
    }
}

// --------------------------------------------------------------- owner state

/// The target phases of one replace, held by the owner (was the
/// `allocated`, `failed_start` and `started` slots plus their Store rows).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct TargetState {
    allocation: Option<Phase>,
    pending_physical: Option<Physical>,
    start: Option<Phase>,
}

#[derive(Clone, PartialEq, Eq)]
enum Phase {
    /// Begun under `lease`; Core has not answered.
    Pending { lease: Lease, intent: OfferIntent },
    /// Done for this signed intent on this physical binding.
    Done {
        intent: OfferIntent,
        physical: Physical,
    },
    /// Core's outcome is unknown; the original needs reconciliation.
    Uncertain,
}

impl std::fmt::Debug for Phase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending { lease, .. } => f.debug_struct("Pending").field("lease", lease).finish(),
            Self::Done { physical, .. } => {
                f.debug_struct("Done").field("physical", physical).finish()
            }
            Self::Uncertain => f.write_str("Uncertain"),
        }
    }
}

impl std::fmt::Debug for TargetState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TargetState")
            .field("allocation", &self.allocation)
            .field("start", &self.start)
            .finish()
    }
}

impl TargetState {
    pub fn allocated(&self) -> bool {
        matches!(self.allocation, Some(Phase::Done { .. }))
    }
    pub fn started(&self) -> bool {
        matches!(self.start, Some(Phase::Done { .. }))
    }
}

// --------------------------------------------------------------- transports

/// The physical transport the signed offer arrived on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhysicalTransport {
    WebSocket,
    WebRtc,
    Quic,
    WebTransport,
    Other,
}

/// The physical binding as the adapter sees it. `id` names the binding,
/// so a replay can tell the same physical binding from another one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Physical {
    pub id: u64,
    pub transport: PhysicalTransport,
    pub native_media: bool,
}

/// The core transport a provisioned endpoint transport maps to.
pub fn core_transport(target: &EndpointTransport) -> Result<PhysicalTransport> {
    match target {
        EndpointTransport::Webrtc => Ok(PhysicalTransport::WebRtc),
        EndpointTransport::Quic => Ok(PhysicalTransport::Quic),
        EndpointTransport::Webtransport => Ok(PhysicalTransport::WebTransport),
        _ => Err(Refusal::forbidden()),
    }
}

/// The target's provisioned transport must be the one the media was
/// negotiated on: WebRTC over a WebSocket with a WebRTC host, otherwise
/// native media on the same core transport.
pub fn check_target_transport(
    target: &EndpointTransport,
    physical: Physical,
    webrtc_host: bool,
) -> Result<()> {
    let differs = if *target == EndpointTransport::Webrtc {
        physical.transport != PhysicalTransport::WebSocket || !webrtc_host
    } else {
        !physical.native_media || core_transport(target)? != physical.transport
    };
    if differs {
        return Err(Refusal::new(
            "unsupported-media-profile",
            "Replacement target transport differs from the negotiated physical media transport",
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------- allocation

/// A signed target offer as the adapter received it.
#[derive(Clone)]
pub struct TargetOffer<'a> {
    pub intent: &'a OfferIntent,
    /// The authenticated identity that signed the offer.
    pub principal: &'a str,
    /// The owner's current membership of that principal in the target
    /// conversation (was `current_member(principal, read.target())`).
    pub member: Option<&'a MemberView>,
    pub physical: Physical,
    pub webrtc_host: bool,
    /// The original reservation was cancelled.
    pub cancelled: bool,
    pub now: i64,
    /// The original reservation's deadline.
    pub deadline: i64,
}

/// The signing principal must be a current, active member of the target
/// conversation, at the membership epoch the snapshot's target holds.
/// Checked before any Core call.
fn current_member(offer: &TargetOffer<'_>, conversation: &str, actor: &MemberView) -> Result<()> {
    let member = offer.member.ok_or_else(Refusal::forbidden)?;
    if !member.active
        || member.identity_id != offer.principal
        || member.conversation_id != conversation
        || member.participant_id != actor.participant_id
        || member.membership_epoch != actor.membership_epoch
    {
        return Err(Refusal::forbidden());
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AllocationStep {
    /// The same signed target again on the same binding: answer from the
    /// owner's status; no effect.
    Replay,
    /// Allocation begun under this lease; finish with
    /// [`settle_allocation`].
    Begun {
        lease: Lease,
        effects: Vec<MediaEffect>,
    },
}

/// Decide a target offer and begin its allocation. Every outcome is
/// definite: replay, begin, or refusal.
pub fn begin_allocation(
    state: &mut TargetState,
    owner: &mut LiveGenerations,
    live: &ReplaceLive,
    offer: &TargetOffer<'_>,
) -> Result<AllocationStep> {
    let preparation = ReplaceLive::need(&live.preparation, "preparation")?;
    if offer.cancelled {
        return Err(Refusal::forbidden());
    }
    if offer.now >= offer.deadline {
        return Err(LiveRefusal::Expired.into());
    }
    let allocation = ReplaceLive::need(&live.allocation, "allocation")?;
    current_member(
        offer,
        &preparation.context.conversation_id,
        &allocation.target.actor,
    )?;
    check_target_transport(
        &preparation.context.target_transport,
        offer.physical,
        offer.webrtc_host,
    )?;
    match &state.allocation {
        Some(Phase::Done { intent, physical })
            if intent == offer.intent && *physical == offer.physical =>
        {
            return Ok(AllocationStep::Replay)
        }
        Some(Phase::Done { .. }) => {
            return Err(Refusal::new(
                "conflict",
                "Replacement target belongs to another signed physical allocation",
            ))
        }
        Some(Phase::Pending { .. }) => return Err(LiveRefusal::Busy.into()),
        Some(Phase::Uncertain) => {
            return Err(Refusal::new(
                "reconciliation-required",
                "Reserved native allocation outcome is uncertain",
            ))
        }
        None => {}
    }
    let lease = owner.issue(LeaseKind::Target, &live.original);
    state.pending_physical = Some(offer.physical);
    state.allocation = Some(Phase::Pending {
        lease: lease.clone(),
        intent: offer.intent.clone(),
    });
    Ok(AllocationStep::Begun {
        lease: lease.clone(),
        effects: vec![MediaEffect::AllocationBegun { lease }],
    })
}

/// What the adapter observed of the replacement after Core answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observed {
    /// The replacement connection is live.
    pub replacement_live: bool,
    /// It is held by the same credential that signed the offer.
    pub same_credential: bool,
}

/// A single-use capability for the adapter call. Extract under the owner
/// lock, consume outside it, then compare the exact lease at settlement.
pub struct AllocationWork {
    lease: Lease,
    physical: Physical,
    device: String,
    current: bool,
}

/// Bound to the physical owner and lease selected before calling the adapter.
pub struct AllocationObservation {
    lease: Lease,
    physical: Physical,
    seen: Option<Observed>,
}

impl AllocationWork {
    pub fn take(
        state: &mut TargetState,
        owner: &LiveGenerations,
        live: &ReplaceLive,
        lease: &Lease,
        physical: Physical,
    ) -> Result<Self> {
        if !matches!(&state.allocation, Some(Phase::Pending { lease: held, .. }) if held == lease) {
            return Err(LiveRefusal::Stale.into());
        }
        let prepared = ReplaceLive::need(&live.preparation, "preparation")?;
        if state.pending_physical != Some(physical) {
            return Err(LiveRefusal::Stale.into());
        }
        state.pending_physical = None;
        Ok(Self {
            lease: lease.clone(),
            physical,
            device: prepared.context.target_device_id.clone(),
            current: owner.current(lease) && live.current(lease),
        })
    }

    pub fn execute(
        self,
        apply: impl FnOnce(&str, &str) -> Option<Observed>,
    ) -> AllocationObservation {
        let seen = if self.current {
            apply(&self.lease.original, &self.device)
        } else {
            None
        };
        AllocationObservation {
            lease: self.lease,
            physical: self.physical,
            seen,
        }
    }
}

#[cfg(test)]
fn complete_allocation(
    state: &mut TargetState,
    owner: &LiveGenerations,
    live: &ReplaceLive,
    lease: &Lease,
    physical: Physical,
    control: &dyn ParticipantControl,
    observed: impl FnOnce() -> Observed,
) -> std::result::Result<Vec<MediaEffect>, (Vec<MediaEffect>, Refusal)> {
    let work =
        AllocationWork::take(state, owner, live, lease, physical).map_err(|r| (Vec::new(), r))?;
    let result = work.execute(|id, device| control.prepare(id, device).ok().map(|()| observed()));
    settle_allocation(state, owner, live, result)
}

/// Settle only the lease returned by begin_allocation. The caller must
/// run Core and observe the real connection outside the owner lock.
pub fn settle_allocation(
    state: &mut TargetState,
    owner: &LiveGenerations,
    live: &ReplaceLive,
    observation: AllocationObservation,
) -> std::result::Result<Vec<MediaEffect>, (Vec<MediaEffect>, Refusal)> {
    let lease = &observation.lease;
    let physical = observation.physical;
    let original = live.original.clone();
    let intent = match &state.allocation {
        Some(Phase::Pending {
            lease: held,
            intent,
        }) if held == lease => intent.clone(),
        _ => return Err((Vec::new(), LiveRefusal::Stale.into())),
    };
    let valid = live.preparation.is_some()
        && owner.current(lease)
        && live.current(lease)
        && observation
            .seen
            .is_some_and(|seen| seen.replacement_live && seen.same_credential);
    if !valid {
        state.allocation = Some(Phase::Uncertain);
        return Err((
            vec![MediaEffect::AllocationUncertain { original }],
            Refusal::new(
                "reconciliation-required",
                "Reserved native allocation outcome is uncertain",
            ),
        ));
    }
    state.allocation = Some(Phase::Done { intent, physical });
    Ok(vec![MediaEffect::Allocated { original }])
}

// --------------------------------------------------------------------- start

/// A signed start offer as the adapter received it.
#[derive(Clone)]
pub struct StartOffer<'a> {
    pub intent: &'a OfferIntent,
    pub physical: Physical,
    pub webrtc_host: bool,
    pub now: i64,
    /// The original reservation's deadline.
    pub deadline: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartStep {
    Replay,
    /// Start begun under this lease, bounded by `until`; finish with
    /// [`complete_start`].
    Begun {
        lease: Lease,
        until: i64,
        effects: Vec<MediaEffect>,
    },
}

/// The start's bound: the original reservation deadline, cut to the
/// target read's and the credential's expiry, never earlier than now.
pub fn start_until(deadline: i64, now: i64, expiries: &[i64]) -> i64 {
    expiries
        .iter()
        .fold(deadline, |until, at| until.min((*at).max(now)))
}

pub fn begin_start(
    state: &mut TargetState,
    owner: &mut LiveGenerations,
    live: &ReplaceLive,
    offer: &StartOffer<'_>,
) -> Result<StartStep> {
    match &state.allocation {
        Some(Phase::Done { physical, .. }) if *physical == offer.physical => {}
        Some(Phase::Done { .. }) => return Err(Refusal::forbidden()),
        _ => {
            return Err(Refusal::new(
                "not-ready",
                "Signed target must allocate the original reservation first",
            ))
        }
    }
    // WebRTC media uses the allocated WebSocket for signed control.
    // The adapter's WebRtc transport is not a second physical arrival.
    let target = ReplaceLive::need(&live.start, "start")?;
    if target.source.context.target_transport != target.target.endpoint_transport {
        return Err(Refusal::forbidden());
    }
    check_target_transport(
        &target.target.endpoint_transport,
        offer.physical,
        offer.webrtc_host,
    )?;
    match &state.start {
        Some(Phase::Done { intent, .. }) if intent == offer.intent => return Ok(StartStep::Replay),
        Some(Phase::Done { .. }) => {
            return Err(Refusal::new(
                "conflict",
                "Replacement media start differs from its original intent",
            ))
        }
        Some(Phase::Pending { .. }) => return Err(LiveRefusal::Busy.into()),
        Some(Phase::Uncertain) => {
            return Err(Refusal::new(
                "reconciliation-required",
                "Replacement start outcome is uncertain",
            ))
        }
        None => {}
    }
    let credential = ReplaceLive::need(&live.credential, "credential")?;
    let until = start_until(
        offer.deadline,
        offer.now,
        &[target.expires_at, credential.expires_at],
    );
    if offer.now >= until {
        // Ruling 1: a lapsed credential is lost authority, not a passed
        // deadline. When the credential's own expiry is the earliest bound
        // (ties included), refuse forbidden; the reservation deadline and
        // the target read's expiry stay Expired.
        if credential.expires_at <= offer.deadline.min(target.expires_at) {
            return Err(Refusal::forbidden());
        }
        return Err(LiveRefusal::Expired.into());
    }
    let lease = owner.issue(LeaseKind::Start, &live.original);
    state.start = Some(Phase::Pending {
        lease: lease.clone(),
        intent: offer.intent.clone(),
    });
    Ok(StartStep::Begun {
        lease: lease.clone(),
        until,
        effects: vec![MediaEffect::StartBegun { lease }],
    })
}

/// Settle the start once the adapter's resource start returned: started
/// only if it succeeded and the start lease is still current.
pub fn complete_start(
    state: &mut TargetState,
    owner: &LiveGenerations,
    live: &ReplaceLive,
    lease: &Lease,
    started: bool,
    peer_proof: bool,
) -> std::result::Result<Vec<MediaEffect>, (Vec<MediaEffect>, Refusal)> {
    let original = live.original.clone();
    let intent = match &state.start {
        Some(Phase::Pending {
            lease: held,
            intent,
        }) if held == lease => intent.clone(),
        _ => return Err((Vec::new(), LiveRefusal::Stale.into())),
    };
    if !(started && owner.current(lease) && live.current(lease)) {
        state.start = Some(Phase::Uncertain);
        return Err((
            vec![MediaEffect::StartUncertain { original }],
            Refusal::new(
                "reconciliation-required",
                "Replacement start outcome is uncertain",
            ),
        ));
    }
    let physical = match &state.allocation {
        Some(Phase::Done { physical, .. }) => *physical,
        _ => return Err((Vec::new(), LiveRefusal::Stale.into())),
    };
    state.start = Some(Phase::Done { intent, physical });
    Ok(vec![MediaEffect::Started {
        original,
        peer_proof,
    }])
}

// ----------------------------------------------------------------- readiness

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Medium {
    Audio,
    Video,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Send,
    Receive,
    Both,
}

/// One negotiated stream of the accepted plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stream {
    pub medium: Medium,
    pub direction: Direction,
    pub logical_id: String,
}

/// A private preparation the adapter holds (audio or video preroll).
pub trait Preroll: Send + Sync {
    fn is_current(&self) -> bool;
}

/// The decoder-readiness gate of one target: which streams must report,
/// the challenge they answer, and the one observation it accepts.
pub struct ReadyGate {
    nonce: String,
    source_generation: u64,
    target_generation: u64,
    audio: String,
    video: Option<String>,
    counted_video_required: bool,
    deadline: i64,
    observation: Option<Observation>,
}

impl ReadyGate {
    /// The stream revision of the muted start, which every challenge names.
    /// A receiver signs this value. The live revision moves on during preroll.
    pub const STREAM_REVISION: u64 = 2;

    /// From the snapshot's [`ReadyInputs`]: exactly one audio stream, which
    /// sends and receives, and at most one sending video stream (only the mapped ones
    /// when a mapping is given). The target generation must follow the
    /// source's.
    pub fn new(
        live: &ReplaceLive,
        streams: &[Stream],
        deadline: i64,
        mapped: Option<&[&str]>,
        counted_video_required: bool,
        nonce: String,
    ) -> Result<Self> {
        let ready: &ReadyInputs = ReplaceLive::need(&live.ready, "ready")?;
        // Exactly one audio stream, never the first of several: a second one
        // would be negotiated and then belong to nobody.
        let mut audio = streams.iter().filter(|s| s.medium == Medium::Audio);
        let audio = match (audio.next(), audio.next()) {
            (Some(only), None) if only.direction == Direction::Both => only,
            _ => return Err(Refusal::forbidden()),
        };
        let video = streams
            .iter()
            .filter(|s| {
                s.medium == Medium::Video
                    && s.direction != Direction::Receive
                    && mapped.is_none_or(|ids| ids.contains(&s.logical_id.as_str()))
            })
            .collect::<Vec<_>>();
        if video.len() > 1
            || mapped.is_some_and(|ids| ids.len() != video.len())
            || ready.source_generation.checked_add(1) != Some(ready.target_generation)
        {
            return Err(Refusal::forbidden());
        }
        Ok(Self {
            nonce,
            source_generation: ready.source_generation,
            target_generation: ready.target_generation,
            audio: audio.logical_id.clone(),
            video: video.first().map(|s| s.logical_id.clone()),
            counted_video_required,
            deadline,
            observation: None,
        })
    }

    pub fn challenge(&self) -> serde_json::Value {
        serde_json::json!({
            "nonce": self.nonce,
            "source_generation": self.source_generation,
            "target_generation": self.target_generation,
            "stream_revision": Self::STREAM_REVISION,
        })
    }

    pub fn nonce(&self) -> &str {
        &self.nonce
    }

    pub fn generations(&self) -> (u64, u64) {
        (self.source_generation, self.target_generation)
    }

    pub fn video(&self) -> Option<&str> {
        self.video.as_deref()
    }

    fn parse(&self, value: &serde_json::Value) -> Result<Observation> {
        let invalid = || Refusal::new("invalid-request", "Invalid replacement decoder observation");
        let o: Observation = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
        o.validate().map_err(|_| invalid())?;
        let video_mismatch = match (&self.video, &o.video) {
            (None, None) => false,
            (Some(expected), Some(video)) => {
                video.stream_id != *expected
                    || video.decoded_frames == 0
                    || !(1..=video.decoded_frames).contains(&video.painted_frames)
                    || (self.counted_video_required && video.decoded_keyframes.is_none())
                    || video.decoder_startup != "fresh-peer-first-decoded-frame"
                    || video
                        .decoded_keyframes
                        .is_some_and(|n| n == 0 || n > video.decoded_frames)
            }
            _ => true,
        };
        if o.nonce != self.nonce
            || o.source_generation != self.source_generation
            || o.target_generation != self.target_generation
            || o.stream_revision != Self::STREAM_REVISION
            || o.audio.stream_id != self.audio
            || o.audio.decoded_samples == 0
            || video_mismatch
        {
            return Err(Refusal::forbidden());
        }
        Ok(o)
    }

    /// Whether this exact observation was already accepted. A different
    /// one after acceptance is a conflict.
    pub fn existing(&self, value: &serde_json::Value) -> Result<bool> {
        let value = self.parse(value)?;
        match &self.observation {
            Some(old) if *old != value => Err(changed()),
            Some(_) => Ok(true),
            None => Ok(false),
        }
    }

    /// A replayed observation needs no bound; a new one is bounded by the
    /// earlier of the original reservation and this gate.
    pub fn admission_bound(
        &self,
        value: &serde_json::Value,
        root_deadline: i64,
    ) -> Result<(bool, Option<i64>)> {
        let historical = self.existing(value)?;
        Ok((
            historical,
            (!historical).then(|| root_deadline.min(self.deadline)),
        ))
    }

    /// Accept the observation while the private preparations are current.
    pub fn capture(
        &mut self,
        value: &serde_json::Value,
        now: i64,
        audio: Option<&dyn Preroll>,
        video: Option<&dyn Preroll>,
    ) -> Result<()> {
        let value = self.parse(value)?;
        if now >= self.deadline
            || audio.is_none_or(|p| !p.is_current())
            || (self.video.is_some() && video.is_none_or(|p| !p.is_current()))
        {
            return Err(Refusal::new(
                "not-ready",
                "Original private media preparation is not current",
            ));
        }
        match &self.observation {
            Some(old) if *old != value => return Err(changed()),
            Some(_) => {}
            None => self.observation = Some(value),
        }
        Ok(())
    }

    /// Ready for the cut: an accepted observation, in time, with current
    /// private preparations.
    pub fn observed(
        &self,
        now: i64,
        audio: Option<&dyn Preroll>,
        video: Option<&dyn Preroll>,
    ) -> bool {
        now < self.deadline
            && audio.is_some_and(|p| p.is_current())
            && self.observation.is_some()
            && (self.video.is_none() || video.is_some_and(|p| p.is_current()))
    }
}

fn changed() -> Refusal {
    Refusal::new(
        "conflict",
        "Replacement readiness changed from the original observation",
    )
}

/// What the adapter observed of the target when an observation arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadyFacts {
    pub committed: bool,
    pub cancelled: bool,
    pub replacement_live: bool,
    pub controller_revision: u64,
    pub confirmed_generation: Option<u64>,
}

/// A new readiness observation is admitted only while the start lease is
/// current, the move neither committed nor cancelled, the replacement
/// live, the stream controller at revision 2 or later, and the activation
/// confirmed at the snapshot's target generation.
pub fn ready_admitted(live: &ReplaceLive, start: &Lease, facts: &ReadyFacts) -> bool {
    start.kind == LeaseKind::Start
        && live.current(start)
        && !facts.committed
        && !facts.cancelled
        && facts.replacement_live
        && facts.controller_revision >= 2
        && live
            .ready
            .as_ref()
            .is_some_and(|r| facts.confirmed_generation == Some(r.target_generation))
}

// Not `target/tests.rs`: the repository ignores directories named `target`.
#[cfg(test)]
#[path = "target_tests.rs"]
mod tests;
