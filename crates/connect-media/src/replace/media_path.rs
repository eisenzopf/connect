//! C2: the replacement target's media admission decisions, the Store-free
//! form of connect-service `canonical_replacement/media.rs`.
//!
//! Every Store read there is a [`ReplaceLive`] field or an owner [`Lease`]
//! here; the only Store write (scene snapshot registration on enrollment)
//! becomes [`MediaEffect::SceneSnapshotRegistered`], applied to owner memory.
//! Nothing here writes durable state: enrollment, leases and every check
//! are per-phase progress (see the three-durable-writes test).
//!
//! No rvoip either. The connect-service adapter implements rvoip's
//! `MediaPolicy` and translates: rvoip scope, intent and capability values
//! become the crate-local values below, and the [`OwnerGrant`] returned is
//! what it builds `MediaOwner` and the identity and endpoint bindings from.
//! Refusals map as: `Forbidden` and `Stale` to `StreamControlError::Authority`,
//! `Missing` to `NotReady`, `Busy` to `MetadataBusy` (`authority-busy` on the
//! protocol path).
use crate::replace::effect::MediaEffect;
use crate::replace::lease::{Lease, LeaseKind, LiveGenerations};
use crate::replace::live::{ConnectionProjection, LiveRefusal, ReplaceLive, Scene, TargetMedia};
use std::collections::BTreeSet;

pub type Admit<T> = Result<T, LiveRefusal>;

fn require(ok: bool) -> Admit<()> {
    ok.then_some(()).ok_or(LiveRefusal::Forbidden)
}

/// A lease from the snapshot: missing is `Missing`, superseded is `Stale`.
fn lease_current(live: &ReplaceLive, lease: Option<&Lease>, field: &'static str) -> Admit<()> {
    let lease = lease.ok_or(LiveRefusal::Missing(field))?;
    if live.current(lease) {
        Ok(())
    } else {
        Err(LiveRefusal::Stale)
    }
}

// ---------------------------------------------------------------- scope ---

/// What the replacement was prepared for (`PreparedParticipantReplacement`
/// and the root request), fixed when the target policy is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pending {
    /// The new (target) runtime connection.
    pub connection: String,
    pub session: String,
    pub conversation: String,
    pub generation: u64,
    pub endpoint: String,
    pub device: String,
    /// The connection the binding replaces (`binding().replaces()`).
    pub replaces: Option<String>,
    /// The replace intent's source and retained runtime connections.
    pub source: String,
    pub retained: String,
    /// The appearance role, in the target projection's vocabulary.
    pub presence_role: String,
    /// The submitting principal's credential (`same_credential` key).
    pub credential: String,
    /// The principal's ownership key.
    pub owner_key: String,
    /// The participant and membership epoch the binding was made for
    /// (`binding.require_current(member, presence)`).
    pub participant: String,
    pub membership_epoch: u64,
}

/// The caller's media scope (rvoip `MediaScope`), translated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scope {
    pub connection: String,
    pub session: String,
    pub conversation: String,
    pub credential: String,
}

/// Root replacement liveness, read from the owner's handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootState {
    pub present: bool,
    pub packet_cancelled: bool,
    pub committed: bool,
}

impl RootState {
    fn open(self) -> bool {
        self.present && !self.packet_cancelled && !self.committed
    }
}

/// `TargetPolicy::scope`: this replacement's connection, session and
/// conversation under the same credential, before cancel or commit.
pub fn scope(pending: &Pending, root: RootState, scope: &Scope) -> Admit<()> {
    require(
        scope.connection == pending.connection
            && scope.session == pending.session
            && scope.conversation == pending.conversation
            && scope.credential == pending.credential
            && root.open(),
    )
}

// ---------------------------------------------------------- control intent ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Medium {
    Audio,
    Video,
    Data,
    Other,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Send,
    Receive,
    SendReceive,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requested {
    pub logical_id: String,
    pub medium: Medium,
    pub direction: Direction,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateAction {
    Mute,
    Unmute,
}
/// rvoip's `MediaControlIntent`, reduced to what the start decision reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlIntent {
    Initialize,
    Change {
        expected: u64,
        desired: Vec<Requested>,
        replace_empty: bool,
    },
    Gate {
        expected: u64,
        streams: Vec<String>,
        action: GateAction,
    },
    Other,
}

/// The start invocation may only initialize, install exactly the offer
/// plan's selected streams at revision 0, then mute every non-send stream at
/// revision 1, in plan order.
pub fn start_intent(selected: &[Requested], intent: &ControlIntent) -> Admit<()> {
    require(match intent {
        ControlIntent::Initialize => true,
        ControlIntent::Change {
            expected,
            desired,
            replace_empty,
        } => *expected == 0 && *replace_empty && desired.as_slice() == selected,
        ControlIntent::Gate {
            expected,
            streams,
            action,
        } => {
            *expected == 1
                && *action == GateAction::Mute
                && streams.iter().eq(selected
                    .iter()
                    .filter(|s| s.direction != Direction::Send)
                    .map(|s| &s.logical_id))
        }
        ControlIntent::Other => false,
    })
}

// --------------------------------------------------------- held invocation ---

/// What `StartAuthority::current` checked against Store peer guards, now
/// from the owner's credential binding and the invocation token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Authority {
    pub credential_current: bool,
    pub cancelled: bool,
}

/// `held_owners` gate: the same policy, the start lease still current, the
/// authority holding, and the original deadline not passed (monotonic).
pub fn held(
    live: &ReplaceLive,
    same_policy: bool,
    start: &Lease,
    authority: Authority,
    now: std::time::Instant,
    deadline: std::time::Instant,
) -> Admit<()> {
    require(same_policy && start.kind == LeaseKind::Start)?;
    lease_current(live, Some(start), "start")?;
    require(authority.credential_current && !authority.cancelled && now < deadline)
}

/// `preparation_authority`: only the operation this target was prepared
/// under, while the preparation lease is current.
pub fn preparation(
    live: &ReplaceLive,
    prepared_operation: Option<&str>,
    operation: &str,
    lease: Option<&Lease>,
) -> Admit<()> {
    require(prepared_operation == Some(operation))?;
    require(lease.is_none_or(|l| l.kind == LeaseKind::Preparation))?;
    lease_current(live, lease, "preparation")
}

// ------------------------------------------------------------------ owner ---

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capability {
    pub medium: Medium,
    pub formats: Vec<String>,
}
/// Capabilities after the adapter filtered them through the engine and
/// remote plan (`canonical_media::filtered`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Capabilities {
    pub send: Vec<Capability>,
    pub receive: Vec<Capability>,
}

/// What the adapter builds `MediaOwner` and the rvoip identity and endpoint
/// bindings from. Membership is already decided here ([`CurrentMember`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerGrant {
    pub identity_id: String,
    pub endpoint_id: String,
    pub device_id: String,
    pub endpoint_address: String,
    pub send_media: BTreeSet<Medium>,
    pub receive_media: BTreeSet<Medium>,
    pub may_control: bool,
    pub may_route_source: bool,
}

/// The principal's current membership as the owner holds it: what
/// `current_member(principal, target.session)` returned and the appearance
/// `require_current` checked. The owner fills it from its membership state;
/// `None` means the principal has no current membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CurrentMember {
    pub participant_id: String,
    pub identity_id: String,
    pub membership_epoch: u64,
    pub active: bool,
    /// The appearance (presence) is current.
    pub present: bool,
}

/// `owners_with_source` without rvoip: under a current lease on the read,
/// the principal is a current, present member, the very member and epoch the
/// target session's actor and the pending binding name; the pending binding
/// is exactly the target's connection, generation, endpoint and device, it
/// replaces the intent's source, and the presence role matches. Media are
/// the audio, video and data capabilities both sides share a format for, per
/// direction.
pub fn owner(
    live: &ReplaceLive,
    pending: &Pending,
    member: Option<&CurrentMember>,
    read: &Lease,
    target: &ConnectionProjection,
    local: &Capabilities,
    remote: &Capabilities,
) -> Admit<OwnerGrant> {
    let member = member.ok_or(LiveRefusal::Forbidden)?;
    let actor = &target.session.actor;
    require(
        member.active
            && member.present
            && actor.active
            && target.session.present
            && member.participant_id == actor.participant_id
            && member.identity_id == actor.identity_id
            && member.membership_epoch == actor.membership_epoch
            && member.participant_id == pending.participant
            && member.membership_epoch == pending.membership_epoch,
    )?;
    lease_current(live, Some(read), "media")?;
    require(
        pending.connection == target.runtime_connection_id
            && pending.generation == target.connection.generation
            && pending.endpoint == target.connection.endpoint_id
            && pending.device == target.device_id
            && pending.replaces.as_ref() == Some(&pending.source)
            && pending.presence_role == target.presence_role,
    )?;
    Ok(OwnerGrant {
        identity_id: target.session.actor.identity_id.clone(),
        endpoint_id: target.connection.endpoint_id.clone(),
        device_id: target.device_id.clone(),
        endpoint_address: target.endpoint_address.clone(),
        send_media: shared(&local.send, &remote.receive),
        receive_media: shared(&local.receive, &remote.send),
        may_control: true,
        may_route_source: false,
    })
}

fn shared(local: &[Capability], remote: &[Capability]) -> BTreeSet<Medium> {
    local
        .iter()
        .filter(|a| {
            matches!(a.medium, Medium::Audio | Medium::Video | Medium::Data)
                && remote.iter().any(|b| {
                    b.medium == a.medium && a.formats.iter().any(|f| b.formats.contains(f))
                })
        })
        .map(|c| c.medium)
        .collect()
}

/// `TargetPolicy::current` for Control: the media read the owner holds
/// (was `try_native_replacement_media_read`).
pub fn control_media(live: &ReplaceLive) -> Admit<&TargetMedia> {
    ReplaceLive::need(&live.media, "media").map(|m| &**m)
}

// --------------------------------------------------------- receiver epoch ---

/// rvoip's `NativeLifecycleScope` plus the epoch observation, translated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochScope {
    pub publisher: bool,
    pub connection: String,
    pub generation: u64,
    pub session: String,
    pub wire_conversation: Option<String>,
    pub wire_session: String,
    pub wire_connection: String,
    pub owner_key: String,
    pub participant: String,
    pub membership_epoch: u64,
    pub device: String,
    pub endpoint: String,
    pub identity: String,
    pub credential: String,
}

/// `receiver_epoch_preparation` checks over the owner's media read (was
/// `try_native_replacement_receiver_epoch_read`): a receiver, never the
/// publisher, under a current lease, before cancel or commit, whose every
/// scope field is this target's and this source context's. A preroll that
/// is not yet current is `Busy`, as before.
pub fn receiver_epoch<'a>(
    live: &'a ReplaceLive,
    pending: &Pending,
    read: &Lease,
    root: RootState,
    preroll_current: bool,
    scope: &EpochScope,
) -> Admit<&'a TargetMedia> {
    let media = ReplaceLive::need(&live.media, "media")?;
    ReplaceLive::need(&live.receiver_epoch, "receiver_epoch")?;
    if !preroll_current {
        return Err(LiveRefusal::Busy);
    }
    lease_current(live, Some(read), "media")?;
    let context = &media.source.context;
    let target = &media.target;
    require(
        root.open()
            && !scope.publisher
            && scope.connection == pending.connection
            && scope.connection == target.runtime_connection_id
            && scope.generation == target.connection.generation
            && scope.session == context.session_id
            && scope.wire_conversation.as_deref() == Some(context.conversation_id.as_str())
            && scope.wire_session == context.session_id
            && scope.wire_connection == target.connection.connection_id
            && scope.owner_key == pending.owner_key
            && scope.participant == context.participant_id
            && scope.membership_epoch == context.membership_epoch
            && scope.device == target.device_id
            && scope.endpoint == target.connection.endpoint_id
            && scope.identity == target.session.actor.identity_id
            && scope.credential == pending.credential,
    )?;
    Ok(media)
}

// ---------------------------------------------------------------- receive ---

/// One physical publisher a private receive may route from, from the
/// registry snapshot (`PrivateRouteEntries`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteEntry {
    pub connection: String,
    pub session: String,
    pub selected: Vec<Requested>,
}

/// The source the caller wants to receive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub session: String,
    pub connection: String,
    pub logical_id: String,
}

/// The original source, the retained peer and this publisher, deduplicated
/// and in id order: the at most three owners a private receive depends on.
pub fn route_ids(pending: &Pending, source: &Source) -> Vec<String> {
    let mut ids = vec![
        pending.source.clone(),
        pending.retained.clone(),
        source.connection.clone(),
    ];
    ids.sort();
    ids.dedup();
    ids
}

/// Whether a registry entry may take part in this route: one of the at most
/// three owners ([`route_ids`]) and in `session`. Any other peer never joins
/// the route or publishes into it.
fn on_route(ids: &[String], session: &str, entry: &RouteEntry) -> bool {
    entry.session == session && ids.contains(&entry.connection)
}

/// The publisher among this route's entries in the scope session, and the
/// medium of the requested logical stream if the publisher selected it.
pub fn publisher<'a>(
    pending: &Pending,
    entries: &'a [RouteEntry],
    session: &str,
    source: &Source,
) -> (Option<&'a RouteEntry>, Option<Medium>) {
    let ids = route_ids(pending, source);
    let entry = entries
        .iter()
        .find(|e| e.connection == source.connection && on_route(&ids, session, e));
    let medium = entry.and_then(|e| {
        e.selected
            .iter()
            .find(|s| s.logical_id == source.logical_id)
            .map(|s| s.medium)
    });
    (entry, medium)
}

/// Which gate admits the receive before route lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiveGate {
    /// Ordinary private receive: the readiness gate must permit this source.
    Ready { gate_present: bool, permits: bool },
    /// Post-cut public video warm-up or pre-cut bridge; facts the adapter
    /// reads from rvoip's scope objects and the root.
    PublicVideo {
        current: bool,
        published: bool,
        root_matches: bool,
        same_intent: bool,
        same_scope: bool,
        same_source: bool,
    },
}

/// The gate part of `receive_under`.
pub fn receive_gate(gate: &ReceiveGate) -> Admit<()> {
    match gate {
        ReceiveGate::Ready {
            gate_present,
            permits,
        } => {
            if !gate_present {
                return Err(LiveRefusal::Missing("readiness"));
            }
            require(*permits)
        }
        ReceiveGate::PublicVideo {
            current,
            published,
            root_matches,
            same_intent,
            same_scope,
            same_source,
        } => require(
            *current && !published && *root_matches && *same_intent && *same_scope && *same_source,
        ),
    }
}

/// The scene part of `receive_under`: the enrolled scene snapshot's lease is
/// current, the scene permits this connection to receive from the source,
/// the publisher is a route entry, and the scene holds the source's media.
/// Returns the scene and the source projection, which the adapter matches
/// against the rvoip source (`source_matches`) and derives the owner from.
pub fn receive_scene<'a>(
    live: &'a ReplaceLive,
    snapshot: Option<&Lease>,
    scope: &Scope,
    source: &Source,
    publisher: Option<&RouteEntry>,
) -> Admit<(&'a Scene, &'a ConnectionProjection)> {
    let scene = ReplaceLive::need(&live.scene.plain, "scene.plain")?;
    require(snapshot.is_none_or(|l| l.kind == LeaseKind::SceneSnapshot))?;
    lease_current(live, snapshot, "scene_snapshot")?;
    require(scene.permits_receive(&scope.connection, &source.connection))?;
    publisher.ok_or(LiveRefusal::Forbidden)?;
    let existing = scene
        .existing(&source.connection, None)
        .ok_or(LiveRefusal::Forbidden)?;
    Ok((scene, &existing.target))
}

// ------------------------------------------------------- scene enrollment ---

/// Up to this many live routes per target, as before.
pub const ROUTE_CAPACITY: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Enrollment {
    AlreadyEnrolled,
    Register { route: Vec<String> },
}

/// Why enrollment refused. Capacity stays distinct (`capacity-exceeded`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnrollRefusal {
    Live(LiveRefusal),
    Capacity,
}

/// `enroll_private_source`: the route is this replacement's source, retained
/// peer and the publisher ([`route_ids`]) in the source session, and the
/// publisher must be among them; a route already enrolled is not registered
/// again.
pub fn enroll(
    routes: &Routes,
    pending: &Pending,
    entries: &[RouteEntry],
    source: &Source,
) -> Result<Enrollment, EnrollRefusal> {
    let ids = route_ids(pending, source);
    let route: Vec<String> = entries
        .iter()
        .filter(|e| on_route(&ids, &source.session, e))
        .map(|e| e.connection.clone())
        .collect();
    if !route.contains(&source.connection) {
        return Err(EnrollRefusal::Live(LiveRefusal::Forbidden));
    }
    if routes.enrolled.iter().any(|(r, _)| *r == route) {
        return Ok(Enrollment::AlreadyEnrolled);
    }
    if routes.enrolled.len() >= ROUTE_CAPACITY {
        return Err(EnrollRefusal::Capacity);
    }
    Ok(Enrollment::Register { route })
}

/// The owner's in-memory route table (was `snapshots::Routes` holding Store
/// scene snapshots). Owner state: it never reaches connect-durable or the
/// journal.
#[derive(Debug, Default)]
pub struct Routes {
    enrolled: Vec<(Vec<String>, Lease)>,
}

impl Routes {
    /// Apply an enrollment: issue a scene snapshot lease for the route and
    /// record it. Returns the effect for the owner's in-memory log.
    pub fn apply(
        &mut self,
        enrollment: Enrollment,
        generations: &mut LiveGenerations,
        original: &str,
    ) -> Option<MediaEffect> {
        let Enrollment::Register { route } = enrollment else {
            return None;
        };
        let lease = generations.issue(LeaseKind::SceneSnapshot, original);
        self.enrolled.push((route, lease.clone()));
        Some(MediaEffect::SceneSnapshotRegistered { lease })
    }

    /// The snapshot lease of an enrolled route, for `receive_scene`.
    pub fn lease(&self, route: &[String]) -> Option<&Lease> {
        self.enrolled
            .iter()
            .find(|(r, _)| r == route)
            .map(|(_, l)| l)
    }

    pub fn len(&self) -> usize {
        self.enrolled.len()
    }

    pub fn is_empty(&self) -> bool {
        self.enrolled.is_empty()
    }
}

#[cfg(test)]
mod tests;
