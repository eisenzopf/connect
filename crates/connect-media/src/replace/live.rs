//! [`ReplaceLive`]: everything the replace media path reads, as plain
//! runtime-owned values the owner fills. Each type names the connect-store
//! type it replaces; replace-media-interface.md maps them field by field.
//! Store liveness checks (`.current()`) are not values here: they are
//! [`crate::replace::Lease`] generations. Expiries are Unix seconds.
use crate::replace::lease::{Lease, LeaseKind};
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::EndpointTransport;
use connect_protocol::session_control::SessionView;
use connect_protocol::transitions::TransitionRequest;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Was `NativeReplacementOrigin` (`record_id()`, `request()`).
#[derive(Clone)]
pub struct ReplaceOrigin {
    /// The operation record ID.
    pub record_id: String,
    /// The submitted transition request.
    pub request: TransitionRequest,
    /// The submitting credential.
    pub credential: String,
    /// The request digest.
    pub digest: String,
}

/// Was `NativeReplacementContext` (same fields).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaceContext {
    pub operation_record_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub participant_id: String,
    pub identity_id: String,
    pub membership_epoch: u64,
    pub role: String,
    pub source_connection_id: String,
    pub source_runtime_connection_id: String,
    pub source_generation: u64,
    pub retained_connection_id: String,
    pub retained_runtime_connection_id: String,
    pub retained_generation: u64,
    pub candidate_connection_id: Option<String>,
    pub target_endpoint_id: String,
    pub target_endpoint_revision: u64,
    pub target_device_id: String,
    pub target_device_kind: String,
    pub target_device_platform: String,
    pub target_transport: EndpointTransport,
    pub target_address: String,
    pub target_capabilities: Vec<String>,
    pub target_secret_ref: Option<String>,
    pub target_route_owner_id: String,
    /// Private: outside this crate a context is made only by
    /// [`ReplaceContext::of`], never by a literal.
    pub(crate) sealed: (),
}

/// One connection of a replace as the Session owner holds it: the public ID
/// the registry projected and the attachment's current generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerConnection {
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub generation: u64,
}

/// The owner-held half of [`ReplaceContext`]: the moving participant, its
/// current membership and the source and retained attachments, read from
/// the Session owner at snapshot time. Never taken from a request or from a
/// Store replacement row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerScope {
    pub operation_record_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub participant_id: String,
    pub identity_id: String,
    pub membership_epoch: u64,
    /// The presence role the participant holds now.
    pub role: String,
    pub source: OwnerConnection,
    pub retained: OwnerConnection,
    pub candidate_connection_id: Option<String>,
}

/// The target endpoint half of [`ReplaceContext`]: what the signed target
/// device proved about itself when it allocated (its own authenticated
/// endpoint binding). The owner records it once; until then the context is
/// absent and every path that needs it answers `Missing`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetEndpoint {
    pub endpoint_id: String,
    pub endpoint_revision: u64,
    pub device_id: String,
    pub device_kind: String,
    pub device_platform: String,
    pub transport: EndpointTransport,
    pub address: String,
    pub capabilities: Vec<String>,
    pub secret_ref: Option<String>,
    pub route_owner_id: String,
}

impl ReplaceContext {
    /// The context from the owner's scope and the bound target endpoint:
    /// the only constructor outside this crate, and it takes connect-media
    /// types only. A struct literal does not compile outside the crate:
    ///
    /// ```compile_fail
    /// use connect_media::replace::ReplaceContext;
    /// fn edit(context: ReplaceContext) -> ReplaceContext {
    ///     ReplaceContext { role: "speaker".into(), ..context }
    /// }
    /// ```
    ///
    /// Nor does a raw JSON row:
    ///
    /// ```compile_fail
    /// use connect_media::replace::{ReplaceContext, TargetEndpoint};
    /// fn from_row(row: &serde_json::Value, target: &TargetEndpoint) -> ReplaceContext {
    ///     ReplaceContext::of(row, target)
    /// }
    /// ```
    pub fn of(scope: &OwnerScope, target: &TargetEndpoint) -> Self {
        Self {
            operation_record_id: scope.operation_record_id.clone(),
            conversation_id: scope.conversation_id.clone(),
            session_id: scope.session_id.clone(),
            participant_id: scope.participant_id.clone(),
            identity_id: scope.identity_id.clone(),
            membership_epoch: scope.membership_epoch,
            role: scope.role.clone(),
            source_connection_id: scope.source.connection_id.clone(),
            source_runtime_connection_id: scope.source.runtime_connection_id.clone(),
            source_generation: scope.source.generation,
            retained_connection_id: scope.retained.connection_id.clone(),
            retained_runtime_connection_id: scope.retained.runtime_connection_id.clone(),
            retained_generation: scope.retained.generation,
            candidate_connection_id: scope.candidate_connection_id.clone(),
            target_endpoint_id: target.endpoint_id.clone(),
            target_endpoint_revision: target.endpoint_revision,
            target_device_id: target.device_id.clone(),
            target_device_kind: target.device_kind.clone(),
            target_device_platform: target.device_platform.clone(),
            target_transport: target.transport.clone(),
            target_address: target.address.clone(),
            target_capabilities: target.capabilities.clone(),
            target_secret_ref: target.secret_ref.clone(),
            target_route_owner_id: target.route_owner_id.clone(),
            sealed: (),
        }
    }
}

/// Was `NativeReplacementCandidate`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub generation: u64,
    pub expires_at: i64,
}

/// Was `PeerSessionProjection`.
#[derive(Clone)]
pub struct SessionProjection {
    pub session: SessionView,
    pub actor: MemberView,
    pub conversation_revision: u64,
    pub present: bool,
}

/// Was `PeerConnectionProjection`.
#[derive(Clone)]
pub struct ConnectionProjection {
    pub session: SessionProjection,
    pub connection: PreparedConnection,
    pub runtime_connection_id: String,
    pub device_id: String,
    pub endpoint_address: String,
    pub endpoint_transport: EndpointTransport,
    pub endpoint_capabilities: Vec<String>,
    pub accepted_capabilities: serde_json::Value,
    pub presence_role: String,
    /// The connection's SDP offer document.
    pub offer: serde_json::Value,
    pub private_consultation: Option<String>,
    pub handoff_preparation: bool,
    pub publication_suspended: bool,
}

/// Was `NativeMediaRead` (`target()`, `source()`, stamps, expiry,
/// `permits_subscriptions()`).
#[derive(Clone)]
pub struct NativeMedia {
    pub target: ConnectionProjection,
    pub source: Option<ConnectionProjection>,
    /// Was the opaque `NativeMediaSnapshotStamp`: an owner lease.
    pub snapshot_stamp: Option<Lease>,
    /// Was `NativeMediaSnapshotEpoch` (checked with `.current()`): an owner
    /// lease.
    pub packet_epoch: Option<Lease>,
    pub permits_subscriptions: bool,
    pub expires_at: i64,
}

/// Was `NativeReplacementSourceRead`: the source is a native connection or
/// a telephone leg.
#[derive(Clone)]
pub enum SourceMedia {
    Native(Box<NativeMedia>),
    /// Published SIP projection in the live Session. Carries no signed
    /// native offer and no authority to publish or subscribe.
    Installed(Box<NativeMedia>),
    Telephone(Box<TelephoneMedia>),
}

/// Was `NativeReplacementPreparationRead`.
#[derive(Clone)]
pub struct Preparation {
    pub context: ReplaceContext,
    pub caller: SessionProjection,
    pub source: SourceMedia,
    /// The source session (was `source().session()`).
    pub source_session: SessionProjection,
    /// Was `source().accepted_capabilities()`.
    pub accepted_capabilities: serde_json::Value,
    pub retained: NativeMedia,
    pub expires_at: i64,
}

/// Was `NativeReplacementAllocationRead`.
#[derive(Clone)]
pub struct Allocation {
    pub source: Arc<Preparation>,
    pub target: SessionProjection,
    /// Was `target_intent()`: the offer intent document, if valid.
    pub target_intent: Option<serde_json::Value>,
}

/// Was `NativeReplacementStartRead` and `NativeReplacementMediaRead`
/// (identical shape: source preparation plus target connection).
#[derive(Clone)]
pub struct TargetMedia {
    pub source: Arc<Preparation>,
    pub target: ConnectionProjection,
    pub expires_at: i64,
}

/// Was `NativeReplacementSceneRead`.
#[derive(Clone)]
pub struct Scene {
    pub media: Arc<TargetMedia>,
    /// Was `existing(target, source)`: existing native media by
    /// `(target connection, source connection)`.
    pub existing: BTreeMap<(String, Option<String>), NativeMedia>,
    /// Was `has_current_source(id)`.
    pub current_sources: BTreeSet<String>,
    /// Was `permits_receive(target, source)`.
    pub receive: BTreeSet<(String, String)>,
    pub supports_native_quic_established_cut: bool,
    pub expires_at: i64,
}

impl Scene {
    pub fn existing(&self, target: &str, source: Option<&str>) -> Option<&NativeMedia> {
        self.existing
            .get(&(target.to_owned(), source.map(str::to_owned)))
    }
    pub fn has_current_source(&self, id: &str) -> bool {
        self.current_sources.contains(id)
    }
    pub fn permits_receive(&self, target: &str, source: &str) -> bool {
        self.receive
            .contains(&(target.to_owned(), source.to_owned()))
    }
}

/// Was `NativeReplacementMediaOrigin` (captured start provenance).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaOrigin {
    pub original: String,
    pub record_id: String,
    /// Owner revision the start was captured at.
    pub revision: u64,
}

/// Was `TelephoneAudioResources` (same fields).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelephoneAudio {
    pub candidate: String,
    pub generation: u64,
    pub call_id: String,
    pub stream_id: String,
    pub stream_local_id: u32,
    pub stream_generation: u64,
    pub stream_revision: u64,
    pub codec: String,
    pub clock_rate_hz: u32,
    pub channels: u8,
    pub fmtp: Option<String>,
    pub payload_type: u8,
    pub prepared_muted: bool,
    pub media_ready: bool,
}

/// Was `TelephoneConnectionSnapshot` (same fields).
#[derive(Clone)]
pub struct TelephoneConnection {
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub identity_id: String,
    pub endpoint_id: String,
    pub device_id: String,
    pub generation: u64,
    pub source_connection_id: String,
    pub source_generation: u64,
    pub route_credential_id: String,
    pub route_owner_id: String,
    pub route_reference: String,
    pub destination: String,
    pub endpoint_address: String,
    pub role: String,
    pub media: TelephoneAudio,
    pub expected_movement: serde_json::Value,
    pub recipients: Vec<String>,
}

/// The route actor of a telephone leg (was `route_actor() -> &Actor`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteActor {
    pub credential_id: String,
    pub identity_id: String,
    pub scopes: Vec<String>,
    pub expires_at: i64,
}

/// Was `TelephoneMediaRead`.
#[derive(Clone)]
pub struct TelephoneMedia {
    pub snapshot: TelephoneConnection,
    pub route_actor: RouteActor,
    pub member: MemberView,
    pub session: SessionView,
    pub conversation_revision: u64,
    pub role: String,
    pub accepted_capabilities: serde_json::Value,
    pub expires_at: i64,
}

/// Was `TelephoneReplacementMediaOrigin` (the submitted replacement).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelephoneOrigin {
    pub original: String,
    pub record_id: String,
    pub call_id: String,
}

/// Was `TelephoneReplacementMediaRead`.
#[derive(Clone)]
pub struct TelephoneReplacement {
    pub source: Arc<Preparation>,
    pub route_actor: RouteActor,
    pub target_member: MemberView,
    /// Was `destination()` (Err -> None).
    pub destination: Option<String>,
    pub call_id: String,
    /// Was `candidate()` (Err -> None).
    pub candidate: Option<String>,
    /// Was `generation()` (Err -> None).
    pub generation: Option<u64>,
    /// Was `allows_audio(codec)`: the codecs the leg allows.
    pub audio_codecs: BTreeSet<String>,
    pub expires_at: i64,
}

impl TelephoneReplacement {
    pub fn allows_audio(&self, codec: &str) -> bool {
        self.audio_codecs.contains(codec)
    }
}

/// Was `TelephoneReplacementSceneRead`.
#[derive(Clone)]
pub struct TelephoneScene {
    pub media: Arc<TelephoneReplacement>,
    pub audio: TelephoneAudio,
    /// Native media origins of the scene (was `sources`), by connection.
    pub sources: Vec<String>,
    /// Was `existing(target, source)`.
    pub existing: BTreeMap<(String, Option<String>), NativeMedia>,
    /// Was `permits_pair(target, source)`.
    pub pairs: BTreeSet<(String, String)>,
    pub expires_at: i64,
}

impl TelephoneScene {
    pub fn existing(&self, target: &str, source: Option<&str>) -> Option<&NativeMedia> {
        self.existing
            .get(&(target.to_owned(), source.map(str::to_owned)))
    }
    pub fn permits_pair(&self, target: &str, source: &str) -> bool {
        self.pairs.contains(&(target.to_owned(), source.to_owned()))
    }
}

/// The submitter's credential as the owner's credential binding holds it
/// (was `Store::revalidate`). Freshness at the switch is `FreshAuthority`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveCredential {
    pub credential_id: String,
    pub identity_id: String,
    pub tenant_id: String,
    pub scopes: Vec<String>,
    pub expires_at: i64,
}

/// A telephone route the transfer may use (ruling 1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveRoute {
    pub route_ref: String,
    /// Scopes of the credential that owns the route.
    pub credential_scopes: Vec<String>,
    pub target_secret_ref: Option<String>,
    /// The route credential (was `Store::revalidate(&route.credential_id)`).
    pub credential_id: String,
    /// The credential's subject: must be the target's route owner.
    pub identity_id: String,
    /// Identities this credential may reach as recipients (was
    /// `permits_recipient`).
    pub recipients: BTreeSet<String>,
    /// The credential's expiry, Unix seconds.
    pub expires_at: i64,
    /// The route policy's SIP authority (`sip:{address}@{authority}`).
    pub sip_authority: String,
}

impl LiveRoute {
    /// Ruling 1: unchanged authorization of a telephone transfer.
    pub fn authorizes_transfer(&self) -> bool {
        self.credential_scopes.iter().any(|s| s == "sip_dial")
            && self.target_secret_ref.as_deref() == Some(self.route_ref.as_str())
    }

    /// [`authorizes_transfer`](Self::authorizes_transfer) while the route
    /// credential has not expired at `now` (Unix seconds).
    pub fn authorizes_transfer_at(&self, now: i64) -> bool {
        self.authorizes_transfer() && self.expires_at > now
    }

    /// Whether this route credential may reach `identity` as a recipient
    /// (`*` reaches every identity, as the credential scope says).
    pub fn permits_recipient(&self, identity: &str) -> bool {
        self.recipients.contains(identity) || self.recipients.contains("*")
    }

    /// The SIP URI this route dials for the target
    /// ([`ReplaceContext::target_address`]).
    pub fn destination(&self, target_address: &str) -> String {
        format!("sip:{}@{}", target_address, self.sip_authority)
    }
}

/// The three scene reads of the continuation (plain, write custody, commit
/// custody).
#[derive(Clone, Default)]
pub struct SceneReads {
    pub plain: Option<Arc<Scene>>,
    pub write: Option<Arc<Scene>>,
    pub commit: Option<Arc<Scene>>,
}

/// The three values `ReadyGate` needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyInputs {
    pub source_generation: u64,
    pub target_generation: u64,
    pub offer: serde_json::Value,
}

/// Everything the media path reads, as one owner-filled snapshot.
///
/// Every field is a connect-media, connect-protocol or session-runtime
/// value. This crate cannot name a Store type at all (connect-store is not
/// a dependency), so neither the snapshot nor its constructors can hold one:
///
/// ```compile_fail
/// // connect-store is not a dependency of connect-media.
/// let _ = std::any::type_name::<connect_store::NativeReplacementContext>();
/// ```
///
/// Outside this crate the only constructor is [`ReplaceLive::assemble`],
/// from an [`OwnerSnapshot`]. There is no `Default`:
///
/// ```compile_fail
/// let _ = connect_media::replace::ReplaceLive::default();
/// ```
///
/// and no struct literal, not even one that updates an assembled snapshot:
///
/// ```compile_fail
/// use connect_media::replace::{OwnerSnapshot, ReplaceLive};
/// let live = ReplaceLive::assemble(OwnerSnapshot::default());
/// let _ = ReplaceLive { original: "op".into(), ..live };
/// ```
///
/// ```
/// use connect_media::replace::{OwnerSnapshot, ReplaceLive};
/// let live = ReplaceLive::assemble(OwnerSnapshot {
///     original: "op".into(),
///     ..OwnerSnapshot::default()
/// });
/// assert_eq!(live.original, "op");
/// assert!(live.context.is_none());
/// ```
#[derive(Clone)]
#[cfg_attr(test, derive(Default))]
pub struct ReplaceLive {
    /// The replace's original operation ID.
    pub original: String,
    /// Owner revision of this replace when the snapshot was taken.
    pub revision: u64,
    /// Lease generations at snapshot time.
    pub leases: BTreeMap<(LeaseKind, String), u64>,
    /// Was `native_replacement_preflight_unstarted`.
    pub preflight_unstarted: bool,
    pub origin: Option<ReplaceOrigin>,
    pub context: Option<ReplaceContext>,
    pub candidate: Option<Candidate>,
    pub credential: Option<LiveCredential>,
    pub preparation: Option<Arc<Preparation>>,
    pub scene: SceneReads,
    /// Was `try_native_replacement_media_read` / `_receiver_epoch_read`.
    pub media: Option<Arc<TargetMedia>>,
    pub receiver_epoch: Option<u64>,
    pub allocation: Option<Arc<Allocation>>,
    pub start: Option<Arc<TargetMedia>>,
    pub media_origin: Option<MediaOrigin>,
    pub ready: Option<ReadyInputs>,
    pub telephone_scene: Option<Arc<TelephoneScene>>,
    pub telephone_origin: Option<TelephoneOrigin>,
    pub telephone_replacement: Option<Arc<TelephoneReplacement>>,
    pub telephone_media: Option<Arc<TelephoneMedia>>,
    pub route: Option<LiveRoute>,
    /// The moving participant's membership as the owner holds it now, not
    /// as it was at admission ([`ReplaceContext::membership_epoch`]).
    pub membership: Option<CurrentMembership>,
    /// Private: built only by [`ReplaceLive::assemble`] outside this crate.
    pub(crate) sealed: (),
}

/// The target side the owner holds once a signed target allocated
/// (connect-service E-b): preparation, allocation, start and readiness
/// inputs, all connect-media values.
#[derive(Clone)]
pub struct TargetSide {
    pub preparation: Arc<Preparation>,
    pub allocation: Arc<Allocation>,
    pub start: Option<Arc<TargetMedia>>,
    pub ready: ReadyInputs,
}

/// Everything the owner hands [`ReplaceLive::assemble`]: owner memory and
/// connect-media values only. The context is derived here from the owner's
/// scope and the bound target ([`ReplaceContext::of`]), never supplied.
#[derive(Clone, Default)]
pub struct OwnerSnapshot {
    pub original: String,
    pub revision: u64,
    pub leases: BTreeMap<(LeaseKind, String), u64>,
    pub origin: Option<ReplaceOrigin>,
    pub credential: Option<LiveCredential>,
    pub scope: Option<OwnerScope>,
    pub target: Option<TargetEndpoint>,
    pub membership: Option<CurrentMembership>,
    pub route: Option<LiveRoute>,
    pub target_side: Option<TargetSide>,
}

/// The participant's current membership (was `current_member` plus
/// `binding.require_current(member, presence)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurrentMembership {
    pub participant_id: String,
    pub membership_epoch: u64,
    /// The Session role the participant holds now, for example
    /// `observer`: the owner's membership state, never the request and
    /// never whether the device is attached.
    pub role: String,
    /// The incumbent attachment is still active (the appearance is current).
    pub present: bool,
    /// Still a current member of the conversation.
    pub current: bool,
}

impl ReplaceLive {
    /// The snapshot from what the owner holds: the one constructor outside
    /// this crate.
    pub fn assemble(owner: OwnerSnapshot) -> Self {
        let context = owner
            .scope
            .as_ref()
            .zip(owner.target.as_ref())
            .map(|(scope, target)| ReplaceContext::of(scope, target));
        let side = owner.target_side;
        Self {
            original: owner.original,
            revision: owner.revision,
            leases: owner.leases,
            preflight_unstarted: false,
            origin: owner.origin,
            context,
            candidate: None,
            credential: owner.credential,
            preparation: side.as_ref().map(|s| s.preparation.clone()),
            scene: SceneReads::default(),
            media: None,
            receiver_epoch: None,
            allocation: side.as_ref().map(|s| s.allocation.clone()),
            start: side.as_ref().and_then(|s| s.start.clone()),
            media_origin: None,
            ready: side.map(|s| s.ready),
            telephone_scene: None,
            telephone_origin: None,
            telephone_replacement: None,
            telephone_media: None,
            route: owner.route,
            membership: owner.membership,
            sealed: (),
        }
    }

    /// The participant's membership if it is still current at `epoch`:
    /// Missing when the owner has not filled it, Forbidden when the
    /// participant left, is another participant, or its epoch moved.
    pub fn current_member(
        &self,
        participant: &str,
        epoch: u64,
    ) -> Result<&CurrentMembership, LiveRefusal> {
        let m = Self::need(&self.membership, "membership")?;
        if !m.current || m.participant_id != participant || m.membership_epoch != epoch {
            return Err(LiveRefusal::Forbidden);
        }
        Ok(m)
    }

    /// Whether an owner-issued lease is still current in this snapshot.
    pub fn current(&self, lease: &Lease) -> bool {
        lease.original == self.original
            && self
                .leases
                .get(&(lease.kind, lease.original.clone()))
                .is_some_and(|g| *g == lease.generation)
    }

    /// A required field, or [`LiveRefusal::Missing`].
    pub fn need<'a, T>(value: &'a Option<T>, field: &'static str) -> Result<&'a T, LiveRefusal> {
        value.as_ref().ok_or(LiveRefusal::Missing(field))
    }
}

/// Why the media path refused to act on a snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveRefusal {
    /// The owner has not filled this field (phase not reached).
    Missing(&'static str),
    /// A lease or revision in the snapshot is no longer current.
    Stale,
    /// Another move holds the replace (was the SQL guard retry loop).
    Busy,
    /// Authorization does not hold.
    Forbidden,
    /// The replace's deadline has passed; the failure is reported as `expired`.
    Expired,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_telephone_transfer_needs_sip_dial_and_the_matching_secret_ref() {
        let route = LiveRoute {
            route_ref: "route-1".into(),
            credential_scopes: vec!["sip_dial".into()],
            target_secret_ref: Some("route-1".into()),
            credential_id: "route-credential".into(),
            identity_id: "carol".into(),
            recipients: BTreeSet::from(["alice".to_owned()]),
            expires_at: 100,
            sip_authority: "pbx.example".into(),
        };
        assert!(route.authorizes_transfer());
        assert!(route.authorizes_transfer_at(99));
        assert!(!route.authorizes_transfer_at(100), "expired at its expiry");
        assert!(route.permits_recipient("alice"));
        assert!(!route.permits_recipient("mallory"));
        let everyone = LiveRoute {
            recipients: BTreeSet::from(["*".to_owned()]),
            ..route.clone()
        };
        assert!(everyone.permits_recipient("mallory"));
        assert_eq!(route.destination("1001"), "sip:1001@pbx.example");
        let no_scope = LiveRoute {
            credential_scopes: vec!["messaging".into()],
            ..route.clone()
        };
        assert!(!no_scope.authorizes_transfer());
        let other_ref = LiveRoute {
            target_secret_ref: Some("route-2".into()),
            ..route
        };
        assert!(!other_ref.authorizes_transfer());
    }

    #[test]
    fn membership_refuses_unless_the_same_participant_is_current_at_the_epoch() {
        let mut live = ReplaceLive::default();
        assert_eq!(
            live.current_member("alice", 2).err(),
            Some(LiveRefusal::Missing("membership"))
        );
        let member = CurrentMembership {
            participant_id: "alice".into(),
            membership_epoch: 2,
            role: "speaker".into(),
            present: true,
            current: true,
        };
        live.membership = Some(member.clone());
        assert_eq!(live.current_member("alice", 2), Ok(&member));
        assert_eq!(
            live.current_member("alice", 3).err(),
            Some(LiveRefusal::Forbidden)
        );
        assert_eq!(
            live.current_member("bob", 2).err(),
            Some(LiveRefusal::Forbidden)
        );
        live.membership = Some(CurrentMembership {
            current: false,
            ..member
        });
        assert_eq!(
            live.current_member("alice", 2).err(),
            Some(LiveRefusal::Forbidden)
        );
    }

    #[test]
    fn a_missing_field_refuses_and_never_defaults() {
        let live = ReplaceLive::default();
        assert_eq!(
            ReplaceLive::need(&live.context, "context").err(),
            Some(LiveRefusal::Missing("context"))
        );
    }
}
