//! connect-service's side of the replace media interface
//! (`connect-media`, module `replace`): it fills [`ReplaceLive`] and implements
//! [`ParticipantControl`] over rvoip. Nothing else of the media path lives in
//! connect-service once C1–C4 land.
//!
//! Events: the adapter turns rvoip callbacks (track readiness, role
//! change, cut result, target loss) into `connect_media::replace::OwnerEvent`s
//! and delivers them through `OwnerEvents`; it never polls the Store or
//! rvoip on a timer.
//!
//! Transition only: until the owner holds these values itself, the
//! functions below convert today's Store reads into the crate's plain value
//! types. Each goes when its Store read goes (with the old tables). Keyed
//! scene lookups (`existing`, `has_current_source`, `permits_receive`,
//! `permits_pair`) are asked for the keys the caller already holds, because
//! the Store keeps those maps private.
use connect_media::replace::live::{
    Allocation, Candidate, ConnectionProjection, LiveCredential, NativeMedia, Preparation,
    ReplaceContext, ReplaceOrigin, RouteActor, Scene, SessionProjection, SourceMedia, TargetMedia,
    TelephoneAudio, TelephoneConnection, TelephoneMedia, TelephoneReplacement, TelephoneScene,
};
use connect_media::replace::{
    Confirmation, ControlError, LiveRefusal, ParticipantControl, Plan, Revisions,
};
use connect_session_runtime::CutPlan;
use connect_store as store;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) fn context(c: &store::NativeReplacementContext) -> ReplaceContext {
    ReplaceContext {
        operation_record_id: c.operation_record_id.clone(),
        conversation_id: c.conversation_id.clone(),
        session_id: c.session_id.clone(),
        participant_id: c.participant_id.clone(),
        identity_id: c.identity_id.clone(),
        membership_epoch: c.membership_epoch,
        role: c.role.clone(),
        source_connection_id: c.source_connection_id.clone(),
        source_runtime_connection_id: c.source_runtime_connection_id.clone(),
        source_generation: c.source_generation,
        retained_connection_id: c.retained_connection_id.clone(),
        retained_runtime_connection_id: c.retained_runtime_connection_id.clone(),
        retained_generation: c.retained_generation,
        candidate_connection_id: c.candidate_connection_id.clone(),
        target_endpoint_id: c.target_endpoint_id.clone(),
        target_endpoint_revision: c.target_endpoint_revision,
        target_device_id: c.target_device_id.clone(),
        target_device_kind: c.target_device_kind.clone(),
        target_device_platform: c.target_device_platform.clone(),
        target_transport: c.target_transport.clone(),
        target_address: c.target_address.clone(),
        target_capabilities: c.target_capabilities.clone(),
        target_secret_ref: c.target_secret_ref.clone(),
        target_route_owner_id: c.target_route_owner_id.clone(),
    }
}

/// The origin; credential and digest are the submitter's, which the service
/// holds from admission.
pub(crate) fn origin(
    o: &store::NativeReplacementOrigin,
    credential: &str,
    digest: &str,
) -> ReplaceOrigin {
    ReplaceOrigin {
        record_id: o.record_id().to_owned(),
        request: o.request().clone(),
        credential: credential.to_owned(),
        digest: digest.to_owned(),
    }
}

pub(crate) fn candidate(c: &store::NativeReplacementCandidate) -> Candidate {
    Candidate {
        connection_id: c.connection_id().to_owned(),
        runtime_connection_id: c.runtime_connection_id().to_owned(),
        generation: c.generation(),
        expires_at: c.expires_at(),
    }
}

pub(crate) fn session(p: &store::PeerSessionProjection) -> SessionProjection {
    SessionProjection {
        session: p.session.clone(),
        actor: p.actor.clone(),
        conversation_revision: p.conversation_revision,
        present: p.present,
    }
}

pub(crate) fn connection(p: &store::PeerConnectionProjection) -> ConnectionProjection {
    ConnectionProjection {
        session: session(&p.session),
        connection: p.connection.clone(),
        runtime_connection_id: p.runtime_connection_id.clone(),
        device_id: p.device_id.clone(),
        endpoint_address: p.endpoint_address.clone(),
        endpoint_transport: p.endpoint_transport.clone(),
        endpoint_capabilities: p.endpoint_capabilities.clone(),
        accepted_capabilities: p.accepted_capabilities.clone(),
        presence_role: p.presence_role.clone(),
        offer: p.offer.clone(),
        private_consultation: p.private_consultation.clone(),
        handoff_preparation: p.handoff_preparation,
        publication_suspended: p.publication_suspended,
    }
}

/// Native media; snapshot stamps and packet epochs become owner leases,
/// which the owner issues (none during the transition conversion).
pub(crate) fn native(m: &store::NativeMediaRead) -> NativeMedia {
    NativeMedia {
        target: connection(m.target()),
        source: m.source().map(connection),
        snapshot_stamp: None,
        packet_epoch: None,
        permits_subscriptions: m.permits_subscriptions(),
        expires_at: m.expires_at(),
    }
}

pub(crate) fn route_actor(a: &store::Actor) -> RouteActor {
    RouteActor {
        credential_id: a.credential_id.clone(),
        identity_id: a.identity_id.clone(),
        scopes: a.scope.operations.clone(),
        expires_at: a.expires_at,
    }
}

pub(crate) fn credential(a: &store::Actor, tenant_id: &str) -> LiveCredential {
    LiveCredential {
        credential_id: a.credential_id.clone(),
        identity_id: a.identity_id.clone(),
        tenant_id: tenant_id.to_owned(),
        scopes: a.scope.operations.clone(),
        expires_at: a.expires_at,
    }
}

pub(crate) fn audio(a: &store::TelephoneAudioResources) -> TelephoneAudio {
    TelephoneAudio {
        candidate: a.candidate.clone(),
        generation: a.generation,
        call_id: a.call_id.clone(),
        stream_id: a.stream_id.clone(),
        stream_local_id: a.stream_local_id,
        stream_generation: a.stream_generation,
        stream_revision: a.stream_revision,
        codec: a.codec.clone(),
        clock_rate_hz: a.clock_rate_hz,
        channels: a.channels,
        fmtp: a.fmtp.clone(),
        payload_type: a.payload_type,
        prepared_muted: a.prepared_muted,
        media_ready: a.media_ready,
    }
}

pub(crate) fn telephone_connection(s: &store::TelephoneConnectionSnapshot) -> TelephoneConnection {
    TelephoneConnection {
        connection_id: s.connection_id.clone(),
        runtime_connection_id: s.runtime_connection_id.clone(),
        conversation_id: s.conversation_id.clone(),
        session_id: s.session_id.clone(),
        participant_id: s.participant_id.clone(),
        membership_epoch: s.membership_epoch,
        identity_id: s.identity_id.clone(),
        endpoint_id: s.endpoint_id.clone(),
        device_id: s.device_id.clone(),
        generation: s.generation,
        source_connection_id: s.source_connection_id.clone(),
        source_generation: s.source_generation,
        route_credential_id: s.route_credential_id.clone(),
        route_owner_id: s.route_owner_id.clone(),
        route_reference: s.route_reference.clone(),
        destination: s.destination.clone(),
        endpoint_address: s.endpoint_address.clone(),
        role: s.role.clone(),
        media: audio(&s.media),
        expected_movement: s.expected_movement.clone(),
        recipients: s.recipients.clone(),
    }
}

pub(crate) fn telephone_media(m: &store::TelephoneMediaRead) -> TelephoneMedia {
    TelephoneMedia {
        snapshot: telephone_connection(m.snapshot()),
        route_actor: route_actor(m.route_actor()),
        member: m.member().clone(),
        session: m.session().clone(),
        conversation_revision: m.conversation_revision(),
        role: m.role().to_owned(),
        accepted_capabilities: m.accepted_capabilities().clone(),
        expires_at: m.expires_at(),
    }
}

pub(crate) fn preparation(p: &store::NativeReplacementPreparationRead) -> Preparation {
    let source = p.source();
    let media = match (source.native(), source.telephone()) {
        (Some(native_read), _) => SourceMedia::Native(Box::new(native(native_read))),
        (None, Some(telephone)) => SourceMedia::Telephone(Box::new(telephone_media(telephone))),
        // A source read always has one of the two.
        (None, None) => SourceMedia::Native(Box::new(native(p.retained()))),
    };
    Preparation {
        context: context(p.context()),
        caller: session(p.caller()),
        source: media,
        source_session: session(source.session()),
        accepted_capabilities: source.accepted_capabilities().clone(),
        retained: native(p.retained()),
        expires_at: p.expires_at(),
    }
}

pub(crate) fn allocation(a: &store::NativeReplacementAllocationRead) -> Allocation {
    Allocation {
        source: Arc::new(preparation(a.source())),
        target: session(a.target()),
        target_intent: a
            .target_intent()
            .ok()
            .and_then(|intent| serde_json::to_value(intent).ok()),
    }
}

pub(crate) fn start(s: &store::NativeReplacementStartRead) -> TargetMedia {
    TargetMedia {
        source: Arc::new(preparation(s.source())),
        target: connection(s.target()),
        expires_at: s.expires_at(),
    }
}

pub(crate) fn target_media(m: &store::NativeReplacementMediaRead, expires_at: i64) -> TargetMedia {
    TargetMedia {
        source: Arc::new(preparation(m.source())),
        target: connection(m.target()),
        expires_at,
    }
}

/// The scene, asked for the `(target, source)` pairs and source IDs the
/// caller holds (its scene entries).
pub(crate) fn scene(
    read: &store::NativeReplacementSceneRead,
    pairs: &[(String, String)],
    sources: &[String],
) -> Scene {
    let mut existing = BTreeMap::new();
    let mut receive = BTreeSet::new();
    for (target, source) in pairs {
        for key in [Some(source.as_str()), None] {
            if let Some(m) = read.existing(target, key) {
                existing.insert((target.clone(), key.map(str::to_owned)), native(m));
            }
        }
        if read.permits_receive(target, source) {
            receive.insert((target.clone(), source.clone()));
        }
    }
    Scene {
        media: Arc::new(target_media(read.media(), read.expires_at())),
        existing,
        current_sources: sources
            .iter()
            .filter(|id| read.has_current_source(id))
            .cloned()
            .collect(),
        receive,
        supports_native_quic_established_cut: read.supports_native_quic_established_cut(),
        expires_at: read.expires_at(),
    }
}

/// Asked for the codecs the caller offers.
pub(crate) fn telephone_replacement(
    m: &store::TelephoneReplacementMediaRead,
    codecs: &[String],
) -> TelephoneReplacement {
    TelephoneReplacement {
        source: Arc::new(preparation(m.source())),
        route_actor: route_actor(m.route_actor()),
        target_member: m.target_member().clone(),
        destination: m.destination().ok(),
        call_id: m.call_id().to_owned(),
        candidate: m.candidate().ok().map(str::to_owned),
        generation: m.generation().ok(),
        audio_codecs: codecs
            .iter()
            .filter(|codec| m.allows_audio(codec))
            .cloned()
            .collect(),
        expires_at: m.expires_at(),
    }
}

/// The telephone scene, asked for the pairs and source IDs the caller holds.
pub(crate) fn telephone_scene(
    read: &store::TelephoneReplacementSceneRead,
    pairs: &[(String, String)],
    sources: &[String],
    codecs: &[String],
) -> TelephoneScene {
    let mut existing = BTreeMap::new();
    let mut permitted = BTreeSet::new();
    for (target, source) in pairs {
        for key in [Some(source.as_str()), None] {
            if let Some(m) = read.existing(target, key) {
                existing.insert((target.clone(), key.map(str::to_owned)), native(m));
            }
        }
        if read.permits_pair(target, source) {
            permitted.insert((target.clone(), source.clone()));
        }
    }
    TelephoneScene {
        media: Arc::new(telephone_replacement(read.media(), codecs)),
        audio: audio(read.audio()),
        sources: sources.to_vec(),
        existing,
        pairs: permitted,
        expires_at: read.expires_at(),
    }
}

/// [`ParticipantControl`] over rvoip participant control. Skeleton: C1–C4
/// route each method to the rvoip call their file makes today; until then
/// every call is refused, so nothing is sent.
pub(crate) struct RvoipParticipantControl;

impl ParticipantControl for RvoipParticipantControl {
    fn prepare(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn takeover(&self, _: &str, _: &CutPlan) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn discard(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn drain(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn retire(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn fence(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn attach(&self, _: &str, _: &str) -> Result<(), ControlError> {
        Err(ControlError::Refused("rvoip participant control"))
    }
    fn plan(&self, _: &str, _: &str) -> Result<Plan, LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn activate(&self, _: &str, _: &str, _: Plan) -> Result<Revisions, ControlError> {
        Err(ControlError::Refused("rvoip participant control"))
    }
    fn preroll(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn observe(&self, _: &str, _: &str) -> Result<Confirmation, ControlError> {
        Err(ControlError::Refused("rvoip participant control"))
    }
}

/// C2's `owner()` membership input, from the Session owner's membership in
/// the snapshot (`ReplaceLive::membership`, filled by the carriers from the
/// owner's permit and attachment) and the identity the registry projected.
/// Never built from a request or a command payload.
pub(crate) fn owner_member(
    live: &connect_media::replace::ReplaceLive,
    identity: &str,
) -> Option<connect_media::replace::media_path::CurrentMember> {
    let m = live.membership.as_ref()?;
    Some(connect_media::replace::media_path::CurrentMember {
        participant_id: m.participant_id.clone(),
        identity_id: identity.to_owned(),
        membership_epoch: m.membership_epoch,
        active: m.current,
        present: m.presence == "present",
    })
}

/// C3's `begin_allocation` membership input (`TargetOffer::member`), from
/// the same owner-held membership. `kind` is the signing identity's kind as
/// its credential binding states it.
pub(crate) fn target_member(
    live: &connect_media::replace::ReplaceLive,
    identity: &str,
    conversation: &str,
    kind: connect_protocol::provisioning::IdentityKind,
) -> Option<connect_protocol::membership::MemberView> {
    let m = live.membership.as_ref()?;
    Some(connect_protocol::membership::MemberView {
        participant_id: m.participant_id.clone(),
        conversation_id: conversation.to_owned(),
        identity_id: identity.to_owned(),
        kind,
        role: m.presence.clone(),
        membership_epoch: m.membership_epoch,
        active: m.current,
        removal_reason: None,
    })
}
