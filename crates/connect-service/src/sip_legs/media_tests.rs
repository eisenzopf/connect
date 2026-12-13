//! Counter-tests for the runtime leg media policy: every refusal comes from
//! the Session gate or the leg's liveness, never from a storage read.
use super::*;
use crate::sip_legs::tests::{authority, harness, invitation, key, next};
use crate::sip_legs::{DurableOutcome, Report};
use connect_session_runtime::{Permit, Runtime, SlotRef};
use rvoip_core::identity::{AuthenticationMethod, IdentityAssurance};
use rvoip_core::ids::{DeviceId, EndpointId, IdentityId, ParticipantId, StreamId};
use rvoip_core::participant::{ParticipantKind, ParticipantRole};
use rvoip_core::participant_transitions::ParticipantMutation;
use rvoip_core::relationships::{
    ConnectionBinding, EndpointBinding, IdentityBinding, Membership, SessionAppearance,
};
use rvoip_core::staged_streams::MediaSource;
use rvoip_core::stream_lifecycle::{EndpointMediaCapabilities, MediaCapability, MediaFormat};
use tokio_util::sync::CancellationToken;

const PHONE: &str = "callee";
const ATTACHMENT: &str = "conn-a";
const CORE: &str = "core-a";
const OTHER: &str = "conn-colleague";

fn principal() -> AuthenticatedPrincipal {
    AuthenticatedPrincipal {
        subject: "idn-phone".into(),
        tenant: Some("tnt_default".into()),
        issuer: Some("fixture".into()),
        scopes: vec![],
        expires_at: Some(chrono::Utc::now() + chrono::Duration::minutes(5)),
        method: AuthenticationMethod::Bearer,
        assurance: IdentityAssurance::Anonymous,
    }
}

/// The member facts admission hands the leg once, at placement.
fn facts(principal: &AuthenticatedPrincipal) -> LegFacts {
    let now = chrono::Utc::now();
    let conversation = ConversationId::from_string("cnv-1");
    let session = SessionId::from_string("s1");
    let connection = ConnectionId::from_string(CORE);
    let identity =
        IdentityBinding::from_authenticated(principal, IdentityId::from_string("idn-phone"), now)
            .unwrap();
    let member = Membership::admit(
        identity.clone(),
        conversation.clone(),
        ParticipantId::from_string(PHONE),
        ParticipantKind::External,
        ParticipantRole::Agent,
    )
    .unwrap();
    let presence = SessionAppearance::admit(&member, session.clone(), None).unwrap();
    let mut endpoint = EndpointBinding::provision(
        identity.clone(),
        EndpointId::from_string("phone"),
        DeviceId::from_string("dev-phone"),
        Transport::Sip,
        "tel:+14155550123".into(),
    )
    .unwrap();
    endpoint
        .verify(&identity, "fixture-resource-proof".into(), now)
        .unwrap();
    let binding =
        ConnectionBinding::prepare(&member, &presence, &endpoint, connection.clone()).unwrap();
    let capability = MediaCapability {
        medium: Medium::Audio,
        formats: vec![MediaFormat::Encoded {
            name: "pcmu".into(),
            clock_rate_hz: 8000,
            channels: 1,
            fmtp: None,
        }],
    };
    let caps = EndpointMediaCapabilities {
        send: vec![capability.clone()],
        receive: vec![capability],
        max_streams: 1,
        renegotiation: false,
    };
    LegFacts {
        conversation,
        session,
        connection,
        attachment: connect_session_runtime::ConnectionId::new(ATTACHMENT).unwrap(),
        principal: principal.clone(),
        operation: "op-invite".into(),
        owner: MediaOwner {
            actor: member.clone(),
            member,
            presence,
            endpoint,
            connection: binding,
            may_control: true,
            send_media: BTreeSet::from([Medium::Audio]),
            receive_media: BTreeSet::from([Medium::Audio]),
            local: caps.clone(),
            remote: caps,
            may_route_source: false,
        },
    }
}

/// A runtime Session with the phone and a colleague attached under `permit`.
fn gate(permit: Permit) -> (Runtime, SlotRef, Arc<RouteView>) {
    let runtime = Runtime::new(1, 16);
    let slot = runtime.open(key("s1")).unwrap();
    let phone = connect_session_runtime::ParticipantId::new(PHONE).unwrap();
    let colleague = connect_session_runtime::ParticipantId::new("colleague").unwrap();
    runtime
        .turn(slot, 0, |s| {
            s.permit_for_test(&phone, Some(permit));
            s.permit_for_test(
                &colleague,
                Some(Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
            s.attach(
                connect_session_runtime::ConnectionId::new(ATTACHMENT).unwrap(),
                phone,
            )
            .unwrap();
            s.attach(
                connect_session_runtime::ConnectionId::new(OTHER).unwrap(),
                colleague,
            )
            .unwrap();
        })
        .unwrap();
    let view = runtime.read(slot, |s| s.route_view()).unwrap();
    (runtime, slot, view)
}

const BOTH: Permit = Permit {
    epoch: 1,
    may_send: true,
    may_receive: true,
};

fn live() -> Arc<LegLive> {
    let live = Arc::new(LegLive::default());
    live.answered();
    live
}

fn source(f: &LegFacts) -> MediaSource {
    MediaSource {
        conversation: f.conversation.clone(),
        session: f.session.clone(),
        connection: ConnectionId::from_string(OTHER),
        participant: ParticipantId::from_string("colleague"),
        membership_epoch: 1,
        connection_generation: 1,
        logical_id: StreamId::from_string("audio"),
        transport_id: StreamId::from_string("audio"),
        stream_generation: 1,
    }
}

fn participant_source(f: &LegFacts, p: &AuthenticatedPrincipal) -> MediaParticipantSource {
    MediaParticipantSource {
        conversation: f.conversation.clone(),
        session: f.session.clone(),
        connection: ConnectionId::from_string(OTHER),
        participant: ParticipantId::from_string("colleague"),
        membership_epoch: 1,
        identity: IdentityId::from_string("idn-colleague"),
        medium: Medium::Audio,
        principal: Arc::new(p.clone()),
    }
}

/// Uplink (`Publish`) and downlink (`Receive`) admission for the leg now.
fn admits(policy: &RuntimeLegPolicy, f: &LegFacts, p: &AuthenticatedPrincipal) -> (bool, bool) {
    let src = source(f);
    let scope = |purpose| MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &f.connection,
        principal: p,
        purpose,
    };
    let up = policy.current(&scope(MediaPurpose::Publish)).is_ok();
    let down = policy
        .current(&scope(MediaPurpose::Receive { source: &src }))
        .is_ok();
    // Every per-packet entry point gives the same answer.
    let ctx = ();
    for purpose in [
        MediaPurpose::Publish,
        MediaPurpose::Receive { source: &src },
    ] {
        let want = matches!(purpose, MediaPurpose::Publish) && up
            || matches!(purpose, MediaPurpose::Receive { .. }) && down;
        let s = scope(purpose);
        assert_eq!(policy.current_queued(&s).is_ok(), want);
        assert_eq!(policy.current_original_ingress(&s).is_ok(), want);
        assert_eq!(policy.current_packet(&s, &ctx).is_ok(), want);
        assert_eq!(
            policy
                .current_established_packet(&s)
                .is_some_and(|r| r.is_ok()),
            want
        );
    }
    (up, down)
}

fn epochs(
    policy: &RuntimeLegPolicy,
    f: &LegFacts,
    p: &AuthenticatedPrincipal,
) -> (Arc<dyn PacketEpoch>, Arc<dyn PacketEpoch>) {
    let src = source(f);
    let scope = |purpose| MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &f.connection,
        principal: p,
        purpose,
    };
    let up = policy.current(&scope(MediaPurpose::Publish)).unwrap();
    let down = policy
        .current(&scope(MediaPurpose::Receive { source: &src }))
        .unwrap();
    (up.packet_epoch().unwrap(), down.packet_epoch().unwrap())
}

#[test]
fn a_revoked_permit_stops_media_within_the_revoking_turn() {
    let p = principal();
    let f = facts(&p);
    let (runtime, slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    assert_eq!(admits(&policy, &f, &p), (true, true));
    let (up, down) = epochs(&policy, &f, &p);
    assert!(up.current() && down.current());

    // The membership owner revokes the phone's permit: one turn.
    let phone = connect_session_runtime::ParticipantId::new(PHONE).unwrap();
    runtime
        .turn(slot, 1, |s| s.permit_for_test(&phone, None))
        .unwrap();
    // No other turn, no store: queued packets and new checks both stop.
    assert!(!up.current(), "queued uplink packets are fenced");
    assert!(!down.current(), "queued downlink packets are fenced");
    assert_eq!(admits(&policy, &f, &p), (false, false));
    let ctl = policy.control();
    assert!(ctl
        .current(&participant_scope(&f, &p, &mutation(&f)))
        .is_err());
}

#[test]
fn a_credential_fence_stops_media() {
    let p = principal();
    let f = facts(&p);
    let (runtime, slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    let (up, down) = epochs(&policy, &f, &p);
    runtime
        .turn(slot, 1, |s| s.fence_connection(&f.attachment))
        .unwrap();
    assert!(!up.current() && !down.current());
    assert_eq!(admits(&policy, &f, &p), (false, false));
}

#[tokio::test]
async fn a_dead_leg_stops_media() {
    let p = principal();
    let f = facts(&p);
    let (_runtime, _slot, view) = gate(BOTH);
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host
        .place(&session, invitation("a"), &authority())
        .unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    let liveness = h.host.liveness("a").expect("held leg");
    let policy = RuntimeLegPolicy::new(f.clone(), view, liveness);
    // Ringing: no media yet, whatever the gate says.
    assert_eq!(admits(&policy, &f, &p), (false, false));
    assert!(matches!(h.host.answered("a", "pcmu"), Report::Applied(_)));
    assert_eq!(admits(&policy, &f, &p), (true, true));
    let (up, down) = epochs(&policy, &f, &p);
    // The phone hangs up: the turn that ends the leg ends its media.
    assert!(matches!(h.host.remote_ended("a"), Report::Applied(_)));
    assert!(!up.current() && !down.current());
    assert_eq!(admits(&policy, &f, &p), (false, false));
    assert!(h.host.liveness("a").is_none(), "nothing outlives the leg");
    h.stop.cancel();
}

#[test]
fn a_send_only_permit_still_receives_nothing() {
    let p = principal();
    let f = facts(&p);
    let (_runtime, _slot, view) = gate(Permit {
        epoch: 1,
        may_send: true,
        may_receive: false,
    });
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    assert_eq!(admits(&policy, &f, &p), (true, false));
    // A pending participant receive is refused too.
    let scope = MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &f.connection,
        principal: &p,
        purpose: MediaPurpose::Control,
    };
    assert!(policy
        .current_participant_receive(&scope, &participant_source(&f, &p))
        .is_err());
    // A control lease carries no delivery to the phone.
    let lease = policy.current(&scope).unwrap();
    assert!(lease.authority().send_media.is_empty());
    assert_eq!(
        lease.authority().receive_media,
        BTreeSet::from([Medium::Audio])
    );
    let authority = policy
        .control()
        .current(&participant_scope(&f, &p, &mutation(&f)))
        .unwrap();
    assert!(authority.may_send_audio && !authority.may_receive_audio);
}

#[test]
fn a_full_permit_admits_participant_receive_and_control() {
    let p = principal();
    let f = facts(&p);
    let (_runtime, _slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    let scope = MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &f.connection,
        principal: &p,
        purpose: MediaPurpose::Control,
    };
    assert!(policy
        .current_participant_receive(&scope, &participant_source(&f, &p))
        .is_ok());
    let authority = policy
        .control()
        .current(&participant_scope(&f, &p, &mutation(&f)))
        .unwrap();
    assert!(authority.may_send_audio && authority.may_receive_audio);
}

#[test]
fn a_leg_never_attached_to_the_session_gets_no_media() {
    let p = principal();
    let mut f = facts(&p);
    // The table does not fence a connection it does not know; the policy
    // still refuses it, because it asks whether the leg may send or receive.
    f.attachment = connect_session_runtime::ConnectionId::new("conn-unattached").unwrap();
    let (_runtime, _slot, view) = gate(BOTH);
    let table = view.current();
    assert!(!table.fences_send(f.attachment.as_str()));
    assert!(!table.fences_receive(f.attachment.as_str()));
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    assert_eq!(admits(&policy, &f, &p), (false, false));
}

#[test]
fn another_connection_or_credential_is_refused() {
    let p = principal();
    let f = facts(&p);
    let (_runtime, _slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    let other = ConnectionId::from_string("core-other");
    let scope = MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &other,
        principal: &p,
        purpose: MediaPurpose::Publish,
    };
    assert!(policy.current(&scope).is_err());
    let mut stranger = p.clone();
    stranger.subject = "idn-stranger".into();
    let scope = MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &f.connection,
        principal: &stranger,
        purpose: MediaPurpose::Publish,
    };
    assert!(policy.current(&scope).is_err());
}

fn mutation(f: &LegFacts) -> ParticipantMutation {
    ParticipantMutation {
        operation_id: f.operation.clone(),
        correlation_id: f.operation.clone(),
        expected_revision: 0,
        participant: ParticipantId::from_string(PHONE),
        change: ParticipantChange::Admit {
            connection: f.connection.clone(),
            role_override: None,
        },
    }
}

fn participant_scope<'a>(
    f: &'a LegFacts,
    p: &'a AuthenticatedPrincipal,
    mutation: &'a ParticipantMutation,
) -> ParticipantScope<'a> {
    ParticipantScope {
        session: &f.session,
        conversation: &f.conversation,
        principal: p,
        mutation,
        connection_generation: None,
    }
}

#[tokio::test]
async fn the_leg_controls_only_its_own_initial_stream_while_permitted() {
    let p = principal();
    let f = facts(&p);
    let (runtime, slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view.clone(), live());
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let held = policy.invocation(CancellationToken::new(), deadline);
    let scope = MediaScope {
        conversation: &f.conversation,
        session: &f.session,
        connection: &f.connection,
        principal: &p,
        purpose: MediaPurpose::Control,
    };
    let desired = [RuntimeLegPolicy::desired()];
    let none = BTreeSet::new();
    let change = MediaControlIntent::Change {
        expected: 0,
        desired: &desired,
        replace: &none,
    };
    assert!(policy
        .current_control(&scope, &MediaControlIntent::Initialize, &held)
        .is_ok());
    assert!(policy.current_control(&scope, &change, &held).is_ok());
    // Another leg's invocation, or a later change, is refused.
    let other = RuntimeLegPolicy::new(f.clone(), view, live());
    let foreign = other.invocation(CancellationToken::new(), deadline);
    assert!(policy
        .current_control(&scope, &MediaControlIntent::Initialize, &foreign)
        .is_err());
    let later = MediaControlIntent::Change {
        expected: 1,
        desired: &desired,
        replace: &none,
    };
    assert!(policy.current_control(&scope, &later, &held).is_err());
    // A revoked permit refuses control in the revoking turn.
    let phone = connect_session_runtime::ParticipantId::new(PHONE).unwrap();
    runtime
        .turn(slot, 1, |s| s.permit_for_test(&phone, None))
        .unwrap();
    assert!(policy
        .current_control(&scope, &MediaControlIntent::Initialize, &held)
        .is_err());
}

/// Counter-test (round 9): a DTMF batch to a runtime leg whose credential
/// was revoked is refused. The runtime DTMF write asks `may_receive` before
/// any fence or IO; the revocation fence closes it, and the leg drops out
/// of the owner snapshot so a consult plan naming it is refused too.
#[test]
fn a_dtmf_write_to_a_revoked_runtime_leg_is_refused() {
    let p = principal();
    let f = facts(&p);
    let (runtime, slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    assert!(
        policy.may_receive(),
        "a live permitted leg may receive DTMF"
    );
    assert!(policy.in_owner_snapshot());
    runtime
        .turn(slot, 1, |s| s.fence_connection(&f.attachment))
        .unwrap();
    assert!(
        !policy.may_receive(),
        "the revoked leg refuses the DTMF write"
    );
    assert!(
        !policy.in_owner_snapshot(),
        "the revoked leg leaves the owner snapshot"
    );
    assert!(
        policy.controller().is_none(),
        "no controller was committed for it"
    );
}

fn audience(
    f: &LegFacts,
    sources: Option<Vec<&str>>,
) -> rvoip_core::staged_streams::audience::AudioAudienceRequest {
    use rvoip_core::staged_streams::audio_subscriptions::AudioSubscription;
    let mut receivers = std::collections::BTreeMap::new();
    if let Some(sources) = sources {
        receivers.insert(
            f.connection.clone(),
            sources
                .into_iter()
                .map(|s| AudioSubscription::Connection(ConnectionId::from_string(s)))
                .collect(),
        );
    }
    rvoip_core::staged_streams::audience::AudioAudienceRequest {
        operation_id: "opr-consult".into(),
        expected_revision: 1,
        private_connections: BTreeSet::new(),
        receivers,
        activate_muted: None,
    }
}

/// Counter-test (round 10): a private-audience change for a runtime leg is
/// decided by the runtime owner's audience; naming a non-member is refused.
#[test]
fn a_private_audience_change_naming_a_non_member_is_refused() {
    let p = principal();
    let f = facts(&p);
    let (_runtime, _slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    assert!(
        policy.audience_admits(&audience(&f, None)).is_ok(),
        "an untouched leg"
    );
    assert!(
        policy
            .audience_admits(&audience(&f, Some(vec![OTHER])))
            .is_ok(),
        "a current sender of the leg's Session"
    );
    assert!(
        policy
            .audience_admits(&audience(&f, Some(vec![OTHER, "conn-stranger"])))
            .is_err(),
        "a source outside the owner's audience is refused"
    );
    let mut private = audience(&f, None);
    private.private_connections.insert(f.connection.clone());
    assert!(
        policy.audience_admits(&private).is_err(),
        "never a private member"
    );
}

#[test]
fn an_audience_change_for_a_revoked_runtime_leg_is_refused() {
    let p = principal();
    let f = facts(&p);
    let (runtime, slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    runtime
        .turn(slot, 1, |s| s.fence_connection(&f.attachment))
        .unwrap();
    assert!(policy.audience_admits(&audience(&f, None)).is_err());
}

/// Counter-test (round 10): DTMF from a revoked runtime leg is not
/// delivered; the source side refuses before any route or Store work.
#[test]
fn dtmf_from_a_revoked_runtime_leg_is_not_delivered() {
    use crate::canonical_received_dtmf::runtime_sources::source_forwards;
    let p = principal();
    let f = facts(&p);
    let (runtime, slot, view) = gate(BOTH);
    let policy = RuntimeLegPolicy::new(f.clone(), view, live());
    assert!(
        source_forwards(&policy),
        "a live permitted leg forwards DTMF"
    );
    let phone = connect_session_runtime::ParticipantId::new(PHONE).unwrap();
    runtime
        .turn(slot, 1, |s| s.permit_for_test(&phone, None))
        .unwrap();
    assert!(
        !source_forwards(&policy),
        "the revoked leg forwards nothing"
    );
}
