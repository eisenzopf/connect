use super::*;
use crate::replace::control::FakeParticipantControl;
use crate::replace::live::{
    Allocation, ConnectionProjection, LiveCredential, NativeMedia, Preparation, ReplaceContext,
    SessionProjection, SourceMedia, TargetMedia,
};
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::IdentityKind;
use connect_protocol::session_control::SessionView;
use std::sync::Arc;

const NOW: i64 = 1_000;
const DEADLINE: i64 = 1_030;

fn context(transport: EndpointTransport) -> ReplaceContext {
    ReplaceContext {
        operation_record_id: "rec-1".into(),
        conversation_id: "c1".into(),
        session_id: "s1".into(),
        participant_id: "p1".into(),
        identity_id: "i1".into(),
        membership_epoch: 1,
        role: "member".into(),
        source_connection_id: "laptop".into(),
        source_runtime_connection_id: "rt-laptop".into(),
        source_generation: 4,
        retained_connection_id: "laptop".into(),
        retained_runtime_connection_id: "rt-laptop".into(),
        retained_generation: 4,
        candidate_connection_id: None,
        target_endpoint_id: "ep-phone".into(),
        target_endpoint_revision: 1,
        target_device_id: "dev-phone".into(),
        target_device_kind: "phone".into(),
        target_device_platform: "ios".into(),
        target_transport: transport,
        target_address: "quic://phone".into(),
        target_capabilities: Vec::new(),
        target_secret_ref: None,
        target_route_owner_id: "owner".into(),
        sealed: (),
    }
}

fn member() -> MemberView {
    MemberView {
        participant_id: "p1".into(),
        conversation_id: "c1".into(),
        identity_id: "i1".into(),
        kind: IdentityKind::Human,
        role: "member".into(),
        membership_epoch: 1,
        active: true,
        removal_reason: None,
    }
}

/// The owner's current membership of the signing principal.
static MEMBER: std::sync::LazyLock<MemberView> = std::sync::LazyLock::new(member);

fn session() -> SessionProjection {
    SessionProjection {
        session: SessionView {
            id: "s1".into(),
            conversation_id: "c1".into(),
            state: "active".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: Vec::new(),
            is_main: true,
            revision: 1,
            topology_revision: 1,
            created_at: 1,
            updated_at: 1,
            ended_reason: None,
        },
        actor: member(),
        conversation_revision: 1,
        present: true,
    }
}

fn connection(id: &str, generation: u64, transport: EndpointTransport) -> ConnectionProjection {
    ConnectionProjection {
        session: session(),
        connection: PreparedConnection {
            connection_id: id.into(),
            conversation_id: "c1".into(),
            session_id: "s1".into(),
            participant_id: "p1".into(),
            membership_epoch: 1,
            endpoint_id: format!("ep-{id}"),
            generation,
            revision: 1,
            state: "active".into(),
        },
        runtime_connection_id: format!("rt-{id}"),
        device_id: format!("dev-{id}"),
        endpoint_address: format!("quic://{id}"),
        endpoint_transport: transport,
        endpoint_capabilities: Vec::new(),
        accepted_capabilities: serde_json::json!({}),
        presence_role: "member".into(),
        offer: serde_json::json!({}),
        private_consultation: None,
        handoff_preparation: false,
        publication_suspended: false,
    }
}

fn media(id: &str) -> NativeMedia {
    NativeMedia {
        target: connection(id, 4, EndpointTransport::Quic),
        source: None,
        snapshot_stamp: None,
        packet_epoch: None,
        permits_subscriptions: true,
        expires_at: DEADLINE,
    }
}

fn preparation(transport: EndpointTransport) -> Arc<Preparation> {
    Arc::new(Preparation {
        context: context(transport),
        caller: session(),
        source: SourceMedia::Native(Box::new(media("laptop"))),
        source_session: session(),
        accepted_capabilities: serde_json::json!({}),
        retained: media("laptop"),
        expires_at: DEADLINE,
    })
}

/// The snapshot the owner hands in once preparation is recorded.
fn live(owner: &LiveGenerations) -> ReplaceLive {
    let prepared = preparation(EndpointTransport::Quic);
    ReplaceLive {
        original: "op-1".into(),
        revision: 3,
        leases: owner.snapshot(),
        start: Some(Arc::new(TargetMedia {
            source: prepared.clone(),
            target: connection("phone", 5, EndpointTransport::Quic),
            expires_at: DEADLINE + 60,
        })),
        allocation: Some(Arc::new(Allocation {
            source: prepared.clone(),
            target: session(),
            target_intent: None,
        })),
        preparation: Some(prepared),
        credential: Some(LiveCredential {
            credential_id: "cred-1".into(),
            identity_id: "i1".into(),
            tenant_id: "t1".into(),
            scopes: Vec::new(),
            expires_at: DEADLINE + 60,
        }),
        ready: Some(ReadyInputs {
            source_generation: 4,
            target_generation: 5,
            offer: serde_json::json!({}),
        }),
        ..ReplaceLive::default()
    }
}

fn intent(op: &str) -> OfferIntent {
    OfferIntent {
        operation_id: op.into(),
        conversation_id: "c1".into(),
        session_id: "s1".into(),
        connection_id: "phone".into(),
        by_participant: None,
        expected_revision: Some(1),
        offer: serde_json::json!({"substrate": "quic"}),
    }
}

const QUIC: Physical = Physical {
    id: 7,
    transport: PhysicalTransport::Quic,
    native_media: true,
};

fn offer(intent: &OfferIntent) -> TargetOffer<'_> {
    TargetOffer {
        intent,
        principal: "i1",
        member: Some(&MEMBER),
        physical: QUIC,
        webrtc_host: false,
        cancelled: false,
        now: NOW,
        deadline: DEADLINE,
    }
}

/// Begin under a snapshot taken from the owner's current generations.
fn alloc(
    state: &mut TargetState,
    owner: &mut LiveGenerations,
    offer: &TargetOffer<'_>,
) -> Result<AllocationStep> {
    let snapshot = live(owner);
    begin_allocation(state, owner, &snapshot, offer)
}

fn start(
    state: &mut TargetState,
    owner: &mut LiveGenerations,
    offer: &StartOffer<'_>,
) -> Result<StartStep> {
    let snapshot = live(owner);
    begin_start(state, owner, &snapshot, offer)
}

const LIVE_OBSERVED: Observed = Observed {
    replacement_live: true,
    same_credential: true,
};

fn begun(step: AllocationStep) -> (Lease, Vec<MediaEffect>) {
    match step {
        AllocationStep::Begun { lease, effects } => (lease, effects),
        other => panic!("expected a begun allocation, got {other:?}"),
    }
}

/// Allocate `op-1` on `QUIC` and return the owner state.
fn allocated(owner: &mut LiveGenerations) -> TargetState {
    let mut state = TargetState::default();
    let i = intent("t-1");
    let (lease, _) = begun(alloc(&mut state, owner, &offer(&i)).expect("accepted"));
    let fake = FakeParticipantControl::default();
    complete_allocation(&mut state, owner, &live(owner), &lease, QUIC, &fake, || {
        LIVE_OBSERVED
    })
    .expect("accepted");
    state
}

// ---------------------------------------------------------------- allocation

#[test]
fn an_allocation_begins_prepares_the_device_and_is_recorded_in_owner_memory() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let i = intent("t-1");
    let (lease, effects) = begun(alloc(&mut state, &mut owner, &offer(&i)).expect("accepted"));
    assert_eq!(lease.kind, LeaseKind::Target);
    assert_eq!(
        effects,
        vec![MediaEffect::AllocationBegun {
            lease: lease.clone()
        }]
    );
    assert!(!state.allocated());
    let fake = FakeParticipantControl::default();
    let effects = complete_allocation(
        &mut state,
        &owner,
        &live(&owner),
        &lease,
        QUIC,
        &fake,
        || LIVE_OBSERVED,
    )
    .expect("accepted");
    assert_eq!(
        effects,
        vec![MediaEffect::Allocated {
            original: "op-1".into()
        }]
    );
    assert!(state.allocated());
    let calls = fake.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        (
            calls[0].method,
            calls[0].original.as_str(),
            calls[0].target.as_str()
        ),
        ("prepare", "op-1", "dev-phone")
    );
}

#[test]
fn the_same_signed_target_replays_and_another_conflicts() {
    let mut owner = LiveGenerations::default();
    let mut state = allocated(&mut owner);
    let same = intent("t-1");
    assert_eq!(
        alloc(&mut state, &mut owner, &offer(&same)),
        Ok(AllocationStep::Replay)
    );
    let other = intent("t-2");
    let refused = alloc(&mut state, &mut owner, &offer(&other));
    assert_eq!(refused.expect_err("refused").code, "conflict");
    let elsewhere = TargetOffer {
        physical: Physical { id: 8, ..QUIC },
        ..offer(&same)
    };
    let refused = alloc(&mut state, &mut owner, &elsewhere);
    assert_eq!(
        refused.expect_err("refused").code,
        "conflict",
        "another physical binding"
    );
}

/// Ruling 2: no SQL retry loop. A concurrent allocation of the same
/// original gets a definite Busy at once, and the first one's completion is
/// unaffected. A completion under a lease the owner has moved is Stale.
#[test]
fn a_concurrent_allocation_gets_a_definite_busy_and_never_spins() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let first = intent("t-1");
    let (lease, _) = begun(alloc(&mut state, &mut owner, &offer(&first)).expect("accepted"));
    let snapshot = live(&owner);
    for i in ["t-1", "t-2"] {
        let second = intent(i);
        let refused = begin_allocation(&mut state, &mut owner, &snapshot, &offer(&second));
        assert_eq!(refused, Err(LiveRefusal::Busy.into()), "{i}");
    }
    let fake = FakeParticipantControl::default();
    let other = Lease {
        generation: lease.generation + 1,
        ..lease.clone()
    };
    let (effects, refusal) = complete_allocation(
        &mut state,
        &owner,
        &live(&owner),
        &other,
        QUIC,
        &fake,
        || LIVE_OBSERVED,
    )
    .expect_err("refused");
    assert_eq!((effects, refusal), (Vec::new(), LiveRefusal::Stale.into()));
    assert!(
        fake.calls().is_empty(),
        "a stale completion prepares nothing"
    );
    complete_allocation(
        &mut state,
        &owner,
        &live(&owner),
        &lease,
        QUIC,
        &fake,
        || LIVE_OBSERVED,
    )
    .expect("accepted");
    assert!(state.allocated());
}

type Breaker = Box<dyn Fn(&FakeParticipantControl, &mut LiveGenerations)>;

#[test]
fn an_allocation_is_uncertain_unless_every_check_holds() {
    let checks: [(&str, Breaker, Observed); 4] = [
        (
            "core refused",
            Box::new(|fake, _| fake.fail("prepare", LiveRefusal::Forbidden)),
            LIVE_OBSERVED,
        ),
        (
            "lease moved",
            Box::new(|_, owner| owner.revoke(LeaseKind::Target, "op-1")),
            LIVE_OBSERVED,
        ),
        (
            "replacement gone",
            Box::new(|_, _| {}),
            Observed {
                replacement_live: false,
                ..LIVE_OBSERVED
            },
        ),
        (
            "other credential",
            Box::new(|_, _| {}),
            Observed {
                same_credential: false,
                ..LIVE_OBSERVED
            },
        ),
    ];
    for (name, break_it, observed) in checks {
        let mut owner = LiveGenerations::default();
        let mut state = TargetState::default();
        let i = intent("t-1");
        let (lease, _) = begun(alloc(&mut state, &mut owner, &offer(&i)).expect("accepted"));
        let fake = FakeParticipantControl::default();
        break_it(&fake, &mut owner);
        let (effects, refusal) = complete_allocation(
            &mut state,
            &owner,
            &live(&owner),
            &lease,
            QUIC,
            &fake,
            || observed,
        )
        .expect_err("refused");
        assert_eq!(
            effects,
            vec![MediaEffect::AllocationUncertain {
                original: "op-1".into()
            }],
            "{name}"
        );
        assert_eq!(refusal.code, "reconciliation-required", "{name}");
        assert!(!state.allocated(), "{name}");
        let again = alloc(&mut state, &mut owner, &offer(&i));
        assert_eq!(
            again.expect_err("refused").code,
            "reconciliation-required",
            "{name}"
        );
    }
}

/// The owner's lease check and the snapshot's are both required: a
/// snapshot taken before the owner moved the lease still refuses.
#[test]
fn a_stale_snapshot_alone_makes_the_allocation_uncertain() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let i = intent("t-1");
    let before = live(&owner);
    let (lease, _) =
        begun(begin_allocation(&mut state, &mut owner, &before, &offer(&i)).expect("accepted"));
    let fake = FakeParticipantControl::default();
    let refused = complete_allocation(&mut state, &owner, &before, &lease, QUIC, &fake, || {
        LIVE_OBSERVED
    });
    assert!(refused.is_err(), "the snapshot predates the lease");
}

/// And the other way round: a snapshot taken while the lease was current
/// does not save a completion after the owner moved it.
#[test]
fn an_owner_lease_moved_after_the_snapshot_makes_the_allocation_uncertain() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let i = intent("t-1");
    let (lease, _) = begun(alloc(&mut state, &mut owner, &offer(&i)).expect("begun"));
    let snapshot = live(&owner);
    assert!(snapshot.current(&lease));
    owner.revoke(LeaseKind::Target, "op-1");
    let fake = FakeParticipantControl::default();
    let refused = complete_allocation(&mut state, &owner, &snapshot, &lease, QUIC, &fake, || {
        LIVE_OBSERVED
    });
    assert!(refused.is_err());
    assert!(!state.allocated());
}

#[test]
fn a_start_lease_moved_after_the_snapshot_makes_the_start_uncertain() {
    let mut owner = LiveGenerations::default();
    let mut state = allocated(&mut owner);
    let i = intent("s-1");
    let (lease, _, _) =
        start_begun(start(&mut state, &mut owner, &start_offer(&i)).expect("begun"));
    let snapshot = live(&owner);
    owner.revoke(LeaseKind::Start, "op-1");
    assert!(complete_start(&mut state, &owner, &snapshot, &lease, true, false).is_err());
    assert!(!state.started());
}

/// The adversarial review's fix: a completion whose snapshot lacks the
/// preparation refuses before Core; it never prepares an empty device.
#[test]
fn a_completion_without_the_preparation_refuses_before_core() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let i = intent("t-1");
    let (lease, _) = begun(alloc(&mut state, &mut owner, &offer(&i)).expect("begun"));
    let unprepared = ReplaceLive {
        preparation: None,
        ..live(&owner)
    };
    let fake = FakeParticipantControl::default();
    let refused = complete_allocation(&mut state, &owner, &unprepared, &lease, QUIC, &fake, || {
        LIVE_OBSERVED
    });
    assert_eq!(
        refused.expect_err("refused"),
        (Vec::new(), LiveRefusal::Missing("preparation").into())
    );
    assert!(fake.calls().is_empty(), "no Core call");
    assert!(!state.allocated());
    // Still pending: a full snapshot completes it.
    complete_allocation(
        &mut state,
        &owner,
        &live(&owner),
        &lease,
        QUIC,
        &fake,
        || LIVE_OBSERVED,
    )
    .expect("allocated");
    assert_eq!(fake.calls().len(), 1);
}

/// Was `current_member(principal, read.target())` before Core: the signer
/// must be the current, active member the target holds.
#[test]
fn an_allocation_needs_the_signer_to_be_a_current_member() {
    let i = intent("t-1");
    let cases: Vec<(&str, MemberView, &str)> = vec![
        (
            "inactive",
            MemberView {
                active: false,
                ..member()
            },
            "i1",
        ),
        ("other identity", member(), "i2"),
        (
            "other conversation",
            MemberView {
                conversation_id: "c2".into(),
                ..member()
            },
            "i1",
        ),
        (
            "other participant",
            MemberView {
                participant_id: "p2".into(),
                ..member()
            },
            "i1",
        ),
        (
            "stale epoch",
            MemberView {
                membership_epoch: 2,
                ..member()
            },
            "i1",
        ),
    ];
    for (name, m, principal) in &cases {
        let mut owner = LiveGenerations::default();
        let mut state = TargetState::default();
        let signed = TargetOffer {
            principal,
            member: Some(m),
            ..offer(&i)
        };
        assert_eq!(
            alloc(&mut state, &mut owner, &signed),
            Err(Refusal::forbidden()),
            "{name}"
        );
        assert_eq!(state, TargetState::default(), "{name}: nothing begun");
    }
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let no_member = TargetOffer {
        member: None,
        ..offer(&i)
    };
    assert_eq!(
        alloc(&mut state, &mut owner, &no_member),
        Err(Refusal::forbidden())
    );
    let no_allocation = ReplaceLive {
        allocation: None,
        ..live(&owner)
    };
    let refused = begin_allocation(&mut state, &mut owner, &no_allocation, &offer(&i));
    assert_eq!(refused.expect_err("refused").code, "not-ready");
    assert!(
        alloc(&mut state, &mut owner, &offer(&i)).is_ok(),
        "the current member"
    );
}

#[test]
fn an_allocation_needs_preparation_time_and_a_live_reservation() {
    let mut owner = LiveGenerations::default();
    let i = intent("t-1");
    let mut state = TargetState::default();
    let unprepared = ReplaceLive {
        preparation: None,
        ..live(&owner)
    };
    let refused = begin_allocation(&mut state, &mut owner, &unprepared, &offer(&i));
    assert_eq!(refused.expect_err("refused").code, "not-ready");
    let cancelled = TargetOffer {
        cancelled: true,
        ..offer(&i)
    };
    assert_eq!(
        alloc(&mut state, &mut owner, &cancelled),
        Err(Refusal::forbidden())
    );
    let late = TargetOffer {
        now: DEADLINE,
        ..offer(&i)
    };
    assert_eq!(
        alloc(&mut state, &mut owner, &late),
        Err(LiveRefusal::Expired.into()),
        "past the deadline is expired, not forbidden"
    );
    let cancelled_and_late = TargetOffer {
        cancelled: true,
        now: DEADLINE + 5,
        ..offer(&i)
    };
    assert_eq!(
        alloc(&mut state, &mut owner, &cancelled_and_late),
        Err(Refusal::forbidden()),
        "a cancelled reservation stays forbidden after its deadline"
    );
    let last = TargetOffer {
        now: DEADLINE - 1,
        ..offer(&i)
    };
    assert!(alloc(&mut state, &mut owner, &last).is_ok());
}

#[test]
fn the_target_transport_must_match_the_negotiated_media() {
    let ws = Physical {
        id: 1,
        transport: PhysicalTransport::WebSocket,
        native_media: false,
    };
    let refused = |r: Result<()>| r.expect_err("refused").code;
    assert_eq!(
        check_target_transport(&EndpointTransport::Webrtc, ws, true),
        Ok(())
    );
    assert_eq!(
        refused(check_target_transport(
            &EndpointTransport::Webrtc,
            ws,
            false
        )),
        "unsupported-media-profile"
    );
    assert_eq!(
        refused(check_target_transport(
            &EndpointTransport::Webrtc,
            QUIC,
            true
        )),
        "unsupported-media-profile"
    );
    assert_eq!(
        check_target_transport(&EndpointTransport::Quic, QUIC, false),
        Ok(())
    );
    let no_media = Physical {
        native_media: false,
        ..QUIC
    };
    assert_eq!(
        refused(check_target_transport(
            &EndpointTransport::Quic,
            no_media,
            true
        )),
        "unsupported-media-profile"
    );
    assert_eq!(
        refused(check_target_transport(
            &EndpointTransport::Webtransport,
            QUIC,
            true
        )),
        "unsupported-media-profile"
    );
    assert_eq!(
        refused(check_target_transport(&EndpointTransport::Sip, QUIC, true)),
        "forbidden"
    );
    // begin_allocation applies it to the prepared target transport.
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let rtc = ReplaceLive {
        preparation: Some(preparation(EndpointTransport::Webrtc)),
        ..live(&owner)
    };
    let i = intent("t-1");
    let refused = begin_allocation(&mut state, &mut owner, &rtc, &offer(&i));
    assert_eq!(
        refused.expect_err("refused").code,
        "unsupported-media-profile"
    );
    assert_eq!(state, TargetState::default(), "nothing begun");
}

#[test]
fn refusal_codes_pass_known_codes_and_fold_the_rest() {
    for code in [
        "authority-busy",
        "authority-unavailable",
        "storage-unavailable",
        "not-ready",
        "forbidden",
        "conflict",
        "capacity-exceeded",
        "reconciliation-required",
    ] {
        assert_eq!(refusal_code(code), code);
    }
    assert_eq!(refusal_code("invalid-request"), "other");
}

#[test]
fn live_refusals_map_to_service_codes() {
    assert_eq!(
        Refusal::from(LiveRefusal::Missing("start")).code,
        "not-ready"
    );
    assert_eq!(Refusal::from(LiveRefusal::Busy).code, "authority-busy");
    assert_eq!(Refusal::from(LiveRefusal::Stale), Refusal::forbidden());
    assert_eq!(Refusal::from(LiveRefusal::Forbidden), Refusal::forbidden());
}

// --------------------------------------------------------------------- start

fn start_offer(intent: &OfferIntent) -> StartOffer<'_> {
    StartOffer {
        intent,
        physical: QUIC,
        webrtc_host: false,
        now: NOW,
        deadline: DEADLINE,
    }
}

fn start_begun(step: StartStep) -> (Lease, i64, Vec<MediaEffect>) {
    match step {
        StartStep::Begun {
            lease,
            until,
            effects,
        } => (lease, until, effects),
        other => panic!("expected a begun start, got {other:?}"),
    }
}

#[test]
fn an_allocated_webrtc_target_starts_on_the_same_websocket_only() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let mut initial = intent("t-1");
    initial.offer = serde_json::json!({"substrate":"websocket+webrtc"});
    let ws = Physical {
        id: 7,
        transport: PhysicalTransport::WebSocket,
        native_media: false,
    };
    let snapshot = |owner: &LiveGenerations| {
        let prepared = preparation(EndpointTransport::Webrtc);
        ReplaceLive {
            start: Some(Arc::new(TargetMedia {
                source: prepared.clone(),
                target: connection("phone", 5, EndpointTransport::Webrtc),
                expires_at: DEADLINE + 60,
            })),
            allocation: Some(Arc::new(Allocation {
                source: prepared.clone(),
                target: session(),
                target_intent: None,
            })),
            preparation: Some(prepared),
            ..live(owner)
        }
    };
    let allocate = TargetOffer {
        physical: ws,
        webrtc_host: true,
        ..offer(&initial)
    };
    let before = snapshot(&owner);
    let (lease, _) = begun(
        begin_allocation(&mut state, &mut owner, &before, &allocate).expect("WebRTC allocation"),
    );
    complete_allocation(
        &mut state,
        &owner,
        &snapshot(&owner),
        &lease,
        ws,
        &FakeParticipantControl::default(),
        || LIVE_OBSERVED,
    )
    .expect("original physical");
    let target = snapshot(&owner);
    let start = StartOffer {
        physical: ws,
        webrtc_host: true,
        ..start_offer(&initial)
    };
    for foreign in [
        StartOffer {
            physical: Physical { id: 8, ..ws },
            ..start.clone()
        },
        StartOffer {
            physical: Physical {
                transport: PhysicalTransport::WebRtc,
                ..ws
            },
            ..start.clone()
        },
        StartOffer {
            webrtc_host: false,
            ..start.clone()
        },
    ] {
        assert!(begin_start(&mut state, &mut owner, &target, &foreign).is_err());
        assert!(state.start.is_none());
    }
    assert!(matches!(
        begin_start(&mut state, &mut owner, &target, &start),
        Ok(StartStep::Begun { .. })
    ));
}

#[test]
fn a_start_needs_the_allocation_on_the_same_binding() {
    let mut owner = LiveGenerations::default();
    let i = intent("s-1");
    let mut fresh = TargetState::default();
    let refused = start(&mut fresh, &mut owner, &start_offer(&i));
    assert_eq!(refused.expect_err("refused").code, "not-ready");
    let mut state = allocated(&mut owner);
    let elsewhere = StartOffer {
        physical: Physical { id: 8, ..QUIC },
        ..start_offer(&i)
    };
    assert_eq!(
        start(&mut state, &mut owner, &elsewhere),
        Err(Refusal::forbidden())
    );
    let rtc = StartOffer {
        physical: Physical {
            transport: PhysicalTransport::WebRtc,
            ..QUIC
        },
        ..start_offer(&i)
    };
    assert_eq!(
        start(&mut state, &mut owner, &rtc),
        Err(Refusal::forbidden()),
        "the target's transport differs"
    );
    let no_start = ReplaceLive {
        start: None,
        ..live(&owner)
    };
    let refused = begin_start(&mut state, &mut owner, &no_start, &start_offer(&i));
    assert_eq!(refused.expect_err("refused").code, "not-ready");
    let no_credential = ReplaceLive {
        credential: None,
        ..live(&owner)
    };
    let refused = begin_start(&mut state, &mut owner, &no_credential, &start_offer(&i));
    assert_eq!(refused.expect_err("refused").code, "not-ready");
}

#[test]
fn a_start_begins_settles_and_replays_only_the_same_intent() {
    let mut owner = LiveGenerations::default();
    let mut state = allocated(&mut owner);
    let i = intent("s-1");
    let (lease, until, effects) =
        start_begun(start(&mut state, &mut owner, &start_offer(&i)).expect("accepted"));
    assert_eq!(lease.kind, LeaseKind::Start);
    assert_eq!(until, DEADLINE);
    assert_eq!(
        effects,
        vec![MediaEffect::StartBegun {
            lease: lease.clone()
        }]
    );
    let busy = start(&mut state, &mut owner, &start_offer(&i));
    assert_eq!(busy, Err(LiveRefusal::Busy.into()));
    let effects =
        complete_start(&mut state, &owner, &live(&owner), &lease, true, true).expect("accepted");
    assert_eq!(
        effects,
        vec![MediaEffect::Started {
            original: "op-1".into(),
            peer_proof: true
        }]
    );
    assert!(state.started());
    assert_eq!(
        start(&mut state, &mut owner, &start_offer(&i)),
        Ok(StartStep::Replay)
    );
    let other = intent("s-2");
    let refused = start(&mut state, &mut owner, &start_offer(&other));
    assert_eq!(refused.expect_err("refused").code, "conflict");
}

#[test]
fn a_failed_or_stale_start_is_uncertain() {
    for (name, ok, revoke) in [("refused", false, false), ("lease moved", true, true)] {
        let mut owner = LiveGenerations::default();
        let mut state = allocated(&mut owner);
        let i = intent("s-1");
        let (lease, _, _) =
            start_begun(start(&mut state, &mut owner, &start_offer(&i)).expect("accepted"));
        if revoke {
            owner.revoke(LeaseKind::Start, "op-1");
        }
        let (effects, refusal) =
            complete_start(&mut state, &owner, &live(&owner), &lease, ok, false)
                .expect_err("refused");
        assert_eq!(
            effects,
            vec![MediaEffect::StartUncertain {
                original: "op-1".into()
            }],
            "{name}"
        );
        assert_eq!(refusal.code, "reconciliation-required");
        assert!(!state.started());
        let again = start(&mut state, &mut owner, &start_offer(&i));
        assert_eq!(
            again.expect_err("refused").code,
            "reconciliation-required",
            "{name}"
        );
    }
    let mut owner = LiveGenerations::default();
    let mut state = allocated(&mut owner);
    let i = intent("s-1");
    let (lease, _, _) =
        start_begun(start(&mut state, &mut owner, &start_offer(&i)).expect("begun"));
    let other = Lease {
        generation: lease.generation + 1,
        ..lease.clone()
    };
    let refused = complete_start(&mut state, &owner, &live(&owner), &other, true, false);
    assert_eq!(
        refused.expect_err("refused"),
        (Vec::new(), LiveRefusal::Stale.into()),
        "another lease than the pending start's"
    );
    complete_start(&mut state, &owner, &live(&owner), &lease, true, false).expect("started");
    let mut state = allocated(&mut owner);
    let unknown = owner.issue(LeaseKind::Start, "op-1");
    let refused = complete_start(&mut state, &owner, &live(&owner), &unknown, true, false);
    assert_eq!(
        refused.expect_err("refused"),
        (Vec::new(), LiveRefusal::Stale.into())
    );
}

/// Ruling 1: which bound ran out decides the refusal. The credential's
/// own expiry (earliest, ties included) is forbidden; the reservation
/// deadline and the target read are Expired.
#[test]
fn a_lapsed_credential_is_forbidden_and_a_passed_deadline_or_target_expired() {
    let i = intent("s-1");
    // (name, credential expiry, target read expiry, now, expected)
    let cases: [(&str, i64, i64, i64, Refusal); 6] = [
        (
            "credential earliest",
            NOW - 5,
            DEADLINE + 60,
            NOW,
            Refusal::forbidden(),
        ),
        (
            "credential ties the deadline",
            DEADLINE,
            DEADLINE + 60,
            DEADLINE,
            Refusal::forbidden(),
        ),
        (
            "credential ties the target",
            NOW,
            NOW,
            NOW,
            Refusal::forbidden(),
        ),
        (
            "deadline earliest",
            DEADLINE + 60,
            DEADLINE + 60,
            DEADLINE,
            LiveRefusal::Expired.into(),
        ),
        (
            "target earliest",
            NOW + 10,
            NOW - 1,
            NOW,
            LiveRefusal::Expired.into(),
        ),
        (
            "target before a lapsed credential",
            NOW - 1,
            NOW - 5,
            NOW,
            LiveRefusal::Expired.into(),
        ),
    ];
    for (name, credential, target, now, expected) in cases {
        let mut owner = LiveGenerations::default();
        let mut state = allocated(&mut owner);
        let mut snapshot = live(&owner);
        if let Some(c) = snapshot.credential.as_mut() {
            c.expires_at = credential;
        }
        if let Some(start) = snapshot.start.as_mut() {
            Arc::make_mut(start).expires_at = target;
        }
        let late = StartOffer {
            now,
            ..start_offer(&i)
        };
        assert_eq!(
            begin_start(&mut state, &mut owner, &snapshot, &late),
            Err(expected),
            "{name}"
        );
        assert!(!state.started(), "{name}");
    }
}

#[test]
fn the_start_bound_is_the_earliest_expiry_never_before_now() {
    assert_eq!(start_until(100, 10, &[50, 80]), 50);
    assert_eq!(start_until(40, 10, &[50, 80]), 40);
    assert_eq!(
        start_until(100, 60, &[50]),
        60,
        "an expired read bounds at now"
    );
    assert_eq!(start_until(100, 10, &[]), 100);
    // An expired credential refuses the start.
    let mut owner = LiveGenerations::default();
    let mut state = allocated(&mut owner);
    let mut expired = live(&owner);
    if let Some(c) = expired.credential.as_mut() {
        c.expires_at = NOW;
    }
    let i = intent("s-1");
    assert_eq!(
        begin_start(&mut state, &mut owner, &expired, &start_offer(&i)),
        Err(Refusal::forbidden()),
        "Ruling 1: the credential is the earliest bound"
    );
    let late = StartOffer {
        now: DEADLINE,
        ..start_offer(&i)
    };
    assert_eq!(
        start(&mut state, &mut owner, &late),
        Err(LiveRefusal::Expired.into()),
        "the reservation deadline passed"
    );
    assert!(!state.started());
    let mut short = live(&owner);
    if let Some(c) = short.credential.as_mut() {
        c.expires_at = NOW + 5;
    }
    let (_, until, _) = start_begun(
        begin_start(&mut state, &mut owner, &short, &start_offer(&i)).expect("accepted"),
    );
    assert_eq!(until, NOW + 5);
}

// ----------------------------------------------------------------- readiness

fn stream(medium: Medium, direction: Direction, id: &str) -> Stream {
    Stream {
        medium,
        direction,
        logical_id: id.into(),
    }
}

fn gate(video: bool, counted: bool) -> ReadyGate {
    let mut streams = vec![stream(Medium::Audio, Direction::Both, "a1")];
    if video {
        streams.push(stream(Medium::Video, Direction::Send, "v1"));
    }
    let owner = LiveGenerations::default();
    ReadyGate::new(&live(&owner), &streams, 100, None, counted, "n-1".into()).expect("accepted")
}

fn observation(video: Option<serde_json::Value>) -> serde_json::Value {
    serde_json::json!({
        "nonce": "n-1",
        "source_generation": 4,
        "target_generation": 5,
        "stream_revision": 2,
        "audio": {"stream_id": "a1", "decoded_samples": 960},
        "video": video,
    })
}

fn video_report(frames: u64, keyframes: Option<u64>) -> serde_json::Value {
    serde_json::json!({
        "stream_id": "v1",
        "decoded_frames": frames,
        "painted_frames": 1,
        "decoded_keyframes": keyframes,
        "decoder_startup": "fresh-peer-first-decoded-frame",
    })
}

struct Current(bool);
impl Preroll for Current {
    fn is_current(&self) -> bool {
        self.0
    }
}

#[test]
fn the_challenge_names_the_one_revision_the_gate_accepts() {
    let challenge = gate(false, false).challenge();
    assert_eq!(challenge["stream_revision"], ReadyGate::STREAM_REVISION);
    let mut echoed = observation(None);
    echoed["stream_revision"] = challenge["stream_revision"].clone();
    assert!(!gate(false, false).existing(&echoed).expect("accepted"));
    echoed["stream_revision"] = (ReadyGate::STREAM_REVISION + 1).into();
    assert!(gate(false, false).existing(&echoed).is_err());
}

#[test]
fn the_gate_selects_one_audio_and_at_most_one_mapped_video() {
    let owner = LiveGenerations::default();
    let snapshot = live(&owner);
    let a = stream(Medium::Audio, Direction::Both, "a1");
    let v = |id: &str| stream(Medium::Video, Direction::Send, id);
    let ok = |streams: &[Stream], mapped: Option<&[&str]>| {
        ReadyGate::new(&snapshot, streams, 9, mapped, false, "n".into())
    };
    assert_eq!(
        ok(std::slice::from_ref(&a), None)
            .expect("accepted")
            .video(),
        None
    );
    assert_eq!(
        ok(&[a.clone(), v("v1")], None).expect("accepted").video(),
        Some("v1")
    );
    assert!(
        ok(&[a.clone(), v("v1"), v("v2")], None).is_err(),
        "two videos"
    );
    assert_eq!(
        ok(&[a.clone(), v("v1"), v("v2")], Some(&["v2"]))
            .expect("accepted")
            .video(),
        Some("v2")
    );
    assert!(
        ok(&[a.clone(), v("v1")], Some(&["v9"])).is_err(),
        "mapping misses"
    );
    let receive_only = stream(Medium::Video, Direction::Receive, "v1");
    assert_eq!(
        ok(&[a.clone(), receive_only], None)
            .expect("accepted")
            .video(),
        None
    );
    assert!(ok(&[stream(Medium::Audio, Direction::Send, "a1")], None).is_err());
    for second in [Direction::Both, Direction::Send, Direction::Receive] {
        let other = stream(Medium::Audio, second, "a2");
        assert!(
            ok(&[a.clone(), other.clone()], None).is_err(),
            "a second audio stream after the first, {second:?}"
        );
        assert!(
            ok(&[other, a.clone(), v("v1")], None).is_err(),
            "a second audio stream before the first, {second:?}"
        );
    }
    assert_eq!(
        ok(std::slice::from_ref(&a), None)
            .expect("accepted")
            .generations(),
        (4, 5)
    );
    for (source, target) in [(4, 6), (u64::MAX, 0)] {
        let skipped = ReplaceLive {
            ready: Some(ReadyInputs {
                source_generation: source,
                target_generation: target,
                offer: serde_json::json!({}),
            }),
            ..live(&owner)
        };
        assert!(ReadyGate::new(
            &skipped,
            std::slice::from_ref(&a),
            9,
            None,
            false,
            "n".into()
        )
        .is_err());
    }
    let unready = ReplaceLive {
        ready: None,
        ..live(&owner)
    };
    let refused = ReadyGate::new(&unready, &[a], 9, None, false, "n".into());
    assert_eq!(refused.err().map(|r| r.code), Some("not-ready"));
}

#[test]
fn the_challenge_names_the_nonce_and_generations() {
    let g = gate(false, false);
    assert_eq!(g.nonce(), "n-1");
    assert_eq!(
        g.challenge(),
        serde_json::json!({"nonce":"n-1","source_generation":4,"target_generation":5,"stream_revision":2})
    );
}

#[test]
fn an_observation_must_answer_this_challenge_exactly() {
    let g = gate(true, true);
    assert_eq!(
        g.existing(&observation(Some(video_report(3, Some(1))))),
        Ok(false)
    );
    let mut wrong = observation(Some(video_report(3, Some(1))));
    wrong["video"]
        .as_object_mut()
        .unwrap()
        .remove("painted_frames");
    assert!(g.existing(&wrong).is_err());
    for count in [0, 4] {
        wrong["video"]["painted_frames"] = count.into();
        assert!(g.existing(&wrong).is_err());
    }
    let mut wrong = observation(Some(video_report(3, Some(1))));
    wrong["nonce"] = "n-2".into();
    assert_eq!(g.existing(&wrong), Err(Refusal::forbidden()));
    let mut wrong = observation(Some(video_report(3, Some(1))));
    wrong["target_generation"] = 6.into();
    assert!(g.existing(&wrong).is_err());
    let mut wrong = observation(Some(video_report(3, Some(1))));
    wrong["audio"]["stream_id"] = "a2".into();
    assert_eq!(g.existing(&wrong), Err(Refusal::forbidden()));
    assert_eq!(
        g.existing(&observation(None)),
        Err(Refusal::forbidden()),
        "video missing"
    );
    assert_eq!(
        g.existing(&observation(Some(video_report(3, None)))),
        Err(Refusal::forbidden()),
        "counted keyframes required"
    );
    assert_eq!(
        gate(true, false).existing(&observation(Some(video_report(3, None)))),
        Ok(false)
    );
    assert_eq!(
        gate(false, false).existing(&observation(Some(video_report(3, None)))),
        Err(Refusal::forbidden()),
        "video not expected"
    );
    assert_eq!(
        g.existing(&serde_json::json!({"nonce": 1}))
            .expect_err("refused")
            .code,
        "invalid-request"
    );
}

#[test]
fn the_first_observation_is_frozen_and_a_different_one_conflicts() {
    let mut g = gate(false, false);
    let first = observation(None);
    let (on, off) = (Current(true), Current(false));
    assert!(!g.observed(10, Some(&on), None));
    assert_eq!(g.admission_bound(&first, 50), Ok((false, Some(50))));
    assert_eq!(g.admission_bound(&first, 500), Ok((false, Some(100))));
    assert_eq!(
        g.capture(&first, 10, Some(&off), None)
            .expect_err("refused")
            .code,
        "not-ready"
    );
    assert_eq!(
        g.capture(&first, 10, None, None).expect_err("refused").code,
        "not-ready"
    );
    assert_eq!(
        g.capture(&first, 100, Some(&on), None)
            .expect_err("refused")
            .code,
        "not-ready"
    );
    assert_eq!(g.capture(&first, 10, Some(&on), None), Ok(()));
    assert!(g.observed(10, Some(&on), None));
    assert!(!g.observed(100, Some(&on), None), "deadline");
    assert!(!g.observed(10, Some(&off), None), "audio not current");
    assert_eq!(g.existing(&first), Ok(true));
    assert_eq!(g.admission_bound(&first, 50), Ok((true, None)));
    assert_eq!(g.capture(&first, 11, Some(&on), None), Ok(()), "same again");
    let mut other = observation(None);
    other["audio"]["decoded_samples"] = 480.into();
    assert_eq!(g.existing(&other).expect_err("refused").code, "conflict");
    assert_eq!(
        g.capture(&other, 11, Some(&on), None)
            .expect_err("refused")
            .code,
        "conflict"
    );
}

#[test]
fn video_readiness_needs_a_current_video_preroll() {
    let mut g = gate(true, false);
    let report = observation(Some(video_report(3, Some(2))));
    let (on, off) = (Current(true), Current(false));
    assert_eq!(
        g.capture(&report, 10, Some(&on), None)
            .expect_err("refused")
            .code,
        "not-ready"
    );
    assert_eq!(
        g.capture(&report, 10, Some(&on), Some(&off))
            .expect_err("refused")
            .code,
        "not-ready"
    );
    assert_eq!(g.capture(&report, 10, Some(&on), Some(&on)), Ok(()));
    assert!(g.observed(10, Some(&on), Some(&on)));
    assert!(!g.observed(10, Some(&on), Some(&off)));
    assert!(!g.observed(10, Some(&on), None));
}

#[test]
fn a_ready_observation_is_admitted_only_on_the_confirmed_target() {
    let mut owner = LiveGenerations::default();
    let start = owner.issue(LeaseKind::Start, "op-1");
    let snapshot = live(&owner);
    let ok = ReadyFacts {
        committed: false,
        cancelled: false,
        replacement_live: true,
        controller_revision: 2,
        confirmed_generation: Some(5),
    };
    assert!(ready_admitted(&snapshot, &start, &ok));
    assert!(ready_admitted(
        &snapshot,
        &start,
        &ReadyFacts {
            controller_revision: 3,
            ..ok
        }
    ));
    for refused in [
        ReadyFacts {
            committed: true,
            ..ok
        },
        ReadyFacts {
            cancelled: true,
            ..ok
        },
        ReadyFacts {
            replacement_live: false,
            ..ok
        },
        ReadyFacts {
            controller_revision: 1,
            ..ok
        },
        ReadyFacts {
            confirmed_generation: None,
            ..ok
        },
        ReadyFacts {
            confirmed_generation: Some(4),
            ..ok
        },
    ] {
        assert!(!ready_admitted(&snapshot, &start, &refused), "{refused:?}");
    }
    owner.revoke(LeaseKind::Start, "op-1");
    assert!(
        !ready_admitted(&live(&owner), &start, &ok),
        "start lease moved"
    );
    let target = owner.issue(LeaseKind::Target, "op-1");
    assert!(
        !ready_admitted(&live(&owner), &target, &ok),
        "not a start lease"
    );
    let unready = ReplaceLive {
        ready: None,
        ..snapshot
    };
    assert!(!ready_admitted(&unready, &start, &ok));
}

// ------------------------------------------------------------------- durable

/// The builder's rule: only accept, `begin_effect` for the physical cut and
/// the finish are durable. Every effect of the whole target path is owner
/// memory, so a durable writer that panics on any write never fires.
#[derive(Default)]
struct FakeDurable {
    accepted: usize,
    cut_effects: usize,
    finished: usize,
}

impl FakeDurable {
    fn accept(&mut self) {
        self.accepted += 1;
    }
    fn begin_effect(&mut self) {
        self.cut_effects += 1;
    }
    fn finish(&mut self) {
        self.finished += 1;
    }
    /// What the owner would hand the durable writer for a media effect.
    /// None of the target's effects is a durable write.
    fn apply(&mut self, effect: &MediaEffect) {
        match effect {
            MediaEffect::AllocationBegun { .. }
            | MediaEffect::Allocated { .. }
            | MediaEffect::AllocationUncertain { .. }
            | MediaEffect::StartBegun { .. }
            | MediaEffect::Started { .. }
            | MediaEffect::StartUncertain { .. } => {}
            other => panic!("durable write of {other:?}"),
        }
    }
}

#[test]
fn the_whole_target_path_makes_no_durable_write() {
    let mut durable = FakeDurable::default();
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let mut effects = Vec::new();
    let t = intent("t-1");
    let (lease, begun_effects) =
        begun(alloc(&mut state, &mut owner, &offer(&t)).expect("accepted"));
    effects.extend(begun_effects);
    let fake = FakeParticipantControl::default();
    effects.extend(
        complete_allocation(
            &mut state,
            &owner,
            &live(&owner),
            &lease,
            QUIC,
            &fake,
            || LIVE_OBSERVED,
        )
        .expect("accepted"),
    );
    let s = intent("s-1");
    let (lease, _, start_effects) =
        start_begun(start(&mut state, &mut owner, &start_offer(&s)).expect("accepted"));
    effects.extend(start_effects);
    effects.extend(
        complete_start(&mut state, &owner, &live(&owner), &lease, true, true).expect("accepted"),
    );
    let mut g = ReadyGate::new(
        &live(&owner),
        &[stream(Medium::Audio, Direction::Both, "a1")],
        DEADLINE,
        None,
        false,
        "n-1".into(),
    )
    .expect("accepted");
    g.capture(&observation(None), NOW, Some(&Current(true)), None)
        .expect("accepted");
    assert_eq!(effects.len(), 4);
    for effect in &effects {
        durable.apply(effect);
    }
    assert_eq!(
        (durable.accepted, durable.cut_effects, durable.finished),
        (0, 0, 0),
        "the target path writes nothing durable"
    );
    // The fake is not vacuous: the three durable writes it allows count.
    durable.accept();
    durable.begin_effect();
    durable.finish();
    assert_eq!(
        (durable.accepted, durable.cut_effects, durable.finished),
        (1, 1, 1)
    );
}

#[test]
#[should_panic(expected = "durable write")]
fn the_durable_fake_panics_on_any_other_write() {
    FakeDurable::default().apply(&MediaEffect::Committed {
        original: "op-1".into(),
    });
}

#[test]
fn a_deadline_refusal_is_reported_as_expired_not_forbidden() {
    let refusal = Refusal::from(crate::replace::live::LiveRefusal::Expired);
    assert_eq!(refusal.code, "expired");
    assert_eq!(refusal_code(refusal.code), "expired");
    assert_eq!(
        Refusal::from(crate::replace::live::LiveRefusal::Stale).code,
        "forbidden"
    );
}

#[test]
fn allocation_is_dispatched_once_and_rechecked_after_core_returns() {
    let mut owner = LiveGenerations::default();
    let mut state = TargetState::default();
    let i = intent("t-1");
    let (lease, _) = begun(alloc(&mut state, &mut owner, &offer(&i)).expect("accepted"));
    let snapshot = live(&owner);
    let wrong = Physical {
        id: QUIC.id + 1,
        ..QUIC
    };
    assert!(AllocationWork::take(&mut state, &owner, &snapshot, &lease, wrong).is_err());
    let work = AllocationWork::take(&mut state, &owner, &snapshot, &lease, QUIC).expect("owner");
    assert!(AllocationWork::take(&mut state, &owner, &snapshot, &lease, QUIC).is_err());
    let observed = work.execute(|id, _| {
        owner.revoke(LeaseKind::Target, id);
        Some(LIVE_OBSERVED)
    });
    assert!(settle_allocation(&mut state, &owner, &snapshot, observed).is_err());
    assert!(!state.allocated());
}
