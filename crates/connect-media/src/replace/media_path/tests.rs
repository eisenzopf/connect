//! Each decision admits the exact case and refuses when any one input
//! differs; the whole path keeps its progress in owner memory.
use super::*;
use crate::replace::effect::MediaEffect;
use crate::replace::live::{
    NativeMedia, Preparation, ReplaceContext, SessionProjection, SourceMedia,
};
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::{EndpointTransport, IdentityKind};
use connect_protocol::session_control::SessionView;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const OP: &str = "op-1";

fn session() -> SessionProjection {
    let session: SessionView = serde_json::from_value(json!({
        "id": "s", "conversation_id": "c", "state": "active", "media": [],
        "intent": null, "capabilities_offer": null, "codec_preferences": [],
        "is_main": true, "revision": 1, "topology_revision": 1,
        "created_at": 0, "updated_at": 0, "ended_reason": null
    }))
    .expect("session view");
    SessionProjection {
        session,
        actor: MemberView {
            participant_id: "p".into(),
            conversation_id: "c".into(),
            identity_id: "i".into(),
            kind: IdentityKind::Human,
            role: "agent".into(),
            membership_epoch: 9,
            active: true,
            removal_reason: None,
        },
        conversation_revision: 1,
        present: true,
    }
}

fn projection(runtime: &str, wire: &str) -> ConnectionProjection {
    ConnectionProjection {
        session: session(),
        connection: PreparedConnection {
            connection_id: wire.into(),
            conversation_id: "c".into(),
            session_id: "s".into(),
            participant_id: "p".into(),
            membership_epoch: 9,
            endpoint_id: "e".into(),
            generation: 3,
            revision: 1,
            state: "active".into(),
        },
        runtime_connection_id: runtime.into(),
        device_id: "d".into(),
        endpoint_address: "addr".into(),
        endpoint_transport: EndpointTransport::Quic,
        endpoint_capabilities: vec![],
        accepted_capabilities: json!({}),
        presence_role: "agent".into(),
        offer: json!({}),
        private_consultation: None,
        handoff_preparation: false,
        publication_suspended: false,
    }
}

fn native(runtime: &str) -> NativeMedia {
    NativeMedia {
        target: projection(runtime, &format!("wire-{runtime}")),
        source: None,
        snapshot_stamp: None,
        packet_epoch: None,
        permits_subscriptions: true,
        expires_at: 100,
    }
}

fn context() -> ReplaceContext {
    ReplaceContext {
        operation_record_id: "rec".into(),
        conversation_id: "c".into(),
        session_id: "s".into(),
        participant_id: "p".into(),
        identity_id: "i".into(),
        membership_epoch: 9,
        role: "agent".into(),
        source_connection_id: "wire-source".into(),
        source_runtime_connection_id: "source".into(),
        source_generation: 2,
        retained_connection_id: "wire-retained".into(),
        retained_runtime_connection_id: "retained".into(),
        retained_generation: 1,
        candidate_connection_id: None,
        target_endpoint_id: "e".into(),
        target_endpoint_revision: 1,
        target_device_id: "d".into(),
        target_device_kind: "phone".into(),
        target_device_platform: "ios".into(),
        target_transport: EndpointTransport::Quic,
        target_address: "addr".into(),
        target_capabilities: vec![],
        target_secret_ref: None,
        target_route_owner_id: "owner".into(),
        sealed: (),
    }
}

fn media() -> Arc<TargetMedia> {
    Arc::new(TargetMedia {
        source: Arc::new(Preparation {
            context: context(),
            caller: session(),
            source: SourceMedia::Native(Box::new(native("source"))),
            source_session: session(),
            accepted_capabilities: json!({}),
            retained: native("retained"),
            expires_at: 100,
        }),
        target: projection("target", "wire-target"),
        expires_at: 100,
    })
}

/// A snapshot with media, a plain scene, and current leases of every kind.
fn fixture() -> (ReplaceLive, LiveGenerations, BTreeMap<LeaseKind, Lease>) {
    let mut owner = LiveGenerations::default();
    let leases: BTreeMap<_, _> = [
        LeaseKind::Start,
        LeaseKind::Preparation,
        LeaseKind::SceneSnapshot,
        LeaseKind::Target,
    ]
    .into_iter()
    .map(|k| (k, owner.issue(k, OP)))
    .collect();
    let scene = Scene {
        media: media(),
        existing: BTreeMap::from([(("pub".to_owned(), None), native("pub"))]),
        current_sources: Default::default(),
        receive: [("target".to_owned(), "pub".to_owned())].into(),
        supports_native_quic_established_cut: false,
        expires_at: 100,
    };
    let live = ReplaceLive {
        original: OP.into(),
        leases: owner.snapshot(),
        media: Some(media()),
        receiver_epoch: Some(1),
        scene: crate::replace::live::SceneReads {
            plain: Some(Arc::new(scene)),
            ..Default::default()
        },
        ..ReplaceLive::default()
    };
    (live, owner, leases)
}

fn pending() -> Pending {
    Pending {
        connection: "target".into(),
        session: "s".into(),
        conversation: "c".into(),
        generation: 3,
        endpoint: "e".into(),
        device: "d".into(),
        replaces: Some("source".into()),
        source: "source".into(),
        retained: "retained".into(),
        presence_role: "agent".into(),
        credential: "cred".into(),
        owner_key: "owner".into(),
        participant: "p".into(),
        membership_epoch: 9,
    }
}
fn member() -> CurrentMember {
    CurrentMember {
        participant_id: "p".into(),
        identity_id: "i".into(),
        membership_epoch: 9,
        active: true,
        present: true,
    }
}
fn root() -> RootState {
    RootState {
        present: true,
        packet_cancelled: false,
        committed: false,
    }
}
fn a_scope() -> Scope {
    Scope {
        connection: "target".into(),
        session: "s".into(),
        conversation: "c".into(),
        credential: "cred".into(),
    }
}

type Mutations<'a, T> = &'a [(&'a str, fn(&mut T))];

/// The base case must admit; each one-field mutation must refuse with `want`.
fn each_one_off<T: Clone>(
    base: T,
    mutations: Mutations<'_, T>,
    want: LiveRefusal,
    check: impl Fn(&T) -> Admit<()>,
) {
    assert_eq!(check(&base), Ok(()), "base case");
    for (name, mutate) in mutations {
        let mut case = base.clone();
        mutate(&mut case);
        assert_eq!(check(&case), Err(want.clone()), "{name}");
    }
}

#[test]
fn scope_refuses_any_foreign_field_and_a_dead_cancelled_or_committed_root() {
    type C = (RootState, Scope);
    let mutations: Mutations<C> = &[
        ("connection", |c| c.1.connection = "other".into()),
        ("session", |c| c.1.session = "other".into()),
        ("conversation", |c| c.1.conversation = "other".into()),
        ("credential", |c| c.1.credential = "other".into()),
        ("root gone", |c| c.0.present = false),
        ("packet cancelled", |c| c.0.packet_cancelled = true),
        ("committed", |c| c.0.committed = true),
    ];
    each_one_off(
        (root(), a_scope()),
        mutations,
        LiveRefusal::Forbidden,
        |(r, s)| scope(&pending(), *r, s),
    );
}

fn req(id: &str, medium: Medium, direction: Direction) -> Requested {
    Requested {
        logical_id: id.into(),
        medium,
        direction,
    }
}

#[test]
fn start_intents_are_initialize_exact_plan_at_zero_and_mute_receivers_at_one() {
    let selected = vec![
        req("a", Medium::Audio, Direction::SendReceive),
        req("v", Medium::Video, Direction::Send),
        req("r", Medium::Video, Direction::Receive),
    ];
    let change = |expected, desired: Vec<Requested>, replace_empty| ControlIntent::Change {
        expected,
        desired,
        replace_empty,
    };
    let gate = |expected, streams: &[&str], action| ControlIntent::Gate {
        expected,
        streams: streams.iter().map(|s| s.to_string()).collect(),
        action,
    };
    let ok = |i: &ControlIntent| start_intent(&selected, i).is_ok();
    assert!(ok(&ControlIntent::Initialize));
    assert!(ok(&change(0, selected.clone(), true)));
    assert!(ok(&gate(1, &["a", "r"], GateAction::Mute)));

    assert!(!ok(&ControlIntent::Other));
    assert!(!ok(&change(1, selected.clone(), true)), "wrong revision");
    assert!(!ok(&change(0, selected.clone(), false)), "replaces streams");
    assert!(!ok(&change(0, selected[..2].to_vec(), true)), "subset");
    let mut reordered = selected.clone();
    reordered.swap(0, 1);
    assert!(!ok(&change(0, reordered, true)), "reordered");
    assert!(
        !ok(&gate(0, &["a", "r"], GateAction::Mute)),
        "gate revision"
    );
    assert!(!ok(&gate(1, &["a", "r"], GateAction::Unmute)), "unmute");
    assert!(!ok(&gate(1, &["a"], GateAction::Mute)), "misses a receiver");
    assert!(
        !ok(&gate(1, &["a", "v", "r"], GateAction::Mute)),
        "mutes a sender"
    );
    assert!(!ok(&gate(1, &["r", "a"], GateAction::Mute)), "reordered");
}

#[test]
fn held_needs_same_policy_current_start_fresh_authority_and_time_left() {
    let (live, mut owner, leases) = fixture();
    let start = &leases[&LeaseKind::Start];
    let now = Instant::now();
    let deadline = now + Duration::from_secs(5);
    let authority = Authority {
        credential_current: true,
        cancelled: false,
    };
    assert_eq!(held(&live, true, start, authority, now, deadline), Ok(()));
    let forbidden = Err(LiveRefusal::Forbidden);
    assert_eq!(
        held(&live, false, start, authority, now, deadline),
        forbidden
    );
    assert_eq!(
        held(
            &live,
            true,
            &leases[&LeaseKind::Target],
            authority,
            now,
            deadline
        ),
        forbidden,
        "another lease kind"
    );
    let stale = Authority {
        credential_current: false,
        ..authority
    };
    assert_eq!(held(&live, true, start, stale, now, deadline), forbidden);
    let cancelled = Authority {
        cancelled: true,
        ..authority
    };
    assert_eq!(
        held(&live, true, start, cancelled, now, deadline),
        forbidden
    );
    assert_eq!(
        held(&live, true, start, authority, deadline, deadline),
        forbidden,
        "deadline passed"
    );
    // The owner reissued the start lease: the held one is stale.
    owner.issue(LeaseKind::Start, OP);
    let later = ReplaceLive {
        leases: owner.snapshot(),
        ..live
    };
    assert_eq!(
        held(&later, true, start, authority, now, deadline),
        Err(LiveRefusal::Stale)
    );
}

#[test]
fn preparation_is_only_the_prepared_operation_under_a_current_lease() {
    let (live, mut owner, leases) = fixture();
    let l = &leases[&LeaseKind::Preparation];
    assert_eq!(preparation(&live, Some("op"), "op", Some(l)), Ok(()));
    let forbidden = Err(LiveRefusal::Forbidden);
    assert_eq!(preparation(&live, Some("op"), "other", Some(l)), forbidden);
    assert_eq!(preparation(&live, None, "op", Some(l)), forbidden);
    assert_eq!(
        preparation(&live, Some("op"), "op", Some(&leases[&LeaseKind::Start])),
        forbidden,
        "another lease kind"
    );
    assert_eq!(
        preparation(&live, Some("op"), "op", None),
        Err(LiveRefusal::Missing("preparation"))
    );
    owner.revoke(LeaseKind::Preparation, OP);
    let later = ReplaceLive {
        leases: owner.snapshot(),
        ..live
    };
    assert_eq!(
        preparation(&later, Some("op"), "op", Some(l)),
        Err(LiveRefusal::Stale)
    );
}

fn cap(medium: Medium, formats: &[&str]) -> Capability {
    Capability {
        medium,
        formats: formats.iter().map(|f| f.to_string()).collect(),
    }
}

#[test]
fn owner_binds_only_the_exact_target_and_grants_shared_media_per_direction() {
    let (live, _, leases) = fixture();
    let read = &leases[&LeaseKind::Start];
    let local = Capabilities {
        send: vec![
            cap(Medium::Audio, &["opus"]),
            cap(Medium::Video, &["vp8"]),
            cap(Medium::Other, &["x"]),
        ],
        receive: vec![cap(Medium::Audio, &["opus"]), cap(Medium::Data, &["sctp"])],
    };
    let remote = Capabilities {
        send: vec![cap(Medium::Audio, &["pcmu"]), cap(Medium::Data, &["sctp"])],
        receive: vec![
            cap(Medium::Audio, &["opus", "pcmu"]),
            cap(Medium::Video, &["h264"]),
            cap(Medium::Other, &["x"]),
        ],
    };
    let target = control_media(&live).expect("media").target.clone();
    let grant = owner(
        &live,
        &pending(),
        Some(&member()),
        read,
        &target,
        &local,
        &remote,
    )
    .expect("owner");
    // Video has no shared format; Other never counts.
    assert_eq!(grant.send_media, BTreeSet::from([Medium::Audio]));
    // Audio formats differ; data is shared.
    assert_eq!(grant.receive_media, BTreeSet::from([Medium::Data]));
    assert!(grant.may_control && !grant.may_route_source);
    assert_eq!(
        (grant.identity_id.as_str(), grant.endpoint_id.as_str()),
        ("i", "e")
    );
    assert_eq!(
        (grant.device_id.as_str(), grant.endpoint_address.as_str()),
        ("d", "addr")
    );

    let foreign = Lease {
        original: "op-2".into(),
        ..read.clone()
    };
    assert_eq!(
        owner(
            &live,
            &pending(),
            Some(&member()),
            &foreign,
            &target,
            &local,
            &remote
        ),
        Err(LiveRefusal::Stale),
        "another replace's lease"
    );
    type C = (Pending, ConnectionProjection);
    let mutations: Mutations<C> = &[
        ("connection", |c| c.1.runtime_connection_id = "other".into()),
        ("generation", |c| c.1.connection.generation = 4),
        ("endpoint", |c| c.1.connection.endpoint_id = "other".into()),
        ("device", |c| c.1.device_id = "other".into()),
        ("role", |c| c.1.presence_role = "customer".into()),
        ("replaces other", |c| c.0.replaces = Some("other".into())),
        ("replaces none", |c| c.0.replaces = None),
    ];
    each_one_off(
        (pending(), target),
        mutations,
        LiveRefusal::Forbidden,
        |(p, t)| owner(&live, p, Some(&member()), read, t, &local, &remote).map(|_| ()),
    );
}

#[test]
fn owner_refuses_unless_the_principal_is_the_current_present_member_of_the_binding() {
    let (live, _, leases) = fixture();
    let read = &leases[&LeaseKind::Start];
    let target = control_media(&live).expect("media").target.clone();
    let none = Capabilities::default();
    assert_eq!(
        owner(&live, &pending(), None, read, &target, &none, &none),
        Err(LiveRefusal::Forbidden),
        "no current membership"
    );
    type C = (CurrentMember, Pending, ConnectionProjection);
    let mutations: Mutations<C> = &[
        ("member inactive", |c| c.0.active = false),
        ("appearance not current", |c| c.0.present = false),
        ("other participant", |c| c.0.participant_id = "other".into()),
        ("other identity", |c| c.0.identity_id = "other".into()),
        ("old epoch", |c| c.0.membership_epoch = 8),
        ("target actor removed", |c| c.2.session.actor.active = false),
        ("target session absent", |c| c.2.session.present = false),
        ("target actor other epoch", |c| {
            c.2.session.actor.membership_epoch = 10
        }),
        ("binding for another participant", |c| {
            c.1.participant = "other".into()
        }),
        ("binding at another epoch", |c| c.1.membership_epoch = 10),
    ];
    each_one_off(
        (member(), pending(), target),
        mutations,
        LiveRefusal::Forbidden,
        |(m, p, t)| owner(&live, p, Some(m), read, t, &none, &none).map(|_| ()),
    );
}

#[test]
fn control_media_is_the_owner_read_and_refuses_when_it_is_missing() {
    let (live, _, _) = fixture();
    assert!(control_media(&live).is_ok());
    assert_eq!(
        control_media(&ReplaceLive::default()).err(),
        Some(LiveRefusal::Missing("media"))
    );
}

fn epoch_scope() -> EpochScope {
    EpochScope {
        publisher: false,
        connection: "target".into(),
        generation: 3,
        session: "s".into(),
        wire_conversation: Some("c".into()),
        wire_session: "s".into(),
        wire_connection: "wire-target".into(),
        owner_key: "owner".into(),
        participant: "p".into(),
        membership_epoch: 9,
        device: "d".into(),
        endpoint: "e".into(),
        identity: "i".into(),
        credential: "cred".into(),
    }
}

#[test]
fn receiver_epoch_refuses_publishers_stale_media_and_every_foreign_scope_field() {
    let (live, mut owner, leases) = fixture();
    let read = &leases[&LeaseKind::Start];
    let run = |live: &ReplaceLive, root: RootState, preroll: bool, s: &EpochScope| {
        receiver_epoch(live, &pending(), read, root, preroll, s).map(|_| ())
    };
    let mutations: Mutations<EpochScope> = &[
        ("publisher", |s| s.publisher = true),
        ("connection", |s| s.connection = "other".into()),
        ("generation", |s| s.generation = 4),
        ("session", |s| s.session = "other".into()),
        ("wire conversation", |s| {
            s.wire_conversation = Some("other".into())
        }),
        ("no wire conversation", |s| s.wire_conversation = None),
        ("wire session", |s| s.wire_session = "other".into()),
        ("wire connection", |s| s.wire_connection = "other".into()),
        ("owner", |s| s.owner_key = "other".into()),
        ("participant", |s| s.participant = "other".into()),
        ("membership epoch", |s| s.membership_epoch = 10),
        ("device", |s| s.device = "other".into()),
        ("endpoint", |s| s.endpoint = "other".into()),
        ("identity", |s| s.identity = "other".into()),
        ("credential", |s| s.credential = "other".into()),
    ];
    each_one_off(epoch_scope(), mutations, LiveRefusal::Forbidden, |s| {
        run(&live, root(), true, s)
    });
    let s = epoch_scope();
    assert_eq!(run(&live, root(), false, &s), Err(LiveRefusal::Busy));
    for r in [
        RootState {
            present: false,
            ..root()
        },
        RootState {
            packet_cancelled: true,
            ..root()
        },
        RootState {
            committed: true,
            ..root()
        },
    ] {
        assert_eq!(
            run(&live, r, true, &s),
            Err(LiveRefusal::Forbidden),
            "{r:?}"
        );
    }
    let no_epoch = ReplaceLive {
        receiver_epoch: None,
        ..live.clone()
    };
    assert_eq!(
        run(&no_epoch, root(), true, &s),
        Err(LiveRefusal::Missing("receiver_epoch"))
    );
    owner.issue(LeaseKind::Start, OP);
    let later = ReplaceLive {
        leases: owner.snapshot(),
        ..live
    };
    assert_eq!(run(&later, root(), true, &s), Err(LiveRefusal::Stale));
}

fn entry(connection: &str, session: &str, selected: Vec<Requested>) -> RouteEntry {
    RouteEntry {
        connection: connection.into(),
        session: session.into(),
        selected,
    }
}
fn source() -> Source {
    Source {
        session: "s".into(),
        connection: "pub".into(),
        logical_id: "v".into(),
    }
}

#[test]
fn routes_are_source_retained_and_publisher_deduplicated_in_id_order() {
    assert_eq!(
        route_ids(&pending(), &source()),
        ["pub", "retained", "source"]
    );
    let from_retained = Source {
        connection: "retained".into(),
        ..source()
    };
    assert_eq!(
        route_ids(&pending(), &from_retained),
        ["retained", "source"]
    );
}

#[test]
fn publisher_and_medium_come_only_from_the_scope_session_entry() {
    let entries = vec![
        entry("retained", "s", vec![]),
        entry("pub", "s", vec![req("v", Medium::Video, Direction::Send)]),
    ];
    let (found, medium) = publisher(&pending(), &entries, "s", &source());
    assert_eq!(found.map(|e| e.connection.as_str()), Some("pub"));
    assert_eq!(medium, Some(Medium::Video));
    assert_eq!(
        publisher(&pending(), &entries, "other", &source()),
        (None, None)
    );
    let unselected = Source {
        logical_id: "a".into(),
        ..source()
    };
    let (found, medium) = publisher(&pending(), &entries, "s", &unselected);
    assert!(found.is_some() && medium.is_none());
}

#[test]
fn an_unrelated_peer_never_publishes_or_joins_the_route() {
    // "peer" is in the session but is neither the intent source, the
    // retained connection nor the requested publisher.
    let entries = vec![
        entry("peer", "s", vec![req("v", Medium::Video, Direction::Send)]),
        entry("pub", "s", vec![req("v", Medium::Video, Direction::Send)]),
        entry("retained", "s", vec![]),
        entry("source", "s", vec![]),
    ];
    let from_peer = Source {
        connection: "peer".into(),
        ..source()
    };
    // A peer only joins when it is the requested publisher itself.
    let (found, _) = publisher(&pending(), &entries, "s", &source());
    assert_eq!(found.map(|e| e.connection.as_str()), Some("pub"));
    let route = |e: Enrollment| match e {
        Enrollment::Register { route } => route,
        other => panic!("{other:?}"),
    };
    let enrolled =
        route(enroll(&Routes::default(), &pending(), &entries, &source()).expect("enroll"));
    assert_eq!(enrolled, ["pub", "retained", "source"], "peer left out");
    let enrolled =
        route(enroll(&Routes::default(), &pending(), &entries, &from_peer).expect("enroll"));
    assert_eq!(enrolled, ["peer", "retained", "source"], "pub left out");

    // A publisher absent from the registry is refused even though another
    // unrelated connection is present.
    let only_peer = vec![entry("peer", "s", vec![])];
    assert_eq!(
        enroll(&Routes::default(), &pending(), &only_peer, &source()),
        Err(EnrollRefusal::Live(LiveRefusal::Forbidden))
    );
    assert_eq!(
        publisher(&pending(), &only_peer, "s", &source()),
        (None, None)
    );
}

#[test]
fn receive_gate_needs_readiness_or_an_exact_unpublished_public_video_scope() {
    let ready = |gate_present, permits| ReceiveGate::Ready {
        gate_present,
        permits,
    };
    assert_eq!(receive_gate(&ready(true, true)), Ok(()));
    assert_eq!(
        receive_gate(&ready(false, true)),
        Err(LiveRefusal::Missing("readiness"))
    );
    assert_eq!(
        receive_gate(&ready(true, false)),
        Err(LiveRefusal::Forbidden)
    );
    fn flip(g: &mut ReceiveGate, i: usize) {
        if let ReceiveGate::PublicVideo {
            current,
            published,
            root_matches,
            same_intent,
            same_scope,
            same_source,
        } = g
        {
            let f = [
                current,
                published,
                root_matches,
                same_intent,
                same_scope,
                same_source,
            ];
            *f[i] = !*f[i];
        }
    }
    let mutations: Mutations<ReceiveGate> = &[
        ("stale", |g| flip(g, 0)),
        ("published", |g| flip(g, 1)),
        ("root", |g| flip(g, 2)),
        ("intent", |g| flip(g, 3)),
        ("scope", |g| flip(g, 4)),
        ("source", |g| flip(g, 5)),
    ];
    let base = ReceiveGate::PublicVideo {
        current: true,
        published: false,
        root_matches: true,
        same_intent: true,
        same_scope: true,
        same_source: true,
    };
    each_one_off(base, mutations, LiveRefusal::Forbidden, receive_gate);
}

#[test]
fn receive_scene_needs_a_current_snapshot_permission_publisher_and_source_media() {
    let (live, mut owner, leases) = fixture();
    let snapshot = Some(&leases[&LeaseKind::SceneSnapshot]);
    let e = entry("pub", "s", vec![]);
    let (_, projection) =
        receive_scene(&live, snapshot, &a_scope(), &source(), Some(&e)).expect("admitted");
    assert_eq!(projection.runtime_connection_id, "pub");

    let refused = |live: &ReplaceLive, snapshot, scope: &Scope, source: &Source, publisher| {
        receive_scene(live, snapshot, scope, source, publisher)
            .map(|_| ())
            .expect_err("refused")
    };
    let forbidden = LiveRefusal::Forbidden;
    let other_target = Scope {
        connection: "other".into(),
        ..a_scope()
    };
    assert_eq!(
        refused(&live, snapshot, &other_target, &source(), Some(&e)),
        forbidden,
        "scene does not permit this receive"
    );
    assert_eq!(
        refused(&live, snapshot, &a_scope(), &source(), None),
        forbidden,
        "no publisher entry"
    );
    let mut no_media = (**live.scene.plain.as_ref().expect("scene")).clone();
    no_media.existing.clear();
    let without = ReplaceLive {
        scene: crate::replace::live::SceneReads {
            plain: Some(Arc::new(no_media)),
            ..Default::default()
        },
        ..live.clone()
    };
    assert_eq!(
        refused(&without, snapshot, &a_scope(), &source(), Some(&e)),
        forbidden,
        "no source media in the scene"
    );
    assert_eq!(
        refused(
            &live,
            Some(&leases[&LeaseKind::Start]),
            &a_scope(),
            &source(),
            Some(&e)
        ),
        forbidden,
        "another lease kind"
    );
    assert_eq!(
        refused(&live, None, &a_scope(), &source(), Some(&e)),
        LiveRefusal::Missing("scene_snapshot")
    );
    assert_eq!(
        refused(
            &ReplaceLive {
                scene: Default::default(),
                ..live.clone()
            },
            snapshot,
            &a_scope(),
            &source(),
            Some(&e)
        ),
        LiveRefusal::Missing("scene.plain")
    );
    owner.revoke(LeaseKind::SceneSnapshot, OP);
    let later = ReplaceLive {
        leases: owner.snapshot(),
        ..live
    };
    assert_eq!(
        refused(&later, snapshot, &a_scope(), &source(), Some(&e)),
        LiveRefusal::Stale
    );
}

#[test]
fn enrollment_registers_once_needs_the_publisher_and_caps_routes() {
    let entries = vec![
        entry("pub", "s", vec![]),
        entry("retained", "s", vec![]),
        entry("foreign", "other", vec![]),
    ];
    let route: Vec<String> = vec!["pub".into(), "retained".into()];
    let mut routes = Routes::default();
    let mut owner = LiveGenerations::default();
    let first = enroll(&routes, &pending(), &entries, &source()).expect("enroll");
    assert_eq!(
        first,
        Enrollment::Register {
            route: route.clone()
        }
    );
    let effect = routes.apply(first, &mut owner, OP).expect("registered");
    let lease = routes.lease(&route).expect("lease").clone();
    assert_eq!(
        effect,
        MediaEffect::SceneSnapshotRegistered {
            lease: lease.clone()
        }
    );
    assert!(owner.current(&lease));
    assert_eq!(
        enroll(&routes, &pending(), &entries, &source()),
        Ok(Enrollment::AlreadyEnrolled)
    );
    assert_eq!(
        routes.apply(Enrollment::AlreadyEnrolled, &mut owner, OP),
        None
    );
    assert!(owner.current(&lease), "no reissue for an enrolled route");

    let absent = Source {
        connection: "foreign".into(),
        ..source()
    };
    assert_eq!(
        enroll(&routes, &pending(), &entries, &absent),
        Err(EnrollRefusal::Live(LiveRefusal::Forbidden)),
        "publisher outside the source session"
    );

    let mut full = Routes::default();
    for i in 0..ROUTE_CAPACITY - 1 {
        full.apply(
            Enrollment::Register {
                route: vec![i.to_string()],
            },
            &mut owner,
            OP,
        );
    }
    assert!(matches!(
        enroll(&full, &pending(), &entries, &source()),
        Ok(Enrollment::Register { .. })
    ));
    full.apply(
        Enrollment::Register {
            route: vec!["last".into()],
        },
        &mut owner,
        OP,
    );
    assert_eq!(full.len(), ROUTE_CAPACITY);
    assert_eq!(
        enroll(&full, &pending(), &entries, &source()),
        Err(EnrollRefusal::Capacity)
    );
}

/// The durable writer: only accept, begin_effect for the physical cut and
/// the finish exist. This fake panics on every one of them, and on any other
/// write the media path might try to hand it.
#[derive(Default)]
struct FakeDurable;
impl FakeDurable {
    fn accept(&mut self) {
        panic!("media path wrote accept");
    }
    fn begin_effect(&mut self) {
        panic!("media path wrote begin_effect");
    }
    fn finish(&mut self) {
        panic!("media path wrote finish");
    }
    fn write(&mut self, effect: &MediaEffect) {
        panic!("media path wrote per-phase progress durably: {effect:?}");
    }
}

#[test]
fn a_whole_media_path_run_keeps_its_progress_in_owner_memory() {
    let mut durable = FakeDurable;
    // Only per-phase effects may come out of the media path; none of them
    // is one of the three durable writes, so none is handed to `durable`.
    let mut to_durable = |effect: &MediaEffect| match effect {
        MediaEffect::SceneSnapshotRegistered { .. } => {}
        other => durable.write(other),
    };
    let (live, mut gens, leases) = fixture();
    let mut routes = Routes::default();
    let mut memory = Vec::new();
    let p = pending();
    let now = Instant::now();
    let authority = Authority {
        credential_current: true,
        cancelled: false,
    };
    scope(&p, root(), &a_scope()).expect("scope");
    preparation(&live, Some("op"), "op", leases.get(&LeaseKind::Preparation)).expect("preparation");
    held(
        &live,
        true,
        &leases[&LeaseKind::Start],
        authority,
        now,
        now + Duration::from_secs(1),
    )
    .expect("held");
    let target = control_media(&live).expect("media").target.clone();
    owner(
        &live,
        &p,
        Some(&member()),
        &leases[&LeaseKind::Start],
        &target,
        &Capabilities::default(),
        &Capabilities::default(),
    )
    .expect("owner");
    let entries = vec![
        entry("pub", "s", vec![req("v", Medium::Video, Direction::Send)]),
        entry("retained", "s", vec![]),
    ];
    for _ in 0..2 {
        let e = enroll(&routes, &pending(), &entries, &source()).expect("enroll");
        if let Some(effect) = routes.apply(e, &mut gens, OP) {
            to_durable(&effect);
            memory.push(effect);
        }
    }
    assert_eq!(memory.len(), 1, "enrolled once, in owner memory");
    // The scene snapshot lease the owner issued on enrollment admits receive.
    let route = vec!["pub".to_owned(), "retained".to_owned()];
    let live = ReplaceLive {
        leases: gens.snapshot(),
        ..live
    };
    receive_gate(&ReceiveGate::Ready {
        gate_present: true,
        permits: true,
    })
    .expect("gate");
    let (found, _) = publisher(&pending(), &entries, "s", &source());
    receive_scene(&live, routes.lease(&route), &a_scope(), &source(), found).expect("receive");
    receiver_epoch(
        &live,
        &p,
        &leases[&LeaseKind::Start],
        root(),
        true,
        &epoch_scope(),
    )
    .expect("receiver epoch");
    // Prove the fake is armed: the three durable writes all panic.
    for write in [
        FakeDurable::accept,
        FakeDurable::begin_effect,
        FakeDurable::finish,
    ] {
        let caught = std::panic::catch_unwind(|| write(&mut FakeDurable));
        assert!(caught.is_err());
    }
}
