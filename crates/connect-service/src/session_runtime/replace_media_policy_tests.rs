//! Counter-tests for A3, A5 and A7: each admits the exact case and refuses
//! when one input differs.
use super::*;
use connect_media::replace::live::SessionProjection;
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::{EndpointTransport, IdentityKind};
use connect_protocol::session_control::SessionView;
use rvoip_core::ids::{ConnectionId, ConversationId, ParticipantId, SessionId, StreamId};
use rvoip_core::stream_lifecycle::{DesiredStream, MediaFormat, StreamDirection};
use serde_json::json;
use std::cell::RefCell;

/// `StreamControlError` has no `PartialEq`: compare results by `Debug`.
fn same<T: std::fmt::Debug>(left: ControlResult<T>, right: ControlResult<T>) {
    assert_eq!(format!("{left:?}"), format!("{right:?}"));
}

// ------------------------------------------------------------------ A3 ---

/// A recording activation: the owner is the list of narrowings applied.
#[derive(Default)]
struct Act {
    confirmed: bool,
    refuse: bool,
}
impl Narrowing for Act {
    type Owner = Vec<&'static str>;
    type Pending = ();
    type Prepared = ();
    fn confirmed(&self) -> bool {
        self.confirmed
    }
    fn current_replacement(
        &self,
        mut owner: Vec<&'static str>,
        _: &Vec<&'static str>,
        _: &(),
    ) -> ControlResult<Vec<&'static str>> {
        if self.refuse {
            return Err(StreamControlError::Authority);
        }
        owner.push("current_replacement");
        Ok(owner)
    }
    fn prepare_replacement(
        &self,
        _: &(),
        mut owner: Vec<&'static str>,
        _: &Vec<&'static str>,
        _: &(),
    ) -> ControlResult<Vec<&'static str>> {
        if self.refuse {
            return Err(StreamControlError::Authority);
        }
        owner.push("prepare_replacement");
        Ok(owner)
    }
}

fn run(act: Option<&Act>, path: Path<'_, ()>) -> ControlResult<Vec<&'static str>> {
    narrow(act, path, vec!["owner"], &vec!["source"], &())
}

/// A3 counter-test: control, receive and preparation owners all pass
/// through the replacement activation; without one they refuse NotReady,
/// and its refusal is the path's refusal. Only an unconfirmed held control
/// keeps the bare owner, as before.
#[test]
fn every_path_narrows_through_the_replacement_activation() {
    let act = Act {
        confirmed: true,
        ..Act::default()
    };
    for path in [Path::Control, Path::Receive, Path::HeldControl] {
        same(
            run(Some(&act), path),
            Ok(vec!["owner", "current_replacement"]),
        );
    }
    same(
        run(Some(&act), Path::Prepared(&())),
        Ok(vec!["owner", "prepare_replacement"]),
    );
    for path in [Path::Control, Path::Receive, Path::Prepared(&())] {
        same(run(None, path), Err(StreamControlError::NotReady));
    }
    let refusing = Act {
        confirmed: true,
        refuse: true,
    };
    for path in [
        Path::Control,
        Path::Receive,
        Path::HeldControl,
        Path::Prepared(&()),
    ] {
        same(
            run(Some(&refusing), path),
            Err(StreamControlError::Authority),
        );
    }
    let unconfirmed = Act::default();
    same(
        run(Some(&unconfirmed), Path::HeldControl),
        Ok(vec!["owner"]),
    );
    same(run(None, Path::HeldControl), Ok(vec!["owner"]));
    same(
        run(Some(&unconfirmed), Path::Control),
        Ok(vec!["owner", "current_replacement"]),
    );
}

// ------------------------------------------------------------------ A5 ---

fn view() -> ConnectionProjection {
    let session: SessionView = serde_json::from_value(json!({
        "id": "s", "conversation_id": "c", "state": "active", "media": ["audio"],
        "intent": null, "capabilities_offer": {"audio": ["opus"]}, "codec_preferences": [],
        "is_main": true, "revision": 1, "topology_revision": 1,
        "created_at": 0, "updated_at": 0, "ended_reason": null
    }))
    .expect("session view");
    ConnectionProjection {
        session: SessionProjection {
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
        },
        connection: PreparedConnection {
            connection_id: "wire-pub".into(),
            conversation_id: "c".into(),
            session_id: "s".into(),
            participant_id: "p".into(),
            membership_epoch: 9,
            endpoint_id: "e".into(),
            generation: 3,
            revision: 1,
            state: "active".into(),
        },
        runtime_connection_id: "pub".into(),
        device_id: "d".into(),
        endpoint_address: "addr".into(),
        endpoint_transport: EndpointTransport::Quic,
        endpoint_capabilities: vec!["audio".into()],
        accepted_capabilities: json!({"audio": ["opus"]}),
        presence_role: "agent".into(),
        offer: json!({}),
        private_consultation: None,
        handoff_preparation: false,
        publication_suspended: false,
    }
}

fn source() -> MediaSource {
    MediaSource {
        conversation: ConversationId::from_string("c"),
        session: SessionId::from_string("s"),
        connection: ConnectionId::from_string("pub"),
        participant: ParticipantId::from_string("p"),
        membership_epoch: 9,
        connection_generation: 3,
        logical_id: StreamId::from_string("mic"),
        transport_id: StreamId::from_string("t"),
        stream_generation: 1,
    }
}

fn publisher() -> RouteEntry {
    RouteEntry {
        connection: "pub".into(),
        session: "s".into(),
        selected: vec![],
    }
}

fn selected() -> Vec<NegotiatedStream> {
    vec![NegotiatedStream {
        requested: DesiredStream {
            logical_id: StreamId::from_string("mic"),
            medium: Medium::Audio,
            direction: StreamDirection::Both,
        },
        format: MediaFormat::Encoded {
            name: "opus".into(),
            clock_rate_hz: 48000,
            channels: 2,
            fmtp: None,
        },
    }]
}

/// A5 counter-test: the exact publisher matches; any one differing fact of
/// the rvoip source, the scene's publisher, its selection, its projection or
/// its activation generation refuses.
#[test]
fn the_source_must_be_exactly_the_scenes_publisher() {
    let ok = || source_matches(&source(), &publisher(), &selected(), &view(), 3);
    same(ok(), Ok(()));

    type Change = fn(
        &mut MediaSource,
        &mut RouteEntry,
        &mut Vec<NegotiatedStream>,
        &mut ConnectionProjection,
        &mut u64,
    );
    let authority: [(&str, Change); 13] = [
        ("conversation", |s, _, _, _, _| {
            s.conversation = ConversationId::from_string("c2")
        }),
        ("session", |s, _, _, _, _| {
            s.session = SessionId::from_string("s2")
        }),
        ("connection", |s, _, _, _, _| {
            s.connection = ConnectionId::from_string("other")
        }),
        ("participant", |s, _, _, _, _| {
            s.participant = ParticipantId::from_string("p2")
        }),
        ("epoch", |s, _, _, _, _| s.membership_epoch = 8),
        ("generation", |s, _, _, _, _| s.connection_generation = 4),
        ("logical", |s, _, _, _, _| {
            s.logical_id = StreamId::from_string("cam")
        }),
        ("route connection", |_, r, _, _, _| {
            r.connection = "other".into()
        }),
        ("route session", |_, r, _, _, _| r.session = "s2".into()),
        ("not selected", |_, _, sel, _, _| sel.clear()),
        ("endpoint lacks audio", |_, _, _, v, _| {
            v.endpoint_capabilities.clear()
        }),
        ("session refuses codec", |_, _, _, v, _| {
            v.accepted_capabilities = json!({"audio": ["pcmu"]})
        }),
        ("activation generation", |_, _, _, _, g| *g = 2),
    ];
    for (name, change) in authority {
        let (mut s, mut r, mut sel, mut v, mut g) = (source(), publisher(), selected(), view(), 3);
        change(&mut s, &mut r, &mut sel, &mut v, &mut g);
        assert!(
            matches!(
                source_matches(&s, &r, &sel, &v, g),
                Err(StreamControlError::Authority)
            ),
            "{name}"
        );
    }
    let mut v = view();
    v.connection.state = "pending".into();
    same(
        source_matches(&source(), &publisher(), &selected(), &v, 3),
        Err(StreamControlError::NotReady),
    );
}

// ------------------------------------------------------------------ A7 ---

fn pending() -> Pending {
    Pending {
        connection: "phone".into(),
        session: "s".into(),
        conversation: "c".into(),
        generation: 1,
        endpoint: "e".into(),
        device: "d".into(),
        replaces: None,
        source: "laptop".into(),
        retained: "desk".into(),
        presence_role: "agent".into(),
        credential: "cred".into(),
        owner_key: "k".into(),
        participant: "p".into(),
        membership_epoch: 9,
    }
}

/// A7 counter-test: the registry is asked for the source, the retained peer
/// and the publisher only (deduplicated); an entry in another session, or
/// one the registry answers for a different connection, never reaches the
/// route.
#[test]
fn only_the_route_owners_in_the_source_session_reach_the_route() {
    let asked = RefCell::new(Vec::new());
    let registry = |id: &str| -> Option<(String, String)> {
        asked.borrow_mut().push(id.to_owned());
        match id {
            "laptop" => Some(("laptop".into(), "s".into())),
            "desk" => Some(("desk".into(), "other-session".into())),
            "pub" => Some(("intruder".into(), "s".into())),
            _ => Some((id.to_owned(), "s".into())),
        }
    };
    let describe = |e: &(String, String)| RouteEntry {
        connection: e.0.clone(),
        session: e.1.clone(),
        selected: vec![],
    };
    let src = Source {
        session: "s".into(),
        connection: "pub".into(),
        logical_id: "mic".into(),
    };
    let routes = route_entries(&pending(), &src, registry, describe);
    assert_eq!(*asked.borrow(), ["desk", "laptop", "pub"]);
    assert_eq!(
        routes
            .iter()
            .map(|(r, _)| r.connection.as_str())
            .collect::<Vec<_>>(),
        ["laptop"]
    );

    // The publisher is the source itself: asked once.
    asked.borrow_mut().clear();
    let registry = |id: &str| -> Option<(String, String)> {
        asked.borrow_mut().push(id.to_owned());
        Some((id.to_owned(), "s".into()))
    };
    let src = Source {
        session: "s".into(),
        connection: "laptop".into(),
        logical_id: "mic".into(),
    };
    let routes = route_entries(&pending(), &src, registry, describe);
    assert_eq!(*asked.borrow(), ["desk", "laptop"]);
    assert_eq!(routes.len(), 2);
}
