use super::*;
use connect_protocol::{membership::MemberView, provisioning::IdentityKind, session_control};

mod custody;

fn member(id: &str) -> MemberView {
    MemberView {
        participant_id: id.into(),
        identity_id: format!("identity_{id}"),
        conversation_id: "room".into(),
        membership_epoch: 1,
        kind: IdentityKind::Human,
        role: "member".into(),
        active: true,
        removal_reason: None,
    }
}
fn invitation() -> Start {
    let caller = member("caller");
    let target = member("phone");
    let source = Source {
        parent: InitialTelephoneParent::Invitation {
            record_id: "invitation".into(),
            request: session_control::Request {
                operation_id: "invite".into(),
                conversation_id: "room".into(),
                session_id: "session".into(),
                by_participant: Some("caller".into()),
                expected_revision: None,
                action: session_control::Action::Invite {
                    participants: vec!["phone".into()],
                    medium: "voice".into(),
                    intent: "call".into(),
                    capabilities: json!({"audio":["g.711-mu"]}),
                },
            },
        },
        conversation_id: "room".into(),
        session_id: "session".into(),
        caller: caller.clone(),
        target: target.clone(),
        audience: vec![caller, target],
        endpoint_id: "ep".into(),
        endpoint_revision: 1,
        device_id: "device".into(),
        device_kind: "phone".into(),
        device_platform: "test".into(),
        address: "sip:phone@example.org".into(),
        destination: "sip:phone@example.org".into(),
        route_owner_id: "gateway".into(),
    };
    let policy = Policy {
        endpoint_id: "ep".into(),
        endpoint_credential_id: "phone_key".into(),
        route_credential_id: "route_key".into(),
        route_reference: "route".into(),
        sip_authority: "example.org".into(),
        timeout_seconds: 30,
        release_unanswered: false,
    };
    let (digest, intent) = crate::transitions::digest(
        &json!({"parent":source.parent,"target":"phone","policy":policy}),
    )
    .unwrap();
    let operation = format!("tinit_{}", hex::encode(Sha256::digest("invitation\0phone")));
    let origin = Origin {
        tenant: 11,
        actor: 21,
        room: 31,
        id: "record".into(),
        hash: digest.clone(),
        restore: false,
        session: "session".into(),
    };
    Start {
        source,
        policy,
        credential: "caller_key".into(),
        operation,
        digest,
        intent,
        record: "record".into(),
        expires: 40,
        worker: "worker".into(),
        audience: vec![
            (21, "identity_caller".into(), "caller".into(), 1),
            (22, "identity_phone".into(), "phone".into(), 1),
        ],
        public: Some(Invitation {
            connection: "connection".into(),
            tenant: "tenant".into(),
            runtime: "boot".into(),
            origin,
        }),
        ring_limit: None,
        copy: None,
    }
}
fn apply(state: &mut State, action: Action) -> Result<Fact> {
    let b = state.call_basis(None, "record", &action)?;
    let old = state.sip.children.get("record");
    let d = Data {
        origin: b.origin.clone(),
        at: 10,
        revision: old.map_or(1, |v| v.revision + 1),
        previous: old.map_or([0; 32], |v| v.seal),
        action,
        progress: None,
        notice: None,
    };
    let (child, progress, notice) = state.sip_step(&b, &d)?;
    let d = Data {
        progress,
        notice,
        ..d
    };
    let seal = d.sign(&Signer::new_from_slice(&[2; 32]).unwrap())?;
    let signed = Signed { sip: d, seal };
    let fact = signed.sip.fact(serde_json::to_vec(&signed).unwrap())?;
    state.sip.publish(signed.sip, child, seal);
    Ok(fact)
}
fn submitted() -> State {
    submitted_on("boot")
}
fn submitted_on(runtime: &str) -> State {
    let mut s = State::default();
    let mut start = invitation();
    start.public.as_mut().unwrap().runtime = runtime.to_owned();
    apply(&mut s, Action::Prepare(Box::new(start))).unwrap();
    assert!(apply(&mut s, Action::Signal("eff".into())).is_err());
    apply(&mut s, Action::Allocate("attempt".into())).unwrap();
    apply(&mut s, Action::Allocated("core".into(), "call".into())).unwrap();
    apply(&mut s, Action::Signal("eff".into())).unwrap();
    s
}
#[test]
fn a_fenced_submission_needs_original_dialog_absence() {
    let mut s = submitted();
    apply(&mut s, Action::Fence).unwrap();
    assert!(apply(&mut s, Action::Signal("again".into())).is_err());
    assert!(apply(&mut s, Action::Abandon).is_err());
    let release = |call: &str| {
        Action::Retire(json!({"kind":"owned-runtime-absent","generation":1,"call_id":call,"runtime_connection_id":"core"}).to_string())
    };
    assert!(apply(&mut s, release("other")).is_err());
    assert_eq!(s.sip.releases().count(), 1);
    apply(&mut s, release("call")).unwrap();
    assert_eq!(s.sip.releases().count(), 0);
    assert_eq!(
        s.sip.children["record"].view("effects").unwrap()[5],
        "unknown"
    );
    assert_eq!(
        s.sip.children["record"].view("cleanup").unwrap()[5],
        "confirmed"
    );
}

#[test]
fn invitation_never_borrows_private_consent_or_another_participants_epoch() {
    let mut s = State::default();
    let mut forged = invitation();
    forged.audience[1].3 += 1;
    assert!(apply(&mut s, Action::Prepare(Box::new(forged))).is_err());
    let mut s = submitted();
    let obs=json!({"kind":"answered","runtime_connection_id":"core","call_id":"call","codec":"g.711-mu"}).to_string();
    assert!(apply(
        &mut s,
        Action::Answer {
            codec: "g.711-mu".into(),
            observation: obs.clone(),
            accepted: true
        }
    )
    .is_err());
    apply(
        &mut s,
        Action::Observe {
            codec: "g.711-mu".into(),
            observation: obs,
            topology: Some(2),
        },
    )
    .unwrap();
    let ready = || {
        Action::Ready(json!({"connection_id":"connection","membership_epoch":1,"participant_id":"phone",
        "device_id":"device","endpoint_id":"ep","generation":1,"stream_revision":1,"codec":"g.711-mu"}).to_string())
    };
    assert!(apply(&mut s, ready()).is_err());
    assert!(apply(&mut s, Action::Accept("other".into())).is_err());
    apply(&mut s, Action::Accept("answer_record".into())).unwrap();
    let ready_fact = apply(&mut s, ready()).unwrap();
    assert_eq!(ready_fact.deliveries.len(), 2);
    assert_eq!(ready_fact.deliveries[1].membership_epoch, Some(1));
    assert!(apply(&mut s, ready()).is_err());
    assert_eq!(s.sip.releases().count(), 1);
}

#[test]
fn long_call_causal_page_keeps_the_first_hundred_in_issue_order() {
    let events = (0..256).map(|n| format!("sip_{n}")).collect::<Vec<_>>();
    let (first, omitted) = causal_page(&events);
    assert_eq!(first, &events[..100]);
    assert_eq!(omitted, 156);
    assert_eq!(causal_page(&events[..99]).1, 0);
}

#[test]
fn private_completion_requires_the_exact_live_child_and_its_original_endpoint() {
    let mut state = submitted();
    let child = Arc::make_mut(state.sip.children.get_mut("record").unwrap());
    let start = Arc::make_mut(&mut child.start);
    start.public = None;
    start.source.parent = InitialTelephoneParent::Consultation {
        record_id: "record".into(),
        connection_id: child.name.clone(),
    };
    child.accepted = true;
    child.answered = Some(2);
    child.connected = Some(
        json!({"private_audio":true, "private_consultation_record_id":"record",
        "connection_id":child.name, "runtime_connection_id":"core", "call_id":"call",
        "stream_revision":2})
        .to_string(),
    );
    child.ready = Some(3);
    child.state = OperationState::Completed;
    let runtime = child.runtime.clone();
    let candidate = links::Candidate {
        connection: child.name.clone(),
        tenant: None,
        credential: start.credential.clone(),
        primary: "primary".into(),
        endpoint: start.source.endpoint_id.clone(),
        revision: start.source.endpoint_revision,
        device: start.source.device_id.clone(),
        participant: start.source.target.participant_id.clone(),
        epoch: start.source.target.membership_epoch,
        audience: "[]".into(),
        offer: None,
        sip_policy: Some("{}".into()),
    };
    let pair = json!({"private":[{"connection_id": "primary"}, {
        "source_kind":"private-initial-sip", "consultation_record_id":"record",
        "record_id":start.record, "connection_id": candidate.connection,
        "runtime_connection_id":"core", "sip_call_id":"call", "generation":1,
        "endpoint_id":"ep", "endpoint_revision":1, "endpoint_credential_id":"phone_key",
        "participant_id":"phone", "membership_epoch":1
    }]});
    let check = |state: &State, pair: &Value| {
        state
            .sip
            .require_private_ready("record", &runtime, &candidate, &pair.to_string())
    };
    check(&state, &pair).unwrap();
    for field in [
        "source_kind",
        "consultation_record_id",
        "record_id",
        "connection_id",
        "runtime_connection_id",
        "sip_call_id",
        "generation",
        "endpoint_id",
        "endpoint_revision",
        "endpoint_credential_id",
        "participant_id",
        "membership_epoch",
    ] {
        let mut other = pair.clone();
        other["private"][1][field] = Value::Null;
        assert!(check(&state, &other).is_err(), "unbound {field}");
    }
    Arc::make_mut(state.sip.children.get_mut("record").unwrap()).retired = Some(4);
    assert!(check(&state, &pair).is_err());
}

#[test]
fn mounted_unknown_call_fences_only_its_session_until_confirmed_end_without_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    let mut c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    let mut state = submitted_on(store.runtime_epoch());
    apply(&mut state, Action::Fence).unwrap();
    *index.0.write().unwrap() = state;
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    assert!(session_unknown(&c, "session").unwrap());
    assert!(!session_unknown(&c, "another").unwrap());
    let close = |call| {
        Action::Retire(
            json!({"kind":"owned-runtime-absent", "generation":1,
        "runtime_connection_id":"core", "call_id":call})
            .to_string(),
        )
    };
    assert!(apply(&mut index.0.write().unwrap(), close("other")).is_err());
    assert!(session_unknown(&c, "session").unwrap());
    apply(&mut index.0.write().unwrap(), close("call")).unwrap();
    assert!(!session_unknown(&c, "session").unwrap());
    c.trace(None);
    assert_eq!(
        SQL.get(),
        0,
        "mounted Session reconciliation checked SQLite"
    );
}

#[test]
fn mounted_sip_return_requires_the_exact_child_and_confirmed_end_without_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    let mut c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    let runtime = store.runtime_epoch();
    let mut state = submitted_on(runtime);
    let child = Arc::make_mut(state.sip.children.get_mut("record").unwrap());
    let start = Arc::make_mut(&mut child.start);
    let parent = start.public.take().unwrap().origin;
    start.record = "private_child".into();
    start.source.parent = InitialTelephoneParent::Consultation {
        record_id: parent.id.clone(),
        connection_id: child.name.clone(),
    };
    let source = &start.source;
    state.links.publish_candidate_for_test(
        parent,
        runtime.into(),
        links::Candidate {
            connection: child.name.clone(),
            tenant: Some(child.tenant.clone()),
            credential: start.credential.clone(),
            primary: "primary".into(),
            endpoint: source.endpoint_id.clone(),
            revision: source.endpoint_revision,
            device: source.device_id.clone(),
            participant: source.target.participant_id.clone(),
            epoch: source.target.membership_epoch,
            audience: "[]".into(),
            offer: None,
            sip_policy: Some("{}".into()),
        },
    );
    child.answer = Some(
        json!({"kind":"answered", "runtime_connection_id":"core",
        "call_id":"call","codec":"g.711-mu"})
        .to_string(),
    );
    child.codec = Some("g.711-mu".into());
    child.answered = Some(2);
    child.accepted = true;
    child.connected = Some(
        json!({"private_audio":true, "private_consultation_record_id":"record",
        "connection_id":"connection", "runtime_connection_id":"core", "call_id":"call",
        "stream_revision":2, "generation":1, "participant_id":"phone", "membership_epoch":1,
        "endpoint_id":"ep", "device_id":"device"})
        .to_string(),
    );
    child.ready = Some(3);
    child.state = OperationState::Completed;
    state.sip.records.remove("record");
    state
        .sip
        .records
        .insert("private_child".into(), "record".into());
    *index.0.write().unwrap() = state;
    let port = json!({
        "source_kind":"private-initial-sip", "consultation_record_id":"record",
        "record_id":"private_child", "connection_id":"connection", "generation":1,
        "runtime_connection_id":"core", "sip_call_id":"call", "participant_id":"phone",
        "membership_epoch":1,"identity_id":"identity_phone","endpoint_id":"ep",
        "endpoint_revision":1,"device_id":"device","route_credential_id":"route_key",
        "endpoint_credential_id":"phone_key","route_owner_id":"gateway","physical_expires_at":40
    });
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    let check = |slot: &Value| captured(&c, slot, Some(runtime), Some("session")).unwrap();
    let saved = private_original(&c, "record", "connection", runtime)
        .unwrap()
        .unwrap();
    assert_eq!(saved.record, "private_child");
    assert!(private_original(&c, "record", "other", runtime).is_err());
    assert!(private_original(&c, "record", "connection", "earlier").is_err());
    for (record, name, exact) in [
        ("private_child", "connection", true),
        ("unknown", "connection", false),
        ("private_child", "sibling", false),
    ] {
        assert_eq!(
            super::submitted(&c, record, name, runtime, "core", "call").unwrap(),
            Some(exact),
        );
    }
    assert_eq!(check(&port), Some(Captured::Live { revision: 2 }));
    assert!(Store::recorded_sip_live(&c, &port, runtime).unwrap());
    assert!(!Store::recorded_sip_departure(&c, &port, runtime).unwrap());
    assert_eq!(
        captured(&c, &port, Some("prior"), Some("session")).unwrap(),
        Some(Captured::Mismatch)
    );
    assert_eq!(
        captured(&c, &port, Some(runtime), Some("other")).unwrap(),
        Some(Captured::Mismatch)
    );
    for key in [
        "source_kind",
        "consultation_record_id",
        "record_id",
        "connection_id",
        "runtime_connection_id",
        "sip_call_id",
        "generation",
        "endpoint_id",
        "device_id",
        "identity_id",
        "endpoint_credential_id",
        "route_credential_id",
        "route_owner_id",
        "participant_id",
        "membership_epoch",
        "endpoint_revision",
    ] {
        let mut forged = port.clone();
        forged[key] = json!("sibling");
        assert_eq!(check(&forged), Some(Captured::Mismatch), "{key}");
    }
    let retire = |call: Option<&str>| {
        let mut state = index.0.write().unwrap();
        let child = Arc::make_mut(state.sip.children.get_mut("record").unwrap());
        child.retired = Some(4);
        child.closure = call.map(|id| {
            json!({"kind":"owned-runtime-absent","generation":1,
            "runtime_connection_id":"core", "call_id":id})
            .to_string()
        });
    };
    for wrong in [None, Some("other")] {
        retire(wrong);
        assert!(!Store::recorded_sip_live(&c, &port, runtime).unwrap());
        assert!(!Store::recorded_sip_departure(&c, &port, runtime).unwrap());
    }
    retire(Some("call"));
    assert_eq!(check(&port), Some(Captured::Retired));
    assert!(Store::initial_sip_snapshot_kind_matches(&c, &port).unwrap());
    assert!(Store::recorded_sip_departure(&c, &port, runtime).unwrap());
    assert!(!Store::recorded_sip_live(&c, &port, runtime).unwrap());
    c.trace(None);
    assert_eq!(SQL.get(), 0, "mounted SIP Return evidence touched SQLite");
}

#[test]
fn mounted_return_roster_rejects_an_omitted_live_phone_without_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let mut c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    let runtime = store.runtime_epoch();
    let mut state = submitted_on(runtime);
    let answer = json!({"kind":"answered", "runtime_connection_id":"core", "call_id":"call", "codec":"g.711-mu"});
    apply(
        &mut state,
        Action::Observe {
            codec: "g.711-mu".into(),
            observation: answer.to_string(),
            topology: Some(2),
        },
    )
    .unwrap();
    apply(&mut state, Action::Accept("answer_record".into())).unwrap();
    apply(
        &mut state,
        Action::Ready(
            json!({
                "connection_id":"connection", "membership_epoch":1, "participant_id":"phone",
                "device_id":"device", "endpoint_id":"ep", "generation":1,
                "stream_revision":1, "codec":"g.711-mu"
            })
            .to_string(),
        ),
    )
    .unwrap();
    index.0.write().unwrap().sip = state.sip;

    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    let native_only = |sid| {
        store.sip_audience_facts_with_closure(
            &c,
            "room",
            sid,
            &[],
            ["primary".into(), "held".into()],
            Some("partner"),
            false,
        )
    };
    native_only("pure-native").unwrap();
    assert_eq!(
        native_only("session").unwrap_err().code,
        "authority-unavailable"
    );
    let roster = installed_roster(&c, "room", "session", runtime)
        .unwrap()
        .unwrap();
    assert_eq!(roster, std::collections::BTreeSet::from(["core".into()]));
    assert!(installed_roster(&c, "room", "session", "previous-boot")
        .unwrap()
        .unwrap()
        .is_empty());
    let mut state = index.0.write().unwrap();
    Arc::make_mut(state.sip.children.get_mut("record").unwrap()).retired = Some(20);
    drop(state);
    native_only("session").unwrap();
    c.trace(None);
    assert_eq!(SQL.get(), 0, "mounted SIP roster consulted SQLite");
}
