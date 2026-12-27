#![allow(clippy::unwrap_used)]
use super::*;
use crate::session_runtime::{
    durable_binding::DurableBinding,
    durable_open::{test_session_host, test_stored, TestStore, TEST_KEYS},
    durable_sink::{
        Accept, AcceptRecord, DurableSink, ExternalAttempt, Finish, JournalNote, OperationKey,
    },
};
use connect_protocol::{
    events::{SnapshotItem, SnapshotQuery},
    Operation, Outcome,
};
use serde_json::json;
#[path = "history/adapter_tests.rs"]
mod adapters;

fn session(world: &TestStore, peer: &str) -> String {
    let Outcome::Session(s) = world
        .store
        .execute(
            &world.key,
            &Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: world.conversation.clone(),
                participant_id: peer.into(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("invite")
    };
    let peer_key = world
        .store
        .issue(
            peer,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    world
        .store
        .execute(
            &peer_key.id,
            &Operation::SessionAccept {
                request_id: "accept".into(),
                conversation_id: world.conversation.clone(),
                session_id: s.id.clone(),
            },
        )
        .unwrap();
    s.id
}

fn revision(world: &TestStore) -> u64 {
    world
        .store
        .conversation_snapshot(&world.key, &world.conversation, SnapshotQuery::default())
        .unwrap()
        .items
        .into_iter()
        .find_map(|item| match item {
            SnapshotItem::Session(s) => Some(s.topology_revision),
            _ => None,
        })
        .unwrap()
}

fn outcome(
    scope: &durable::ReplacementAuthority,
    revision: u64,
    record: &str,
) -> serde_json::Value {
    json!({
        "activation_state":"ready","session_revision":revision+1,
        "connection_id":"conn-target","replaces":"old","generation":2,
        "admitted_connection_ids":["conn-target"],"retired_connection_ids":["old"],
        "retained_connection_ids":["conn-retained"],"participant_id":scope.actor_participant_id,
        "membership_epoch":scope.actor_epoch,"endpoint_id":"old-endpoint","device_id":"new-device",
        "native_activation":{
            "profile":connect_protocol::replacement_activation::PROFILE,
            "operation_record_id":record,"operation_id":"move","source_connection_id":"old",
            "target_connection_id":"conn-target","target_generation":2,"stream_revision":4,
            "audience":{"scope":"public","streams":[{
                "stream_id":"voice","stream_local_id":1,"stream_generation":1,
                "physical_incarnation":"11111111111111111111111111111111","sequence_space":"native-outer-u32",
                "public_sequence_floor":2,"cursor_ordinal":2,"submission_observed":false,
            }]}
        }
    })
}

#[test]
fn only_a_committed_scoped_outcome_restores_the_revision_and_never_a_live_endpoint() {
    committed_outcome(false, false);
}

#[test]
fn stopped_public_cut_restores_the_admitted_candidate_and_retirement_without_authority() {
    committed_outcome(true, false);
}

fn stopped(body: &serde_json::Value) -> serde_json::Value {
    let mut stopped = body.clone();
    stopped["activation_state"] = json!("stopped");
    stopped["retired_connection_ids"] = json!([body["replaces"], body["connection_id"]]);
    stopped["readiness"] = serde_json::Value::Null;
    if body.get("physical_readiness").is_none() {
        stopped["physical_readiness"] =
            json!({"streams":["voice"], "stream_revision":4, "participant_revision":2});
    }
    stopped
}

#[test]
fn evicted_current_boot_replacement_replays_before_role_on_same_writer() {
    committed_outcome(false, true);
}

fn committed_outcome(retired: bool, reactivate: bool) {
    use connect_session_runtime::{ResolveFault, RuntimeError, SessionId, SessionKey};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let world = TestStore::create(&path);
    let service = runtime.block_on(test_session_host(world.store.clone()));
    let d = service.canonical_runtime.get().unwrap().durable.clone();
    let scope = world.replacement_authority("old");
    let sid = session(&world, &scope.retained_identity);
    let before = revision(&world);
    let sink = DurableBinding::new(d.clone(), world.store.clone(), runtime.handle().clone());
    let record = AcceptRecord {
        key: OperationKey {
            tenant: "tnt_default".into(),
            owner: world.owner.clone(),
            operation: "move".into(),
            keys: TEST_KEYS,
        },
        command_type: "connection.replace",
        digest: "07".repeat(32),
        conversation: world.conversation.clone(),
        conversation_k: world.conversation_k,
        session: sid.clone(),
        connection: Some("old".into()),
        expected_revision: Some(before),
        authority: Some(scope.clone()),
        terminal_reserve: 1,
        expires_at: None,
    };
    let Accept::New(a) = sink.accept(&record).unwrap() else {
        panic!("accept")
    };
    sink.confirm_native_setup_for_test(runtime.handle(), &a, "conn-target", &record.digest);
    sink.begin_external(
        &a,
        &ExternalAttempt {
            id: "attempt".into(),
            provider: "device-takeover",
            idempotency_key: "key".into(),
        },
    )
    .unwrap();
    assert_eq!(revision(&world), before);
    let mut body = outcome(&scope, before, &a.record_id);
    if retired {
        body = stopped(&body);
    }
    let finish = Finish::Completed {
        result_json: body.to_string(),
    };
    let mut note = JournalNote {
        recipient: world.owner.clone(),
        kind: "operation_updated",
        body_json: "broken".into(),
        membership: None,
    };
    assert!(sink.finish(&a, &finish, &[note.clone()]).is_err());
    assert_eq!(
        revision(&world),
        before,
        "failed journal rolled back the finish"
    );
    note.body_json = "{}".into();
    let start = sink.spent();
    let committed = sink.finish(&a, &finish, &[note]).unwrap();
    let end = sink.spent();
    println!("signed replacement finish with one compact journal delivery: statements={} control={} vm_steps={}",end.statements-start.statements,end.control_statements-start.control_statements,end.vm_steps-start.vm_steps);
    // This fixture commits directly through the sink. Evict the live
    // incarnation before asking for the historical projection, just as
    // when the physical owner is no longer present.
    let server = service.canonical_runtime.get().unwrap();
    let writer = server.membership_writer().unwrap();
    let directory = writer.delivery.directory(&sid).unwrap();
    let key = SessionKey {
        tenant: directory.tenant.clone(),
        session: SessionId::new(&sid).unwrap(),
    };
    let previous = writer.runtime.resolve(&key).unwrap();
    if reactivate {
        writer.publish_replacement(&committed).unwrap();
        assert_eq!(
            writer.views.session(&sid).unwrap().topology_revision,
            before + 1
        );
    }
    let selected = key.clone();
    let mut once = true;
    writer.runtime.on_resolve_for_test(move |key| {
        if key == &selected && std::mem::take(&mut once) {
            ResolveFault::Evict
        } else {
            ResolveFault::Keep
        }
    });
    assert_eq!(
        writer.runtime.resolve(&key),
        Err(RuntimeError::UnknownSession)
    );
    assert_eq!(revision(&world), before + 1);
    if reactivate {
        use connect_protocol::session_control::{Action, Request};
        let peer = world
            .store
            .membership_snapshot(&world.key, &world.conversation)
            .unwrap()
            .participants
            .into_iter()
            .find(|p| p.identity_id == scope.retained_identity)
            .unwrap();
        let request = Request {
            operation_id: "role-after-eviction".into(),
            conversation_id: world.conversation.clone(),
            session_id: sid.clone(),
            by_participant: None,
            expected_revision: Some(before + 1),
            action: Action::Role {
                participant_id: peer.participant_id,
                role: "observer".into(),
            },
        };
        let Outcome::SessionControl(changed) = runtime
            .block_on(service.execute(world.key.clone(), Operation::SessionControl { request }))
            .unwrap()
        else {
            panic!("missing role receipt")
        };
        assert_eq!(changed.session.topology_revision, before + 2);
        let current = writer.runtime.resolve(&key).unwrap();
        assert_ne!(current, previous);
        assert_eq!(
            writer.runtime.read(current, |s| (
                s.topology_revision(),
                s.public_participants()
            )),
            Ok((before + 2, 0))
        );
        assert_eq!(revision(&world), before + 2);
        return;
    }
    drop(directory);
    let row = test_stored(&d, &runtime, "move");
    let cid = world.conversation.clone();
    if retired {
        let history = decode(&row, &a.record_id, &cid, &sid).unwrap();
        assert!(history.current_identity.is_none());
        assert!(history.claimed_candidate);
        assert_eq!(history.target.state, "stopped");
        assert_eq!(history.target.connection_id, "conn-target");
        assert_eq!(history.target.replaces.as_deref(), Some("old"));
        for streams in [
            json!(["foreign"]),
            json!([null]),
            json!(["voice", null]),
            json!(["voice", "voice"]),
            json!(["voice", ""]),
        ] {
            let mut changed = body.clone();
            changed["physical_readiness"]["streams"] = streams;
            let mut corrupt = row.clone();
            corrupt.outcome = Some(serde_json::to_vec(&changed).unwrap());
            assert!(decode(&corrupt, &a.record_id, &cid, &sid).is_err());
        }
    } else {
        adapters::verify(&row, &a.record_id, &cid, &sid, &body);
    }
    assert!(decode(&row, "foreign", &cid, &sid).is_err());
    assert!(decode(&row, &a.record_id, &cid, "other").is_err());
    for (field, value) in [
        ("generation", json!(9)),
        ("participant_id", json!("other")),
        ("membership_epoch", json!(7)),
        ("connection_id", json!("other")),
        ("session_revision", json!(before)),
        ("retained_connection_ids", json!(["someone-else"])),
    ] {
        let mut changed = body.clone();
        changed[field] = value;
        let mut corrupt = row.clone();
        corrupt.outcome = Some(changed.to_string().into_bytes());
        assert!(
            decode(&corrupt, &a.record_id, &cid, &sid).is_err(),
            "{field}"
        );
    }
    let key = world.key.clone();
    drop((world, sink, service, d));
    let store =
        Arc::new(connect_store::Store::open(&path, connect_protocol::Limits::default()).unwrap());
    let _restarted = runtime.block_on(test_session_host(store.clone()));
    let items = store
        .conversation_snapshot(&key, &cid, SnapshotQuery::default())
        .unwrap()
        .items;
    assert!(items.iter().any(
        |item| matches!(item,SnapshotItem::Session(s) if s.id==sid && s.topology_revision==before+1)
    ));
    assert!(!items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Connection(_))));
}
