#![allow(clippy::unwrap_used)]
use super::*;
use crate::session_runtime::{
    durable_binding::DurableBinding,
    durable_open::{test_config, test_provision_as, test_stored, TestStore, TEST_KEYS},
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
        "membership_epoch":scope.actor_epoch,"endpoint_id":"endpoint","device_id":"device",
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
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let world = TestStore::create(&path);
    let scope = world.replacement_authority("old");
    let sid = session(&world, &scope.retained_identity);
    let before = revision(&world);
    let d = Arc::new(durable::Durable::open(&path, test_config(1)).unwrap());
    test_provision_as(&d, &runtime, &world.owner);
    bind(Weak::new(), d.ids().clone(), &world.store).unwrap();
    let sink = DurableBinding::new(d.clone(), world.store.clone(), runtime.handle().clone());
    let record = AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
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
    let body = outcome(&scope, before, &a.record_id);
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
    sink.finish(&a, &finish, &[note]).unwrap();
    let end = sink.spent();
    println!("signed replacement finish with one compact journal delivery: statements={} control={} vm_steps={}",end.statements-start.statements,end.control_statements-start.control_statements,end.vm_steps-start.vm_steps);
    assert_eq!(revision(&world), before + 1);
    let row = test_stored(&d, &runtime, "move");
    let cid = world.conversation.clone();
    adapters::verify(&row, &a.record_id, &cid, &sid, &body);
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
    drop((world, sink));
    Arc::try_unwrap(d).ok().unwrap().close();
    let store = connect_store::Store::open(&path, connect_protocol::Limits::default()).unwrap();
    let reopened = durable::Durable::open(&path, test_config(2)).unwrap();
    bind(Weak::new(), reopened.ids().clone(), &store).unwrap();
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
    reopened.close();
}
