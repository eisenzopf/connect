//! Persist an accepted command through the concrete binding, restart the
//! owner, and address the old operation through both public dispatchers.
//! The synthetic outcome tests replay and grants, not Core publication.
use crate::{
    session_runtime::operation_wire_fixture::signed,
    session_runtime::{
        durable_binding::DurableBinding,
        durable_keys::provision,
        durable_open::{open_for_store, TestStore},
        durable_sink::{Accept, AcceptRecord, DurableSink, Finish, JournalNote, OperationKey},
        replace_submit::digest,
    },
    Service, StoreCredentialBinding, StoreValidator,
};
use connect_protocol::{Operation, Outcome};
use connect_store::Scope;
use rvoip_auth_core::BearerValidator;
use rvoip_uctp::v2::Envelope;
use serde_json::{json, Value};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_dispatchers_replay_after_reopening_the_journal_with_no_live_source() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let world = TestStore::create(&path);
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let later = chrono::Utc::now().timestamp() + 600;
    let key = world.store.issue(&world.owner, scope, later).unwrap();
    let mut authority = world.replacement_authority("old-connection");
    authority.candidate_connection_id = None;
    let Outcome::Session(session) = world
        .store
        .execute(
            &world.key,
            &Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: world.conversation.clone(),
                participant_id: authority.retained_identity.clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("Session invitation")
    };
    let request = json!({
        "v":2,"type":"connection.replace","id":"lost-reply","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":session.id,"connid":authority.source_connection_id,
        "operation_id":"replay","expected_revision":3,
        "payload":{"retained_connid":authority.retained_connection_id,"endpoint_id":"old-endpoint"}
    });
    let command =
        crate::canonical_transitions::command(&Envelope::from_value(request.clone()).unwrap())
            .unwrap()
            .unwrap();
    let durable = Arc::new(open_for_store(&world.store, true).unwrap());
    let keys = provision(&world.store, &durable, &world.owner)
        .await
        .unwrap();
    let intent = AcceptRecord {
        key: OperationKey {
            tenant: world
                .store
                .identity_durable_keys(&world.owner)
                .unwrap()
                .tenant_id,
            owner: world.owner.clone(),
            operation: command.operation_id.clone(),
            keys,
        },
        command_type: "connection.replace",
        digest: digest(&command).unwrap(),
        conversation: world.conversation.clone(),
        conversation_k: world.conversation_k,
        session: session.id,
        connection: command.connection_id,
        expected_revision: Some(3),
        authority: Some(authority),
        terminal_reserve: 2,
        expires_at: None,
    };
    let sink = DurableBinding::new(
        durable.clone(),
        world.store.clone(),
        tokio::runtime::Handle::current(),
    );
    let id = tokio::task::spawn_blocking(move || {
        let Accept::New(accepted) = sink.accept(&intent).unwrap() else {
            panic!("new operation")
        };
        let result = json!({"generation":2,"connection_id":"successor"}).to_string();
        let note = JournalNote {
            recipient: intent.key.owner.clone(),
            kind: "operation_updated",
            body_json: result.clone().into(),
            membership: None,
        };
        sink.finish(
            &accepted,
            &Finish::Completed {
                result_json: result,
            },
            &[note],
        )
        .unwrap();
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
        accepted.record_id
    })
    .await
    .unwrap();
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    assert!(runtime
        .session_owner
        .get()
        .unwrap()
        .attached("old-connection")
        .is_none());
    let credential = StoreValidator::canonical(world.store.clone())
        .validate_credential(&key.token)
        .await
        .unwrap();
    let binding = StoreCredentialBinding::from_validated(&world.store, &credential).unwrap();
    let call = |request: Value| {
        service.execute_canonical_http(binding.clone(), Envelope::from_value(request).unwrap())
    };
    let writes = runtime.durable.counters().live_operations;
    let (status, reply) = call(request.clone()).await.unwrap();
    assert_eq!(status, 200);
    let payload = &reply.envelopes[0]["payload"];
    assert_eq!(payload["record_id"], id);
    assert_eq!(payload["state"], "completed");
    assert_eq!(payload["result"]["generation"], 2);
    let via_peer = signed(&service, &world, credential, &request).await;
    assert_eq!(&via_peer["payload"], payload);
    let mut changed = request.clone();
    changed["payload"]["endpoint_id"] = json!("other-endpoint");
    let (status, conflict) = call(changed).await.unwrap();
    assert_ne!(status, 200);
    assert_eq!(conflict.envelopes[0]["type"], "error");
    assert_eq!(runtime.durable.counters().live_operations, writes);
    let admin = world.store.revalidate(&world.key).unwrap();
    world.store.revoke(&admin, &key.id).unwrap();
    assert!(call(request).await.is_err());
}
