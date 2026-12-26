//! Persist an accepted command through the concrete binding, restart the
//! owner, and address the old operation through both public dispatchers.
//! The synthetic outcome tests replay and grants, not Core publication.
use crate::{
    session_runtime::operation_wire_fixture::signed,
    session_runtime::{
        durable_binding::DurableBinding,
        durable_keys::provision,
        durable_open::TestStore,
        durable_sink::{
            Accept, AcceptRecord, DurableSink, ExternalAttempt, Finish, JournalNote, OperationKey,
        },
        replace_submit::digest,
    },
    Service, StoreCredentialBinding, StoreValidator,
};
use connect_protocol::{
    conversations::CloseOptions,
    session_control::{Action, Request},
    Operation, Outcome,
};
use connect_store::Scope;
use rvoip_auth_core::BearerValidator;
use rvoip_uctp::v2::Envelope;
use serde_json::{json, Value};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_dispatchers_replay_after_reopening_the_journal_with_no_live_source() {
    wire_replay(false, Probe::Replace).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_from_a_different_topology_refuses_startup() {
    wire_replay(false, Probe::CrossedRevision).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_replacement_is_gone_for_authorized_http_and_signed_replay_after_restart() {
    wire_replay(true, Probe::Replace).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_replacement_status_requires_current_authority_on_both_transports() {
    wire_replay(true, Probe::Status).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_replacement_cannot_start_a_new_cancellation_on_either_transport() {
    wire_replay(true, Probe::Cancel).await;
}

enum Probe {
    Replace,
    CrossedRevision,
    Status,
    Cancel,
}

async fn restart(world: TestStore, service: Arc<Service>) -> (TestStore, Arc<Service>) {
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    let world = world.reopen();
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    (world, service)
}

async fn wire_replay(expire: bool, probe: Probe) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let world = TestStore::create(&path);
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    if matches!(probe, Probe::Cancel) {
        scope.operations.push("operation.cancel".into());
    }
    let later = chrono::Utc::now().timestamp() + 600;
    let key = world.store.issue(&world.owner, scope, later).unwrap();
    let mut authority = world.replacement_authority("old-connection");
    authority.candidate_connection_id = None;
    let guest = world
        .store
        .issue(&authority.retained_identity, Scope::operator(), later)
        .unwrap();
    let session = Request {
        operation_id: "invite".into(),
        conversation_id: world.conversation.clone(),
        session_id: "move-session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![authority.retained_identity.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["opus"]}),
        },
    };
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    service
        .runtime_session_command(world.key.clone(), session.clone(), None, None, || true)
        .await
        .unwrap();
    let (_, joined) = service
        .runtime_session_command(
            guest.id,
            Request {
                operation_id: "join".into(),
                expected_revision: Some(0),
                action: Action::Accept {
                    capabilities: json!({"audio":["opus"]}),
                },
                ..session.clone()
            },
            None,
            None,
            || true,
        )
        .await
        .unwrap();
    let base = joined.session.topology_revision;
    assert_eq!(base, 1);
    let expected = if matches!(probe, Probe::CrossedRevision) {
        base + 2
    } else {
        base
    };
    let request = json!({
        "v":2,"type":"connection.replace","id":"lost-reply","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":session.session_id,"connid":authority.source_connection_id,
        "operation_id":"replay","expected_revision":expected,
        "payload":{"retained_connid":authority.retained_connection_id,"endpoint_id":"old-endpoint"}
    });
    let command =
        crate::canonical_transitions::command(&Envelope::from_value(request.clone()).unwrap())
            .unwrap()
            .unwrap();
    let durable = service.canonical_runtime.get().unwrap().durable.clone();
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
        session: session.session_id,
        connection: command.connection_id,
        expected_revision: Some(expected),
        authority: Some(authority),
        terminal_reserve: 2,
        expires_at: None,
    };
    let sink = DurableBinding::new(
        durable.clone(),
        world.store.clone(),
        tokio::runtime::Handle::current(),
    );
    let operation = intent.key.clone();
    let id = tokio::task::spawn_blocking(move || {
        let Accept::New(accepted) = sink.accept(&intent).unwrap() else {
            panic!("new operation")
        };
        sink.confirm_native_setup_for_test(
            &tokio::runtime::Handle::current(),
            &accepted,
            "successor",
            &intent.digest,
        );
        sink.begin_external(
            &accepted,
            &ExternalAttempt {
                id: "replay:takeover:1".into(),
                provider: "device-takeover",
                idempotency_key: "replay:1".into(),
            },
        )
        .unwrap();
        // The restart reader validates the completed movement against the
        // original appearance and both legs before applying its topology.
        // In the crossed case the receipt is internally consistent, so the
        // failure must be the mismatch with the Session at this journal cut.
        let scope = intent.authority.as_ref().unwrap();
        let result = json!({
            "activation_state": "ready",
            "session_revision": expected + 1,
            "generation": 2,
            "connection_id": "successor",
            "participant_id": scope.actor_participant_id,
            "membership_epoch": scope.actor_epoch,
            "replaces": scope.source_connection_id,
            "admitted_connection_ids": ["successor"],
            "retired_connection_ids": [scope.source_connection_id],
            "retained_connection_ids": [scope.retained_connection_id]
        })
        .to_string();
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
        accepted.record_id
    })
    .await
    .unwrap();
    if matches!(probe, Probe::CrossedRevision) {
        assert!(matches!(
            crate::session_runtime::membership_journal::Catalog::load(&durable).await,
            Err(connect_durable::Error::Invalid(
                "crossed replacement topology"
            ))
        ));
        drop(durable);
        service.drain_canonical_runtime().await.unwrap();
        return;
    }
    // Direct sink completion bypasses live publication. Recover the committed
    // movement before a close can reserve the Session's next revision.
    drop(durable);
    let (world, service) = restart(world, service).await;
    let runtime = service.canonical_runtime.get().unwrap();
    assert_eq!(
        runtime
            .membership_writer()
            .unwrap()
            .views
            .session("move-session")
            .unwrap()
            .topology_revision,
        base + 1
    );
    let (world, service) = if expire {
        let durable = &runtime.durable;
        let owner = runtime.replacer.get().unwrap();
        let held = tokio::task::spawn_blocking({
            let owner = owner.clone();
            let operation = operation.clone();
            move || owner.observe_operation(&operation).unwrap().unwrap()
        })
        .await
        .unwrap();
        durable.close_period().await.unwrap();
        // A successful move can still own the connected leg. Even a cutoff
        // beyond its result cannot retire it before the verified room join.
        assert_eq!(
            durable
                .purge_operations(i64::MAX, 16)
                .await
                .unwrap()
                .removed,
            0
        );
        let Outcome::Conversation(closed) = service
            .execute(
                world.key.clone(),
                Operation::Close {
                    request_id: "release-move".into(),
                    conversation_id: world.conversation.clone(),
                    options: CloseOptions {
                        expected_revision: None,
                        reason_code: Some(200),
                        reason: Some("completed".into()),
                    },
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected the Conversation close receipt")
        };
        assert!(closed.closed && closed.receipt.is_some());
        assert_eq!(
            durable
                .purge_operations(i64::MAX, 16)
                .await
                .unwrap()
                .removed,
            1
        );
        assert_eq!(
            owner
                .observed_record(&held, &operation, &id, false)
                .unwrap_err()
                .code,
            "gone"
        );
        let gone = owner.observe_operation(&operation).unwrap().unwrap();
        assert_eq!(gone.scope.record, id);
        assert_eq!(
            owner
                .observed_record(&gone, &operation, "crossed", false)
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(durable.counters().live_operations, 0);
        restart(world, service).await
    } else {
        (world, service)
    };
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
    let payload = &reply.envelopes[0]["payload"];
    let mut checked = request.clone();
    if expire {
        assert_eq!(status, 410);
        assert_eq!(payload["reason"], "operation_gone");
        assert!(payload.get("result").is_none());
        let get = json!({
            "v":2, "type":"operation.get", "id":"expired-status", "ts":chrono::Utc::now(),
            "cid":world.conversation, "sid":"move-session", "connid":"old-connection",
            "payload":{"operation_id":"replay"}
        });
        if matches!(probe, Probe::Status | Probe::Cancel) {
            checked = get.clone();
            if matches!(probe, Probe::Cancel) {
                checked["type"] = json!("operation.cancel");
                checked["id"] = json!("expired-cancel");
                checked["operation_id"] = json!("new-decision");
                let (code, target) = call(checked.clone()).await.unwrap();
                assert_eq!(code, 410);
                assert_eq!(target.envelopes[0]["payload"], *payload);
            }
        }
        let (status, status_reply) = call(get).await.unwrap();
        assert_eq!(status, 410);
        assert_eq!(status_reply.envelopes[0]["payload"], *payload);
    } else {
        assert_eq!(status, 200);
        assert_eq!(payload["record_id"], id);
        assert_eq!(payload["state"], "completed");
        assert_eq!(payload["result"]["generation"], 2);
        assert_eq!(payload["result"]["session_revision"], base + 1);
        assert_eq!(payload["result"]["replaces"], "old-connection");
        assert_eq!(
            payload["result"]["retained_connection_ids"],
            json!(["conn-retained"])
        );
        assert_eq!(payload["result"]["activation_state"], "ready");
    }
    let via_peer = signed(&service, &world, credential, &checked).await;
    assert_eq!(&via_peer["payload"], payload);
    let mut changed = request.clone();
    changed["payload"]["endpoint_id"] = json!("other-endpoint");
    let (status, conflict) = call(changed).await.unwrap();
    assert_eq!(status, 409);
    assert_eq!(conflict.envelopes[0]["type"], "error");
    assert_eq!(runtime.durable.counters().live_operations, writes);
    if matches!(probe, Probe::Cancel) {
        let keys = operation.keys;
        assert!(runtime
            .durable
            .read(move |r| r.session_original(keys.tenant, keys.principal, "new-decision"))
            .await
            .unwrap()
            .value
            .is_none());
    }
    let admin = world.store.revalidate(&world.key).unwrap();
    world.store.revoke(&admin, &key.id).unwrap();
    assert!(call(checked).await.is_err());
}
