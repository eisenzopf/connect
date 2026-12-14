//! Persist an accepted command through the concrete binding, restart the
//! owner, and address the old operation through both public dispatchers.
//! The synthetic outcome tests replay and grants, not Core publication.
use crate::{
    session_runtime::{
        durable_binding::DurableBinding,
        durable_keys::provision,
        durable_open::{open_for_store, TestStore},
        durable_sink::{Accept, AcceptRecord, DurableSink, Finish, JournalNote, OperationKey},
        replace_submit::digest,
    },
    CanonicalHandler, Service, StoreCredentialBinding, StoreKeyResolver, StoreValidator,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::{provisioning::*, Operation, Outcome};
use connect_store::Scope;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rvoip_auth_core::{sig9421::*, BearerValidator};
use rvoip_uctp::v2::{auth_dispatch::*, Envelope};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

async fn signed(
    service: &Arc<Service>,
    world: &TestStore,
    credential: rvoip_auth_core::bearer::ValidatedBearer,
    request: &Value,
) -> Value {
    let now = chrono::Utc::now().timestamp();
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    for command in [
        ProvisioningCommand::Endpoint {
            operation_id: "controller-device".into(),
            identity_id: world.owner.clone(),
            device: DeviceSpec {
                id: "desktop".into(),
                kind: "desktop".into(),
                platform: "fixture".into(),
            },
            transport: EndpointTransport::Quic,
            address: "quic://localhost:4444/controller".into(),
            capabilities: vec!["data".into()],
            secret_ref: None,
        },
        ProvisioningCommand::SigningKey {
            operation_id: "controller-key".into(),
            identity_id: world.owner.clone(),
            credential_id: credential.token_id.clone().unwrap(),
            device_id: "desktop".into(),
            key_id: "key".into(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: URL_SAFE_NO_PAD.encode(public.public_key().as_ref()),
            not_before: now - 1,
            expires_at: now + 300,
            expected_revision: None,
        },
    ] {
        world
            .store
            .execute_provisioning(&world.key, command)
            .unwrap();
    }
    let signer = Sig9421Signer::ed25519("key", key.as_ref()).unwrap();
    let device = serde_json::from_value(
        json!({"id":"desktop","kind":"desktop","platform":"fixture","sdk_version":"fixture"}),
    )
    .unwrap();
    let policy = service.canonical_peer_authority(8, None).await.unwrap();
    let held = policy
        .invocation_authority(credential.clone(), device)
        .unwrap();
    let verifier = Arc::new(Sig9421Verifier::new(StoreKeyResolver::new(
        world.store.clone(),
    )));
    let dispatch = AuthenticatedDispatch::new(
        credential.principal,
        verifier,
        held,
        CancellationToken::new(),
        8,
    )
    .unwrap();
    let bytes = serde_json::to_vec(&signer.sign(request).unwrap()).unwrap();
    let handler = CanonicalHandler::new(service.clone());
    let response = dispatch
        .dispatch(
            &bytes,
            handler.as_ref(),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    match response {
        DispatchOutcome::Handled(reply) => reply.original().clone(),
        DispatchOutcome::HandledBatch(batch) => batch.into_envelopes()[0].original().clone(),
        DispatchOutcome::ReplyDelivered => panic!("expected an operation reply"),
    }
}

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
