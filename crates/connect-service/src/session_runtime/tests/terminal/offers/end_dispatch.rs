//! Exercise the ordinary HTTP dispatcher. A controlled model attachment
//! supplies a deterministic pause between fencing and receipt publication.
use super::*;
use crate::session_runtime::{
    durable_keys::provision, durable_open::TestStore, operation_wire_fixture::signed,
};
use crate::{Service, StoreCredentialBinding, StoreValidator};
use connect_protocol::{
    membership::{MemberView, MembershipAction, MembershipRequest},
    provisioning::IdentityKind,
    session_control::{Action, Request},
};
use connect_store::Scope;
use rvoip_auth_core::{bearer::ValidatedBearer, BearerValidator};
use rvoip_uctp::v2::Envelope;
use serde_json::{json, Value};

async fn issue(
    world: &TestStore,
    id: &str,
    scope: Scope,
) -> (ValidatedBearer, StoreCredentialBinding) {
    let token = world
        .store
        .issue(id, scope, chrono::Utc::now().timestamp() + 600)
        .unwrap();
    let credential = StoreValidator::canonical(world.store.clone())
        .validate_credential(&token.token)
        .await
        .unwrap();
    let binding = StoreCredentialBinding::from_validated(&world.store, &credential).unwrap();
    (credential, binding)
}

async fn setup(world: &TestStore) -> (Arc<Service>, MemberView, Value) {
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    runtime.ensure_session_owner();
    let peer = world
        .store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id != world.owner)
        .unwrap();
    for id in [&world.owner, &peer.identity_id] {
        provision(&world.store, &runtime.durable, id).await.unwrap();
    }
    let invite = Request {
        operation_id: "open".into(),
        conversation_id: world.conversation.clone(),
        session_id: "session".into(),
        expected_revision: None,
        by_participant: None,
        action: Action::Invite {
            participants: vec![peer.participant_id.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    service
        .canonical_session_held(world.key.clone(), invite, None, None, None)
        .await
        .unwrap();
    let view = world
        .store
        .session_view(&world.key, &world.conversation, "session")
        .unwrap();
    let request = json!({"v":2,"type":"session.end","id":"close","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"session","operation_id":"end",
        "expected_revision":view.topology_revision,"payload":{"reason_code":200,"reason":"cleared"}});
    (service, peer, request)
}

async fn http(
    service: &Arc<Service>,
    binding: &StoreCredentialBinding,
    request: &Value,
    expected: u16,
) -> Value {
    let envelope = Envelope::from_value(request.clone()).unwrap();
    let (status, response) = service
        .execute_canonical_http(binding.clone(), envelope)
        .await
        .unwrap();
    let first = &response.envelopes[0];
    assert_eq!(status, expected, "{first}");
    assert_eq!(
        first["type"],
        if expected == 200 {
            "operation.updated"
        } else {
            "error"
        }
    );
    first["payload"].clone()
}

fn status(world: &TestStore) -> Value {
    json!({"v":2,"type":"operation.get","id":"query","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"session","payload":{"operation_id":"end"}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_replay_checks_the_current_command_and_frozen_audience() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("replay.sqlite"));
    let (service, _, request) = setup(&world).await;
    let cursor = world.cursor();
    let (signed_reader, operator) = issue(&world, &world.owner, Scope::operator()).await;
    let answer = http(&service, &operator, &request, 200).await;
    assert_eq!(answer["state"], "completed");
    assert_eq!(answer["command_type"], "session.end");
    let query = status(&world);
    let observed = http(&service, &operator, &query, 200).await;
    assert_eq!(observed["record_id"], answer["record_id"]);
    assert_eq!(observed["result"], answer["result"]);
    assert_eq!(
        signed(&service, &world, signed_reader, &request).await["payload"],
        answer
    );
    let (_, end_only) = issue(
        &world,
        &world.owner,
        Scope {
            operations: vec!["session.end".into()],
            recipients: vec!["*".into()],
        },
    )
    .await;
    assert_eq!(http(&service, &end_only, &request, 200).await, answer);
    http(&service, &end_only, &query, 403).await;
    let mut altered = request.clone();
    altered["payload"]["reason"] = json!("different");
    http(&service, &operator, &altered, 409).await;
    let (_, narrow) = issue(
        &world,
        &world.owner,
        Scope::collaboration(vec![world.owner.clone()]),
    )
    .await;
    for message in [&request, &altered, &query] {
        http(&service, &narrow, message, 403).await;
    }
    assert_eq!(http(&service, &operator, &request, 200).await, answer);
    let events = world.operation_events(&cursor);
    let original: Vec<_> = events
        .iter()
        .filter(|e| e["operation_id"] == "end")
        .collect();
    assert_eq!(original.len(), 2);
    assert!(original
        .iter()
        .all(|e| e["data"]["data"]["record_id"] == answer["record_id"]));
    service.canonical_runtime.get().unwrap().stop.cancel();
}

mod core_busy;
mod queued;
mod same_id;
