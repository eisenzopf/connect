//! The in-process API must not write a terminal Session by another path.
use super::*;
use crate::{Service, StoreValidator};
use connect_protocol::transitions::OperationState;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_and_authenticated_session_end_share_one_runtime_record_without_a_store_bypass() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("local.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    let keys = provision(&world.store, &runtime.durable, &world.owner)
        .await
        .unwrap();
    let invite = invitation(&world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, &invite.session_id)
            .unwrap()
    };
    let before = view();
    let end = Request {
        operation_id: "same-end".into(),
        expected_revision: Some(before.topology_revision),
        action: Action::End {
            reason_code: 200,
            reason: "done".into(),
        },
        ..invite.clone()
    };
    let operation = Operation::SessionControl {
        request: end.clone(),
    };
    let cursor = world.cursor();
    let refused = world.store.execute(&world.key, &operation);
    assert!(matches!(refused, Err(e) if e.code == "unsupported-command"));
    assert_eq!(view(), before);
    assert!(world.operation_events(&cursor).is_empty());

    let token = world
        .store
        .issue(
            &world.owner,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let principal = StoreValidator::new(world.store.clone())
        .principal(world.store.revalidate(&token.id).unwrap())
        .unwrap();
    let result = service
        .execute_authenticated(principal, operation.clone())
        .await
        .unwrap();
    let Outcome::SessionControl(ref completed) = result else {
        panic!("expected a completed local end");
    };
    assert_eq!(completed.session.state, "ended");
    assert_eq!(
        completed.session.topology_revision,
        before.topology_revision + 1
    );
    assert_eq!(completed.session.ended_reason.as_deref(), Some("done"));
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(keys.tenant), keys.principal);
    let row = runtime
        .durable
        .read(move |r| r.operation(owner, b"same-end"))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(row.command, durable::Command::SessionEnd);
    assert_eq!(row.status().unwrap(), durable::Status::Succeeded);
    let record = runtime.durable.ids().encode(row.op);
    let retry = service
        .execute(world.key.clone(), operation.clone())
        .await
        .unwrap();
    assert_eq!(retry, result);
    let mut changed = end;
    changed.action = Action::End {
        reason_code: 500,
        reason: "changed".into(),
    };
    let conflict = service
        .execute(
            world.key.clone(),
            Operation::SessionControl { request: changed },
        )
        .await;
    assert!(matches!(conflict, Err(error) if error.code == "conflict"));
    let admin = world.store.revalidate(&world.key).unwrap();
    world.store.revoke(&admin, &token.id).unwrap();
    assert!(service.execute(token.id, operation).await.is_err());
    let events = world.operation_events(&cursor);
    assert_eq!(events.len(), 2);
    assert!(events
        .iter()
        .all(|e| e["data"]["data"]["record_id"] == record));
    assert_eq!(
        events[1]["data"]["data"]["state"],
        json!(OperationState::Completed)
    );
    service.drain_canonical_runtime().await.unwrap();
}
