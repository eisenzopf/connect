//! Lose the original after physical teardown but before terminal publication.
//! The first boot closes Committing as Unknown. The second must recover the
//! already Unknown original even though no new close-out is due.
use super::*;
use crate::{Service, StoreCredentialBinding, StoreValidator};
use connect_store::{Scope, Store};
use rvoip_auth_core::BearerValidator;
use rvoip_uctp::v2::Envelope;
use serde_json::Value;

struct Saved {
    owner: String,
    credential: String,
    peer: connect_protocol::membership::MemberView,
    request: Value,
    record: String,
    cursor: String,
}

async fn interrupt(world: &TestStore) -> (Saved, u64) {
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    let writer = &runtime.durable;
    let peer = world
        .store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id != world.owner)
        .unwrap();
    for id in [&world.owner, &peer.identity_id] {
        provision(&world.store, writer, id).await.unwrap();
    }
    let mut invite = invitation(world);
    let Action::Invite { participants, .. } = &mut invite.action else {
        unreachable!()
    };
    participants.push(peer.participant_id.clone());
    service
        .canonical_session_held(world.key.clone(), invite, None, None, None)
        .await
        .unwrap();
    let before = world
        .store
        .session_view(&world.key, &world.conversation, "solo")
        .unwrap();
    assert_eq!(before.state, "invited");
    let request = json!({"v":2,"type":"session.end","id":"close","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"solo","operation_id":"end",
        "expected_revision":before.topology_revision,"payload":{"reason_code":200,"reason":"cleared"}});
    let command =
        crate::canonical_sessions::command(&Envelope::from_value(request.clone()).unwrap())
            .unwrap()
            .unwrap();
    let cursor = world.cursor();
    let grant = world
        .store
        .session_end_projection(&world.key, command, None)
        .unwrap();
    let admitted = Admission::from_grant(&grant)
        .unwrap()
        .accept_with(writer, world.store.clone(), move |tx, handle| {
            grant.verify_original(&handle)?;
            let attempt = tx.begin_effect_kept(
                &handle,
                durable::EffectIntent {
                    provider: durable::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )?;
            Ok((attempt, grant))
        })
        .await
        .unwrap();
    let Reservation::New(((handle, effect), grant)) = admitted else {
        panic!("new end")
    };
    let record = writer.ids().encode(handle.op());
    let (handle, issued) = runtime.end_holds.prepare(&grant, handle).unwrap();
    let signal = writer.control_signal(&handle, effect).unwrap();
    let joined = runtime
        .join_session_end(grant, &handle, &signal, issued)
        .await
        .unwrap();
    assert!(runtime.session_fenced("solo").unwrap());
    drop(joined);
    assert_eq!(
        world
            .store
            .session_view(&world.key, &world.conversation, "solo")
            .unwrap(),
        before
    );
    assert_eq!(world.operation_events(&cursor).len(), 1);
    let saved = Saved {
        owner: world.owner.clone(),
        credential: world.key.clone(),
        peer,
        request,
        record,
        cursor,
    };
    let epoch = writer.owner_epoch();
    service.drain_canonical_runtime().await.unwrap();
    (saved, epoch)
}

async fn binding(world: &TestStore, identity: &str) -> StoreCredentialBinding {
    let token = world
        .store
        .issue(
            identity,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let credential = StoreValidator::canonical(world.store.clone())
        .validate_credential(&token.token)
        .await
        .unwrap();
    StoreCredentialBinding::from_validated(&world.store, &credential).unwrap()
}

async fn invoke(
    service: &Arc<Service>,
    caller: &StoreCredentialBinding,
    request: Value,
    allowed: bool,
) -> Value {
    let (status, frames) = service
        .execute_canonical_http(caller.clone(), Envelope::from_value(request).unwrap())
        .await
        .unwrap();
    let first = &frames.envelopes[0];
    if allowed {
        assert_eq!(status, 200, "{first}");
        assert_eq!(first["type"], "operation.updated");
    } else {
        assert!(matches!(status, 403 | 409), "unexpected response {first}");
        assert_eq!(first["type"], "error");
    }
    first["payload"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_recovers_its_fence_before_admission_across_two_restarts() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("twice.sqlite");
    let first = TestStore::create(&path);
    let (saved, mut epoch) = interrupt(&first).await;
    let mut store_epoch = first.store.runtime_epoch().to_owned();
    let conversation = first.conversation.clone();
    let conversation_k = first.conversation_k;
    drop(first);
    let mut replay = None;
    for boot in 1..=2 {
        let store = Arc::new(Store::open(&path, Default::default()).unwrap());
        assert_ne!(store_epoch, store.runtime_epoch());
        store_epoch = store.runtime_epoch().to_owned();
        let world = TestStore {
            session_view: Default::default(),
            offer_directory: Default::default(),
            store,
            owner: saved.owner.clone(),
            key: saved.credential.clone(),
            conversation: conversation.clone(),
            conversation_k,
        };
        let service = Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        let runtime = service.canonical_runtime.get().unwrap();
        assert_ne!(epoch, runtime.durable.owner_epoch());
        epoch = runtime.durable.owner_epoch();
        let sid = rvoip_core::ids::SessionId::from_string("solo");
        assert!(runtime.core.session(&sid).is_none());
        let key = connect_session_runtime::SessionKey {
            tenant: runtime.session_namespace.clone(),
            session: connect_session_runtime::SessionId::new("solo").unwrap(),
        };
        let slots = runtime.session_owner.get().unwrap();
        assert_eq!(
            slots.resolve(&key),
            Err(connect_session_runtime::RuntimeError::UnknownSession)
        );
        let owner = binding(&world, &world.owner).await;
        let guest = binding(&world, &saved.peer.identity_id).await;
        let view = || {
            world
                .store
                .session_view(&world.key, &conversation, "solo")
                .unwrap()
        };
        let before = view();
        let current = invoke(&service, &owner, saved.request.clone(), true).await;
        assert_eq!(current["record_id"], saved.record);
        assert_eq!(current["state"], "unknown");
        assert!(current.get("result").is_none());
        if let Some(previous) = replay.replace(current.clone()) {
            assert_eq!(previous, current);
        }
        let mut other = saved.request.clone();
        other["operation_id"] = json!(format!("competing-{boot}"));
        other["id"] = json!(format!("second-{boot}"));
        invoke(&service, &owner, other, false).await;
        let accept = |sid: &str, id: &str| {
            json!({"v":2,"type":"session.accept",
            "id":id,"ts":chrono::Utc::now(),"cid":conversation,"sid":sid,"operation_id":id,
            "expected_revision":before.topology_revision,
            "payload":{"capabilities_answer":{"audio":["g.711-mu"]}}})
        };
        let fresh = format!("guest-{boot}");
        invoke(&service, &guest, accept("solo", &fresh), false).await;
        assert_eq!(view(), before);
        assert!(runtime.core.session(&sid).is_none());
        assert!(runtime.session_fenced("solo").unwrap());
        assert_eq!(
            slots.open(key.clone()),
            Err(connect_session_runtime::RuntimeError::Stale)
        );
        assert_eq!(
            slots.resolve(&key),
            Err(connect_session_runtime::RuntimeError::UnknownSession)
        );
        let events = world.operation_events(&saved.cursor);
        let original: Vec<_> = events
            .iter()
            .filter(|e| e["operation_id"] == "end")
            .collect();
        assert_eq!(original.len(), 2);
        assert_eq!(original[1]["data"]["data"]["state"], "unknown");
        assert!(original
            .iter()
            .all(|e| e["data"]["data"]["record_id"] == saved.record));
        assert!(!events
            .iter()
            .any(|e| e["operation_id"] == format!("competing-{boot}")));

        // Reuse the guest's refused ID on a different Session. A negative
        // receipt on the fenced Session would make this new intent conflict.
        let mut sibling = invitation(&world);
        sibling.operation_id = format!("open-{boot}");
        sibling.session_id = format!("sibling-{boot}");
        let Action::Invite { participants, .. } = &mut sibling.action else {
            unreachable!()
        };
        participants.push(saved.peer.participant_id.clone());
        let sibling_id = sibling.session_id.clone();
        service
            .canonical_session_held(world.key.clone(), sibling, None, None, None)
            .await
            .unwrap();
        let accepted = invoke(&service, &guest, accept(&sibling_id, &fresh), true).await;
        assert_eq!(accepted["state"], "completed");
        assert_eq!(view(), before);
        service.drain_canonical_runtime().await.unwrap();
    }
}
