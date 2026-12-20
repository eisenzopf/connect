//! Public operation IDs are scoped to the authenticated caller, including
//! recovery reholds and the client-visible entries produced at restart.
use super::*;
use crate::session_runtime::{durable_keys::provision, durable_open::TestStore};

fn other_owner(world: &TestStore) -> TestStore {
    let store = world.store.clone();
    let owner = store.create_identity("other").unwrap().id;
    let key = store
        .issue(
            &owner,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let connect_protocol::Outcome::Conversation(conversation) = store
        .execute(
            &key,
            &connect_protocol::Operation::Create {
                request_id: "another".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![world
                    .owner
                    .clone()]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let conversation_k = store.conversation_key(&conversation.id).unwrap().unwrap();
    TestStore {
        session_view: Default::default(),
        offer_directory: Default::default(),
        store,
        owner,
        key,
        conversation: conversation.id,
        conversation_k,
    }
}

#[test]
fn two_callers_reusing_a_public_id_keep_distinct_runtime_reholds_and_journal_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("same-id.sqlite3");
    let runtime = runtime();
    let first = TestStore::create(&path);
    let second = other_owner(&first);
    let durable = open(&path, 1);
    let sink = DurableBinding::new(
        durable.clone(),
        first.store.clone(),
        runtime.handle().clone(),
    );
    let mut deliveries = Vec::new();
    // Capture each original scope before either command appends a fact.
    let scopes = [&first, &second]
        .map(|world| (world, world.cursor(), world.replacement_authority("source")));
    for (world, cursor, authority) in scopes {
        let keys = runtime
            .block_on(provision(&world.store, &durable, &world.owner))
            .unwrap();
        let tenant = world
            .store
            .identity_durable_keys(&world.owner)
            .unwrap()
            .tenant_id;
        let record = AcceptRecord {
            key: OperationKey {
                tenant,
                owner: world.owner.clone(),
                operation: "same-public".into(),
                keys,
            },
            command_type: "connection.replace",
            digest: DIGEST.to_owned(),
            conversation: world.conversation.clone(),
            conversation_k: world.conversation_k,
            session: "ses".into(),
            connection: Some(authority.source_connection_id.clone()),
            expected_revision: Some(7),
            authority: Some(authority.clone()),
            terminal_reserve: 2,
            expires_at: None,
        };
        let Accept::New(handle) = sink.accept(&record).unwrap() else {
            panic!("distinct admission")
        };
        let original = replacement_id(keys.tenant, keys.principal, "same-public").unwrap();
        sink.confirm_native_setup_for_test(
            runtime.handle(),
            &handle,
            authority.candidate_connection_id.as_deref().unwrap(),
            &record.digest,
        );
        sink.begin_external(
            &handle,
            &ExternalAttempt {
                id: format!("{original}:takeover:1"),
                provider: "device-takeover",
                idempotency_key: format!("{original}:1"),
            },
        )
        .unwrap();
        deliveries.push((
            world,
            cursor,
            original,
            handle.record_id,
            record.key,
            authority,
        ));
    }
    assert_ne!(deliveries[0].2, deliveries[1].2);
    assert_ne!(deliveries[0].3, deliveries[1].3);
    drop(sink);
    Arc::try_unwrap(durable).ok().unwrap().close();

    let durable = open(&path, 2);
    first.install_history(&durable, &runtime);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, first.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.rehold.len(), 2);
    assert_eq!(recovered.effects, 2);
    let sink = DurableBinding::new(
        durable.clone(),
        first.store.clone(),
        runtime.handle().clone(),
    );
    for (world, cursor, original, record_id, key, authority) in deliveries {
        let record = sink.stored(&key).unwrap().unwrap();
        assert_eq!(record.authority.as_ref(), Some(&authority));
        assert_eq!(
            recovered
                .rehold
                .iter()
                .filter(|r| r.original == original)
                .count(),
            1
        );
        let entries = world.operation_events(&cursor);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["conversation_id"], world.conversation);
        assert_eq!(
            entries[0]["audience"],
            serde_json::json!([{"participant_id":authority.actor_participant_id, "membership_epoch":authority.actor_epoch}])
        );
        assert_eq!(entries[0]["operation_id"], "same-public");
        assert_eq!(entries[0]["data"]["data"]["record_id"], record_id);
        assert_eq!(entries[0]["data"]["data"]["state"], "unknown");
    }
}

#[test]
fn recovery_rejects_a_key_whose_conversation_differs_from_the_accepted_source() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wrong-address.sqlite3");
    let runtime = runtime();
    let original = TestStore::create(&path);
    let other = other_owner(&original);
    // Keys follow identity order. TEST_KEYS must name the first caller.
    let (first, second) = if original.owner < other.owner {
        (original, other)
    } else {
        (other, original)
    };
    let first_cursor = first.cursor();
    let second_cursor = second.cursor();
    let durable = open(&path, 1);
    first.provision_owner(&durable, &runtime);
    let sink = DurableBinding::new(
        durable.clone(),
        first.store.clone(),
        runtime.handle().clone(),
    );
    accept_in(
        &sink,
        "wrong-key",
        None,
        &first.conversation,
        second.conversation_k,
        &first.owner,
        first.replacement_authority("conn-1"),
    );
    drop(sink);
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 2);
    first.install_history(&durable, &runtime);
    let result = runtime.block_on(recover_unfinished(&durable, first.store.clone(), now_ms()));
    assert_eq!(
        result.unwrap_err(),
        durable::Error::Invalid("journal conversation differs from accepted source")
    );
    assert_eq!(
        state(&durable, &runtime, "wrong-key"),
        (durable::OperationState::Accepted, None)
    );
    assert!(first.operation_events(&first_cursor).is_empty());
    assert!(second.operation_events(&second_cursor).is_empty());
}
