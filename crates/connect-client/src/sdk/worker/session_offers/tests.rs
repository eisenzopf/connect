use super::*;
use serde_json::json;

fn original() -> OperationKey {
    OperationKey {
        operation_id: "offer".parse().unwrap(),
        command: "connection.offer".into(),
        scope: OperationScope {
            conversation_id: Some("room".parse().unwrap()),
            session_id: Some("session".parse().unwrap()),
            connection_id: Some("connection".parse().unwrap()),
        },
    }
}

#[tokio::test(start_paused = true)]
async fn end_during_the_confirmation_write_retires_the_unpublished_route_and_seals_the_handle() {
    let key = original();
    let offers = Offers::default();
    let offer = offers
        .register(
            Some(&key),
            json!({}),
            key.scope.command(Some(&key.operation_id)),
        )
        .unwrap();
    let grant = &offer.generation;
    let selected = crate::sdk::video_feedback::epochs::tests::selected();
    let stream = streams::StreamKey {
        conversation_id: grant.conversation.clone(),
        session_id: grant.session.clone(),
        connection_id: grant.connection.clone(),
        stream_id: selected.streams[0].id.clone(),
    };
    let media = media::Inbox::default();
    let cache = std::sync::Mutex::new(NativeCache::new());
    media
        .install(
            &grant.conversation,
            &grant.session,
            &grant.connection,
            &selected,
        )
        .unwrap();
    offers.withdraw(&grant.conversation, &grant.session);
    let context = (
        "owner".parse().unwrap(),
        json!({}),
        json!({}),
        [(stream.stream_id.clone(), 7)].into(),
    );
    offer.publish(&cache, &media, (selected, context)).unwrap();
    let held = cache.lock().unwrap();
    let retired = held
        .get(&grant.connection)
        .expect("a written handle must not be reused");
    assert!(retired.ended);
    assert!(retired.reserved_handles.contains(&7));
    drop(held);
    assert!(!media.routes.has_admitted_media());
    assert!(
        matches!(media.routes.get_for_receive(&stream),Err(e) if e.kind==ErrorKind::ResyncRequired)
    );
    let options = RequestOptions::new(Duration::from_secs(1)).unwrap();
    assert!(
        matches!(media.receive(&stream,options).await,Err(e) if e.kind==ErrorKind::ResyncRequired)
    );
}

#[test]
fn offer_witnesses_are_bounded_by_live_commands_and_exact_scopes() {
    let key = original();
    let offers = Offers::default();
    let register = || {
        offers
            .register(
                Some(&key),
                json!({}),
                key.scope.command(Some(&key.operation_id)),
            )
            .unwrap()
    };
    for _ in 0..REQUEST_CAPACITY * 4 {
        drop(register());
    }
    let held = register();
    assert_eq!(offers.0.lock().len(), 1);
    let generation = &held.generation;
    offers.withdraw(&generation.conversation, &"elsewhere".parse().unwrap());
    offers.withdraw(&"elsewhere".parse().unwrap(), &generation.session);
    assert!(!held.withdrawn());
    offers.withdraw(&generation.conversation, &generation.session);
    assert!(held.withdrawn());
    assert!(offers.0.lock().is_empty());
    let mut scope = key.scope.command(Some(&key.operation_id));
    scope.session_id = Some("sibling".into());
    assert!(offers.register(Some(&key), json!({}), scope).is_err());
}
