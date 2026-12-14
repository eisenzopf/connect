//! Exercise a real recipient socket and public status, independently of
//! the in-memory catalog layout and journal implementation.
use super::*;

async fn receive(
    host: &mut CanonicalClient,
    mut barrier: Option<&mut activation::Barrier>,
) -> Value {
    let until = tokio::time::Instant::now() + Duration::from_secs(6);
    for _ in 0..128 {
        let frame = tokio::time::timeout_at(until, host.receive())
            .await
            .expect("recipient deadline")
            .unwrap();
        let wire = frame.original();
        match frame.kind() {
            "capability.advertise" => {
                assert!(barrier.is_none(), "a replay published another descriptor");
                assert_eq!(wire["signature"]["alg"], "EdDSA");
                assert!(wire["signature"]["sig"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()));
                assert!(wire.get("in_reply_to").is_none() && wire.get("operation_id").is_none());
                return wire.clone();
            }
            _ if barrier.is_some() => {
                if barrier
                    .as_deref_mut()
                    .unwrap()
                    .observe(wire)
                    .expect("activation or ACK only")
                {
                    return Value::Null;
                }
            }
            "connection.ready" | "stream.opened" | "stream.closed" | "connection.quality" => {}
            other => panic!("unexpected recipient event {other}"),
        }
    }
    panic!("recipient did not reach the requested observation");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_catalog_replay_preserves_the_replacement_without_rebroadcast_or_media_change() {
    let mut grant = guest_scope();
    if !grant
        .operations
        .iter()
        .any(|op| op == "capability.advertise")
    {
        grant.operations.push("capability.advertise".into());
    }
    let mut r = room(grant, vec![]).await;
    let call = establish_call(&mut r).await;
    let mut audio = Probes::new(&r, &call);
    let participant = r.participants[&r.guest_config.identity_id].clone();
    let before = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{"exact":[17,true]}});
    let withdrawn = json!({"audio_codecs":[],"future":{"exact":[29,false]}});
    let mut records = Vec::new();
    let mut audit = http(&r.f, &r.guest_config.credential).await;
    for (id, descriptor, trigger) in [
        ("catalog-first", &before, "endpoint-change"),
        ("catalog-next", &withdrawn, "network-adapt"),
    ] {
        let result = r
            .guest
            .advertise_native_capabilities(
                quality_scope(&r.cid, id),
                &participant,
                descriptor.clone(),
                trigger,
            )
            .await
            .unwrap();
        assert_eq!(result.state, OperationState::Completed);
        assert_eq!(result.command_type.as_deref(), Some("capability.advertise"));
        assert_eq!(result.operation_id.as_str(), id);
        assert_eq!(result.expected_revision, Some(2));
        let record = result.record_id.as_ref().unwrap().as_str();
        assert!(!record.is_empty());
        let body = result.result.as_ref().unwrap();
        assert_eq!(body["advertisement_record_id"], record);
        assert_eq!(body["stream_revision"], 2);
        assert_eq!(body["resources_changed"], false);
        let delivered = receive(&mut r.host, None).await;
        assert_eq!(delivered["cid"], r.cid);
        assert_eq!(delivered["sid"], "native-session");
        assert_eq!(delivered["connid"], "guest-conn");
        assert_eq!(delivered["payload"]["trigger"], trigger);
        assert_eq!(delivered["payload"]["by_participant"], participant);
        assert_eq!(&delivered["payload"]["capabilities"], descriptor);
        records.push(result);
    }
    assert_ne!(records[0].record_id, records[1].record_id);
    let replay = r
        .guest
        .advertise_native_capabilities(
            quality_scope(&r.cid, "catalog-first"),
            &participant,
            before,
            "endpoint-change",
        )
        .await
        .unwrap();
    assert_eq!(replay.record_id, records[0].record_id);
    assert_eq!(replay.result, records[0].result);
    let different = r
        .guest
        .advertise_native_capabilities(
            quality_scope(&r.cid, "catalog-first"),
            &participant,
            withdrawn,
            "endpoint-change",
        )
        .await;
    assert!(matches!(different, Err(ClientError::Application(e)) if e.code == "conflict"));
    let current = audit
        .operation_get(
            "catalog-next",
            CommandScope {
                conversation_id: Some(r.cid.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(current.record_id, records[1].record_id);
    assert_eq!(current.result, records[1].result);
    let cursor = activation::position(&r).await;
    audio.check(&mut r, Audio::Live, None).await;
    let id = r.host.keepalive().await.unwrap();
    let mut barrier = activation::Barrier::new(&r.cid, "host-conn", id);
    receive(&mut r.host, Some(&mut barrier)).await;
    barrier.confirm(&r, cursor).await;
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
