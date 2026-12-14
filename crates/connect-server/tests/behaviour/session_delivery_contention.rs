//! Diagnostic for the initial PCMA-capable Session in moves-0ddfe5d1b.
//! Keep the physical negotiation PCMU-only. The first command encounters
//! the actual held Session metadata lock. No native result is fabricated.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn initial_pcma_session_declaration_under_real_metadata_contention() {
    let mut grant = guest_scope();
    for name in ["connection.update", "capability.advertise"] {
        if !grant.operations.iter().any(|op| op == name) {
            grant.operations.push(name.to_owned());
        }
    }
    let mut room = room_with_audio(grant, vec![], &["g.711-mu", "g.711-a"]).await;
    let call = establish_call(&mut room).await;
    let _media = probes::Probes::new(&room, &call);
    let config = identities::party_with_scope(
        &room.f,
        &room.f.client.identity_id,
        108,
        vec!["audio".into()],
        guest_scope(),
    );
    let mut recipient = NativePeer::open(&config).await;
    recipient.native(&room.cid).await;
    wait_operation(
        &room.f,
        &config.credential,
        &room.cid,
        "capability-slow-offer",
        OperationState::Completed,
    )
    .await;
    recipient.barrier().await;
    assert!(room
        .f
        .server
        .service
        .native_audio_pair_for_test("guest-conn", SLOW)
        .is_some());
    let sender = &room.participants[&room.guest_config.identity_id];
    let mut descriptor = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{}});
    for i in 0..8 {
        descriptor["future"][format!("bounded_{i}")] = json!("x".repeat(1500));
    }
    let probe = room
        .f
        .server
        .service
        .hold_catalog_ack_for_test(&room.guest_config.identity_id, FIRST)
        .unwrap();
    probe.occupy_metadata_once();
    let initial = room
        .guest
        .advertise_native_capabilities(
            scope(&room.cid, FIRST),
            sender,
            descriptor.clone(),
            "endpoint-change",
        )
        .await
        .unwrap();
    let prior = room
        .guest
        .advertise_native_capabilities(
            scope(&room.cid, FIRST),
            sender,
            descriptor.clone(),
            "endpoint-change",
        )
        .await
        .unwrap();
    assert_eq!(initial.state, prior.state);
    assert!(initial.record_id.is_some());
    assert_eq!(initial.record_id, prior.record_id);
    assert_eq!(initial.result, prior.result);
    assert_eq!(initial.problem, prior.problem);
    assert_eq!(probe.dispatches(), 1);
    eprintln!(
        "pcma-0ddfe5d1b original {:?}, problem {:?}, exact replay with one dispatch",
        initial.state,
        initial.problem.as_ref().and_then(|v| v["code"].as_str())
    );
    let fresh = room
        .guest
        .advertise_native_capabilities(
            scope(&room.cid, "fresh-after-contention"),
            sender,
            descriptor,
            "endpoint-change",
        )
        .await
        .unwrap();
    assert_ne!(initial.record_id, fresh.record_id);
    assert_eq!(fresh.state, OperationState::Completed);
    assert_eq!(fresh.result.as_ref().unwrap()["stream_revision"], 2);
    eprintln!("pcma-0ddfe5d1b separate fresh original completed at unchanged stream revision 2");
    drop(recipient);
    room.host.close();
    room.guest.close();
    room.f.server.shutdown().await.unwrap();
    // Preserve the expected positive declaration. This remains a red
    // reproducer while a momentarily occupied lock is a terminal refusal.
    assert_eq!(initial.state, OperationState::Completed);
}
