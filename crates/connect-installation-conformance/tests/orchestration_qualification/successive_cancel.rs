//! Cancel an accepted second handoff while Core is waiting for candidate duplex.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_second_handoff_keeps_its_private_audio_and_original() {
    let f = Fixture::with_native_handoff_profile(true).await;
    let mut h = successive::prepare(&f).await;
    let audio = &mut h.fixture.programme;
    let cancel_id = "qualification-cancel-second-handoff";
    let decision_options = || MutationOptions {
        operation_id: cancel_id.parse().unwrap(),
        request: options(),
        extensions: None,
    };
    let client = audio
        .during(Client::connect(
            h.next.config.clone(),
            "tnt_default".parse().unwrap(),
        ))
        .await
        .unwrap();
    let original = client
        .restore(
            h.second_ref.clone(),
            client.operation_kinds().session_handoff,
        )
        .unwrap();
    let span = audio.mark();
    let decision_started = Instant::now();
    let cancel = audio
        .during(original.cancel(decision_options()))
        .await
        .unwrap();
    let decision_us = decision_started.elapsed().as_micros();
    let decision_ref = cancel.reference_json();
    let decision = audio.during(cancel.wait(options())).await.unwrap();
    assert_eq!(decision.value.target.as_str(), h.next.scene.handoff);
    assert_eq!(
        decision.value.observed_state,
        sdk::OperationState::Cancelled
    );
    assert_eq!(decision.value.disposition, "cancelled_before_commit");
    let decision_record = decision.snapshot.record_id.unwrap();
    assert_ne!(decision_record.as_str(), h.second_original);
    audio.during(client.close(options())).await.unwrap();

    let one_way = audio.range(Duration::from_millis(400)).await;
    audio.require_routes(
        "private audio immediately after H2 cancellation",
        &one_way,
        &[(2, 1)],
    );
    let across_decision = audio.since(span);
    audio.require_routes(
        "private audio across the signed cancel decision",
        &across_decision,
        &[(2, 1)],
    );
    // Make both directions available as they were for the successful control.
    // Cancelling H2 cannot roll back C2, leak its private audio or revive H2.
    audio.set_outgoing_silent(false);
    let duplex = audio.range(Duration::from_millis(500)).await;
    audio.require_routes("C2 duplex after late readiness", &duplex, &[(2, 1), (1, 2)]);

    let exact_replay = audio.during(h.next.submit(h.input.clone())).await;
    assert_eq!(exact_replay, h.second_ref);
    let fresh = audio
        .during(Client::connect(
            h.next.config.clone(),
            "tnt_default".parse().unwrap(),
        ))
        .await
        .unwrap();
    let restored = fresh
        .restore(exact_replay, fresh.operation_kinds().session_handoff)
        .unwrap();
    let observed = audio.during(restored.status(options())).await.unwrap();
    assert_eq!(observed.state, sdk::OperationState::Cancelled);
    assert_eq!(observed.record_id.unwrap().as_str(), h.second_original);
    let failure = match audio.during(restored.wait(options())).await {
        Ok(_) => panic!("a cancelled H2 returned a completed handoff"),
        Err(e) => e,
    };
    assert_eq!(failure.kind, sdk::ErrorKind::Cancelled);
    assert_eq!(failure.certainty, sdk::Certainty::Recorded);
    assert_eq!(
        failure.observation.unwrap().record_id.unwrap().as_str(),
        h.second_original
    );

    let replayed = audio
        .during(restored.cancel(decision_options()))
        .await
        .unwrap();
    assert_eq!(replayed.reference_json(), decision_ref);
    let repeated = audio.during(replayed.wait(options())).await.unwrap();
    assert_eq!(repeated.snapshot.record_id.as_ref(), Some(&decision_record));
    assert_eq!(repeated.value.disposition, decision.value.disposition);
    audio.during(fresh.close(options())).await.unwrap();
    let first = audio.during(h.first.recover(h.first_ref.clone())).await;
    assert_eq!(first, h.first_original);

    let original = handoff::original(&f, &h.credential, h.next.scene.handoff);
    assert_eq!(original.record_id, h.second_original);
    assert_eq!(original.state, OperationState::Cancelled);
    assert!(original.cancel_requested && original.effects.is_empty());
    let previous = handoff::original(&f, &h.fixture.credential, h.first.scene.handoff);
    assert_eq!(previous.record_id, h.first_original);
    assert_eq!(previous.state, OperationState::Completed);
    assert_eq!(previous.effects.len(), 1);
    assert_eq!(previous.effects[0].attempt, 1);

    let recovered = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "private duplex after decision replay and original recovery",
        &recovered,
        &[(2, 1), (1, 2)],
    );
    assert!(
        !h.successor.published(),
        "cancelled H2 published a public audience"
    );
    println!(
        "successive-cancellation-receipt {}",
        json!({
            "first_original":first,"second_original":original.record_id,
            "second_consultation":h.next.consult_record,"decision_record":decision_record.as_str(),
            "disposition":decision.value.disposition,"original_state":original.state,
            "original_effects":original.effects.len(),"first_effects":previous.effects.len(),
            "original_replay_same_record":true,"decision_replay_same_record":true,"published":h.successor.published(),
            "cancel_submission_us":decision_us,
            "private_across_decision":audio.receipt("private_across_decision",&across_decision),
            "immediate_private":audio.receipt("private_after_cancel",&one_way),
            "late_duplex":audio.receipt("private_after_late_readiness",&duplex),
            "after_recovery":audio.receipt("private_after_signed_recovery",&recovered)
        })
    );
    h.shutdown().await;
    f.server.shutdown().await.unwrap();
}
