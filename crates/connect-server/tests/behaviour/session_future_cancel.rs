//! Keep the real SDK answer at the exact pre-write boundary. A second
//! signed peer may query and cancel, but cannot acquire the first socket.
use super::*;
use sdk::OperationState::{Cancelled, Completed, Preparing, Unknown};

async fn withdrawn(
    op: &sdk::Operation<sdk::StreamSelectionReceipt>,
    observed: &sdk::NativeReconciliation,
) -> sdk::OperationState {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let fresh = op.status(options()).await.unwrap();
            assert_eq!(fresh.key, observed.key);
            assert_eq!(fresh.record_id, observed.record_id);
            match fresh.state {
                Cancelled | Unknown => return fresh.state,
                Preparing => tokio::time::sleep(Duration::from_millis(20)).await,
                state => panic!("unexpected cancellation observation {state:?}"),
            }
        }
    })
    .await
    .expect("cancellation must revoke the pending attempt before its answer or deadline")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_while_the_sdk_holds_an_answer_cannot_activate_or_reissue_the_camera() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving, credentials) =
        room::open_with(&f, &["operation.cancel", "connection.update"]).await;
    let observer = Client::connect(credentials, "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let (source, target, participant) = room::peers(&sending, &receiving).await;
    let selector = target
        .subscribe(
            one(StreamSelector::Participant {
                participant_id: participant.participant_id.clone(),
                kinds: None,
            }),
            revision(1),
            mutation("select-before-cancel"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(selector.snapshot.state, Completed);
    assert_eq!(selector.value.stream_revision, revision(2));
    let hold = target
        .hold_reconciliation_answer_for_test(&selector.snapshot)
        .unwrap();
    let camera = room::publish(&sending, &participant).await;
    tokio::time::timeout(Duration::from_secs(8), hold.held())
        .await
        .expect("SDK prepared the signed answer for the additional camera");
    let pending = target.native_reconciliation().unwrap().unwrap();
    assert_eq!(pending.phase, Phase::Authorizing);
    assert!(!pending.bindings_adopted);
    assert_eq!(pending.key.scope, selector.snapshot.key.scope);
    assert_eq!(pending.key.command, "stream.reconcile");
    assert_eq!(pending.subscription_record_id, selector.snapshot.record_id);
    assert!(pending.record_id.is_some());
    assert_ne!(pending.record_id, selector.snapshot.record_id);
    assert_eq!(pending.expected_revision, 2);
    assert_eq!(hold.offers(), 1);
    let op = pending.operation(&observer);
    let before = op.status(options()).await.unwrap();
    assert_eq!(before.state, Preparing);
    assert_eq!(before.record_id, pending.record_id);
    let cancelled = op.cancel(mutation("cancel-pending-camera")).await.unwrap();
    assert_eq!(
        cancelled.reference().key().operation_id.as_str(),
        "cancel-pending-camera"
    );
    let state = withdrawn(&op, &pending).await;
    eprintln!(
        "original {:?} transitioned from Preparing to {state:?} with its answer still held",
        pending.record_id
    );

    // Releasing an already prepared answer cannot turn a superseded grant
    // into a new admission. A second real status read traverses the original
    // socket after that write, before checking local adoption.
    hold.release();
    tokio::time::timeout(Duration::from_secs(3), hold.sent())
        .await
        .expect("SDK sent the withheld answer late");
    let late = pending
        .operation(&subscriber)
        .status(options())
        .await
        .unwrap();
    assert_eq!(late.record_id, pending.record_id);
    assert_eq!(late.state, state);
    if state == Unknown {
        // Unlike another selector, quality bypasses the SDK's own local
        // preparation exclusion. This refusal must come from the server.
        let update = target
            .update(
                sdk::ConnectionUpdate::Quality { interval_ms: 500 },
                revision(2),
                mutation("quality-during-uncertainty"),
            )
            .await;
        let Err(refused) = update else {
            panic!("uncertain attempt yielded its physical slot to a fresh command")
        };
        assert_eq!(refused.kind, sdk::ErrorKind::Conflict);
        assert_eq!(refused.certainty, sdk::Certainty::Refused);
        assert_eq!(refused.problem.as_ref().unwrap().code, 409);
    }

    let audio = target.stream_by_id("monitor-audio".parse().unwrap());
    let generic = target.stream_by_id("monitor-video".parse().unwrap());
    drain(&audio).await;
    let (_, av) = tokio::join!(
        send(
            source.stream_by_id("voice".parse().unwrap()),
            camera.stream_by_id(CAMERA.parse().unwrap()),
            0,
            Instant::now(),
        ),
        receive(audio, generic, false)
    );
    assert!(av.1.is_none());
    let loud = media::decoded_audio(f.temp.path(), &av.0);
    let latest = op.status(options()).await.unwrap();
    assert_eq!(latest.record_id, pending.record_id);
    assert_eq!(latest.state, state);
    let local = target.native_reconciliation().unwrap().unwrap();
    assert_eq!(local.key, pending.key);
    assert_eq!(local.record_id, pending.record_id);
    assert!(!local.bindings_adopted);
    assert_ne!(local.phase, Phase::Recorded);
    let media = target.native_negotiation().unwrap().unwrap();
    assert_eq!(media.stream_revision, revision(2));
    assert!(!media.streams.iter().any(|s| s.id.as_str() == CAMERA));
    assert_eq!(hold.offers(), 1);
    eprintln!("one signed callback, no late adoption, {loud} loud PCMU samples at revision 2");
    observer.close(options()).await.unwrap();
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
