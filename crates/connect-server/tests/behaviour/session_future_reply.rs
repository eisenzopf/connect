//! The same durable result exists before both replies. Releasing a scoped
//! subscription receipt after a parameter exchange still needs a fresh grant.
use super::*;

const SELECT: &str = "explicit-camera-result";

fn select_camera() -> NonEmpty<StreamSelector> {
    one(StreamSelector::Stream(CAMERA.parse().unwrap()))
}

async fn receipt_after_exchange(revoke: bool) {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving, config) = room::open_with(&f, &[]).await;
    let observer = Client::connect(config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let (_source, target, participant) = room::peers(&sending, &receiving).await;
    let audio = target
        .subscribe(
            one(StreamSelector::Participant {
                participant_id: participant.participant_id.clone(),
                kinds: Some(one(Medium::Audio)),
            }),
            revision(1),
            mutation("explicit-audio"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(audio.value.stream_revision, revision(2));
    let _camera = room::publish(&sending, &participant).await;
    let hold = f
        .server
        .service
        .hold_selection_reply_for_test(&config.identity_id, SELECT)
        .unwrap();
    let peer = target.clone();
    let request = tokio::spawn(async move {
        peer.subscribe(select_camera(), revision(2), mutation(SELECT))
            .await
    });
    let record = tokio::time::timeout(Duration::from_secs(8), hold.published())
        .await
        .expect("resource change published before reply");
    // An independent signed peer checks the journal, without accepting media.
    let witness = observer
        .restore(
            json!({"schema":"connect-operation-reference/1","operation_id":SELECT,
            "command":"stream.subscribe","scope":{
            "conversation_id":target.conversation_id(),"session_id":target.session_id(),
            "connection_id":target.id()}}),
            observer.operation_kinds().stream_subscribe,
        )
        .unwrap();
    let current = witness.status(options()).await.unwrap();
    assert_eq!(current.state, sdk::OperationState::Completed);
    assert_eq!(current.record_id.as_ref().unwrap().as_str(), record);
    assert_ne!(current.record_id, audio.snapshot.record_id);
    assert!(!request.is_finished());
    eprintln!("completed {record} confirmed by second signed client before resource reply");
    if revoke {
        let store = f.server.store.clone();
        let admin = store.authenticate(&f.admin).unwrap();
        let id = store
            .authenticate(&config.credential)
            .unwrap()
            .credential_id;
        tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || store.revoke(&admin, &id)),
        )
        .await
        .expect("activation grant must be released before reply")
        .unwrap()
        .unwrap();
        assert!(f.server.store.authenticate(&config.credential).is_err());
    }
    hold.release();
    let issued = request.await.unwrap();
    if let Err(e) = &issued {
        eprintln!("selection response {:?}, {:?}", e.kind, e.problem);
    }
    if revoke {
        let Err(denied) = issued else {
            panic!("revoked credential received a completed selection")
        };
        assert_eq!(denied.kind, sdk::ErrorKind::Authentication);
        assert!(matches!(
            denied.problem.as_ref().map(|p| p.code),
            Some(401 | 403)
        ));
    } else {
        let done = issued.unwrap().wait(options()).await.unwrap();
        assert_eq!(done.snapshot.record_id, current.record_id);
        assert!(done.value.resources_changed);
        assert_eq!(done.value.stream_revision, revision(3));
        assert!(done
            .value
            .bindings
            .as_ref()
            .unwrap()
            .iter()
            .any(|b| b.parameters.id.as_str() == CAMERA
                && b.parameters.direction == Direction::Recvonly));
        let replay = target
            .subscribe(select_camera(), revision(2), mutation(SELECT))
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        assert_eq!(replay.snapshot.record_id, current.record_id);
        assert_eq!(replay.value.stream_revision, revision(3));
        let Err(changed) = target
            .subscribe(
                one(StreamSelector::Stream("voice".parse().unwrap())),
                revision(2),
                mutation(SELECT),
            )
            .await
        else {
            panic!("different selector reused a completed operation ID")
        };
        assert_eq!(changed.kind, sdk::ErrorKind::Conflict);
        assert_eq!(
            witness.status(options()).await.unwrap().record_id,
            current.record_id
        );
        assert_eq!(
            target
                .native_negotiation()
                .unwrap()
                .unwrap()
                .stream_revision,
            revision(3)
        );
        eprintln!("signed reply and exact replay observed {record} at revision 3, changed selector refused");
    }
    observer.close(options()).await.unwrap();
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resource_receipt_replays_only_the_original_signed_camera_selector() {
    receipt_after_exchange(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoking_the_credential_after_publication_withholds_the_original_resource_receipt() {
    receipt_after_exchange(true).await;
}
