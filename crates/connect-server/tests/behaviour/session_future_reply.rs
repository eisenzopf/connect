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
    // Another thread owned the stream metadata while this result was recorded.
    assert!(hold.metadata_was_held());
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
        // This request was sent. Either the server answered it, which is a
        // definite refusal, or the signed notice came first and nobody did.
        match denied.problem.as_ref().map(|p| p.code) {
            Some(code) => {
                assert!(matches!(code, 401 | 403), "{code}");
                assert_eq!(denied.certainty, sdk::Certainty::Refused);
            }
            None => {
                assert_eq!(denied.certainty, sdk::Certainty::Uncertain);
                assert_eq!(
                    denied.operation.as_ref().unwrap().operation_id.as_str(),
                    SELECT
                );
            }
        }
        assert!(denied.observation.is_none());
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

/// What the journal holds for one mutation ID, whoever asks for its receipt.
/// Kind 4 is one committed attempt at the effect and 5 is its settlement.
#[derive(Debug, PartialEq, Eq)]
struct Applied {
    originals: u32,
    attempts: u32,
    settlements: u32,
}

fn applied(f: &Fixture, mutation: &str) -> Applied {
    let c = rusqlite::Connection::open(f.server.store.path()).unwrap();
    c.query_row(
        "SELECT (SELECT count(*) FROM durable_journal_facts WHERE mutation_id=?1),
                count(*) FILTER (WHERE f.kind=4), count(*) FILTER (WHERE f.kind=5)
         FROM durable_journal_facts f JOIN durable_journal_facts o ON o.seq=f.original_seq
         WHERE o.mutation_id=?1",
        [mutation],
        |row| {
            Ok(Applied {
                originals: row.get(0)?,
                attempts: row.get(1)?,
                settlements: row.get(2)?,
            })
        },
    )
    .unwrap()
}

/// Two people choose at the same moment: the stream catalog is in use when
/// this command is about to be judged. That is no refusal. The command waits
/// for the holder, notes nothing for the device meanwhile, and is carried out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_selection_waits_for_a_catalog_in_use_before_it_is_judged() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving, config) = room::open_with(&f, &[]).await;
    let (_source, target, participant) = room::peers(&sending, &receiving).await;
    target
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
    let _camera = room::publish(&sending, &participant).await;
    let hold = f
        .server
        .service
        .hold_selection_check_for_test(&config.identity_id, SELECT)
        .unwrap();
    let peer = target.clone();
    let request = tokio::spawn(async move {
        peer.subscribe(select_camera(), revision(2), mutation(SELECT))
            .await
    });
    tokio::time::timeout(Duration::from_secs(8), hold.check_entered())
        .await
        .expect("the command is accepted");
    assert!(hold.metadata_was_held());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!request.is_finished(), "a lock in use refused the command");
    let waiting = applied(&f, SELECT);
    assert_eq!((waiting.attempts, waiting.settlements), (0, 0));
    hold.release();
    let done = tokio::time::timeout(Duration::from_secs(8), request)
        .await
        .expect("the command goes on once the holder lets go")
        .unwrap()
        .expect("the selection is issued")
        .wait(options())
        .await
        .unwrap();
    assert_eq!(done.value.stream_revision, revision(3));
    let done = applied(&f, SELECT);
    assert_eq!((done.attempts, done.settlements), (1, 1));
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

/// ALIGN-013: the client learns that its authority ended while its mutation
/// is in flight. It cannot know the outcome, so it keeps the original ID. A
/// current credential of the same Identity then asks about that original.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_credential_recovers_the_original_mutation_left_uncertain_by_revocation() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving, config) = room::open_with(&f, &[]).await;
    let (_source, target, participant) = room::peers(&sending, &receiving).await;
    target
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
        .expect("the mutation is committed before its reply")
        .to_owned();
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let id = store
        .authenticate(&config.credential)
        .unwrap()
        .credential_id;
    tokio::task::spawn_blocking(move || store.revoke(&admin, &id))
        .await
        .unwrap()
        .unwrap();
    // The reply stays held: only the signed notice can settle this call.
    let Err(uncertain) = tokio::time::timeout(Duration::from_secs(8), request)
        .await
        .expect("the notice must settle the call without its reply")
        .unwrap()
    else {
        panic!("a retired credential received the original result")
    };
    eprintln!("in flight at revocation: {uncertain:?}");
    assert_eq!(uncertain.kind, sdk::ErrorKind::Authentication);
    assert_eq!(uncertain.certainty, sdk::Certainty::Uncertain);
    let key = uncertain.operation.clone().expect("original request ID");
    assert_eq!(key.operation_id.as_str(), SELECT);
    assert_eq!(key.command, "stream.subscribe");
    hold.release();

    let capabilities = vec!["audio".into(), "video".into()];
    let mut grants = Scope::collaboration(vec!["*".into()]);
    grants
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    let current = identities::party_with_scope(&f, &config.identity_id, 197, capabilities, grants);
    let successor = Client::connect(current, "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let saved = json!({"schema":"connect-operation-reference/1","operation_id":SELECT,
        "command":"stream.subscribe","scope":{
        "conversation_id":target.conversation_id(),"session_id":target.session_id(),
        "connection_id":target.id()}});
    let status = successor
        .restore(saved, successor.operation_kinds().stream_subscribe)
        .unwrap()
        .status(options())
        .await;
    eprintln!("successor status: {status:?}");
    let replay = successor
        .conversation_by_id(target.conversation_id().clone())
        .session_by_id(target.session_id().clone())
        .connection_by_id(target.id().clone())
        .subscribe(select_camera(), revision(2), mutation(SELECT))
        .await;
    let replay = match replay {
        Ok(operation) => operation.wait(options()).await,
        Err(error) => Err(error),
    };
    eprintln!(
        "successor retry: {:?}",
        replay.as_ref().map(|r| &r.snapshot)
    );
    let status = status.unwrap();
    assert_eq!(status.state, sdk::OperationState::Completed);
    assert_eq!(status.record_id.as_ref().unwrap().as_str(), record);
    let replay = replay.unwrap();
    assert_eq!(replay.snapshot.record_id, status.record_id);
    assert_eq!(replay.value.stream_revision, revision(3));
    // One applied effect, not only one receipt.
    let effects = applied(&f, SELECT);
    eprintln!("applied effects: {effects:?}");
    assert_eq!(
        effects,
        Applied {
            originals: 1,
            attempts: 1,
            settlements: 1
        }
    );
    successor.close(options()).await.unwrap();
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
