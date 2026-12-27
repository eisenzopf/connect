//! A Core-visible camera whose signed Session offer has not yet committed
//! cannot provide a publisher grant to a retained participant selector.
use super::*;

/// The controls the journal holds for this Connection at one stream revision
/// (subject kind 13), and their committed attempts (kind 4) at an effect.
fn controls(f: &Fixture, target: &sdk::Connection, expected: i64) -> (i64, i64) {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    db.query_row(
        "WITH originals AS (
             SELECT seq,json_extract(CAST(body AS TEXT),'$.change.Device.Accept.seed') AS seed
             FROM durable_journal_facts WHERE subject_kind=13 AND original_seq=seq)
         SELECT count(DISTINCT o.seq),count(a.seq)
         FROM originals o LEFT JOIN durable_journal_facts a ON a.original_seq=o.seq AND a.kind=4
         WHERE json_extract(o.seed,'$.connection')=?1 AND json_extract(o.seed,'$.session')=?2
           AND json_extract(o.seed,'$.revision')=?3",
        rusqlite::params![target.id().as_str(), target.session_id().as_str(), expected],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

fn children(f: &Fixture, target: &sdk::Connection) -> (i64, i64) {
    controls(f, target, 2)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_core_visible_camera_must_publish_before_one_automatic_offer() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (_publisher, sending, subscriber, receiving) = room::open(&f).await;
    let (source, target, participant) = room::peers(&sending, &receiving).await;
    let selector = target
        .subscribe(
            one(StreamSelector::Participant {
                participant_id: participant.participant_id.clone(),
                kinds: None,
            }),
            revision(1),
            mutation("pending-publisher-selector"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(selector.value.stream_revision, revision(2));
    assert!(selector.snapshot.record_id.is_some());
    // The same query finds the selector itself, so an empty answer means none.
    assert_eq!(controls(&f, &target, 1), (1, 1));
    assert_eq!(children(&f, &target), (0, 0));
    let gate = f
        .server
        .service
        .hold_pending_publisher_for_test(
            target.session_id().as_str(),
            "camera-source",
            "camera-source-offer",
            target.id().as_str(),
            selector.snapshot.record_id.as_ref().unwrap().as_str(),
            2,
        )
        .unwrap();
    let publish = room::publish(&sending, &participant);
    tokio::pin!(publish);
    tokio::select! {
        _ = &mut publish => panic!("camera passed the held publication"),
        result = tokio::time::timeout(Duration::from_secs(6), gate.observed()) => {
            result.expect("the Core plan names this exact camera before publication")
        }
    };
    let pending = children(&f, &target);
    let hint = target.native_reconciliation().unwrap();
    let admitted = gate.release();
    eprintln!("pre-publication reservation={admitted}, operations/effects={pending:?}");
    assert!(!admitted);
    assert_eq!(pending, (0, 0));
    assert!(hint.is_none());
    let camera = publish.await;
    let receipt = materialize(&subscriber, &target, &selector.snapshot).await;
    assert_eq!(receipt.stream_revision, revision(3));
    assert_eq!(children(&f, &target), (1, 1));
    let mic = source.stream_by_id("voice".parse().unwrap());
    let audio = target.stream_by_id("monitor-audio".parse().unwrap());
    let tx = camera.stream_by_id(CAMERA.parse().unwrap());
    let rx = target.stream_by_id(CAMERA.parse().unwrap());
    drain(&audio).await;
    drain(&rx).await;
    let (_, av) = tokio::join!(send(mic, tx, 0, Instant::now()), receive(audio, rx, true));
    let loud = media::decoded_audio(f.temp.path(), &av.0);
    let pixels = media::decoded_video(f.temp.path(), &av.1.unwrap());
    eprintln!("after publication decoded {loud} loud samples, {pixels} RGB bytes");
}
