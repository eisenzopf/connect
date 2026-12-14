//! A/B setup is part of accept. Preparation, SDP and decoder messages
//! must never mint a new challenge for an existing operation.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::Connection;
use std::sync::Arc;
const OP: &[u8] = b"move-with-vp8";

fn source(d: &Durable, fx: Fixture) -> OperationSource {
    let (reservation_id, nonce) = d
        .ids()
        .video_identifiers(fx.owner, OP, &DIGEST)
        .expect("original");
    OperationSource {
        conversation_id: "conversation".into(),
        session_id: "call".into(),
        connection_id: Some("old".into()),
        expected_revision: Some(25),
        authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
            actor_participant_id: "participant".into(),
            actor_epoch: 1,
            initiator_identity: "original".into(),
            retained_identity: "retained".into(),
            source_connection_id: "old".into(),
            retained_connection_id: "other".into(),
            candidate_connection_id: None,
            video: Some(Arc::new(VideoReservation {
                reservation_id,
                nonce,
                previous_publication: "camera".into(),
                previous_receiver: "camera".into(),
                preview_stream_id: "private-A".into(),
                public_stream_id: "public-B".into(),
                precut_bridge: true,
            })),
        })),
    }
}
fn video(s: &mut OperationSource) -> &mut VideoReservation {
    let Some(OperationAuthority::Replacement(authority)) = s.authority.as_mut() else {
        panic!("authority")
    };
    Arc::make_mut(authority.video.as_mut().expect("reservation"))
}

#[tokio::test]
async fn same_original_after_restart_or_interruption_retains_the_exact_reservation() {
    let path = db("saved-video");
    let d = open(&path);
    let fx = fixture(&d).await;
    let original = source(&d, fx);
    let bound = original.clone();
    let added = d
        .write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&bound)))
        .await
        .expect("accept");
    assert_eq!(added.cost.data_statements(), 1);
    let handle = accepted(added.value);
    let op = handle.op();
    let raw = Connection::open(&path).expect("read");
    let bytes: i64 = raw
        .query_row(
            "SELECT length(video_reservation) FROM durable_operations WHERE op_k=?1",
            [op.get()],
            |r| r.get(0),
        )
        .expect("length");
    assert!((1..=2048).contains(&bytes));
    drop(raw);
    d.close();

    let d = open(&path);
    let recovery = d
        .read(|r| r.unfinished_operations())
        .await
        .expect("recover");
    assert_eq!(recovery.value.len(), 1);
    assert_eq!(recovery.value[0].source.as_deref(), Some(&original));
    let same = source(&d, fx);
    assert_eq!(same, original);
    let rev = handle.revision();
    let closed = d
        .write(move |tx| tx.close_operation(op, OperationState::Accepted, rev, Close::Interrupted))
        .await
        .expect("interrupted");
    assert_eq!(closed.value.source.as_deref(), Some(&original));
    let mutations: &[fn(&mut VideoReservation)] = &[
        |r| r.reservation_id.push('x'),
        |r| r.nonce.push('x'),
        |r| r.previous_publication.push('x'),
        |r| r.previous_receiver.push('x'),
        |r| r.preview_stream_id.push('x'),
        |r| r.public_stream_id.push('x'),
        |r| r.precut_bridge = false,
    ];
    for mutate in mutations {
        let mut changed = same.clone();
        mutate(video(&mut changed));
        assert!(matches!(
            d.write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&changed)))
                .await,
            Err(Error::Conflict(_))
        ));
    }
    let resumed = d
        .write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&same)))
        .await
        .expect("resume");
    let newer = accepted(resumed.value);
    assert_eq!(newer.op(), op);
    assert!(newer.revision() > rev);
    let done = d
        .write(move |tx| tx.finish(newer, Outcome::Succeeded(Some(b"moved"))))
        .await
        .expect("finish");
    assert_eq!(done.value.source.as_deref(), Some(&original));
    let replay = d
        .write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&original)))
        .await
        .expect("replay");
    let Accept::Replay(receipt) = replay.value else {
        panic!("a completion cannot be admitted twice")
    };
    assert_eq!(receipt, done.value);
    println!("VP8 bytes={bytes} accept={:?} recovery={:?} interrupted={:?} resume={:?} finish={:?} replay={:?}",added.cost,recovery.cost,closed.cost,resumed.cost,done.cost,replay.cost);
}

#[tokio::test]
async fn a_malformed_setup_cannot_be_written_or_silently_lost_on_recovery() {
    let path = db("invalid-video");
    let d = open(&path);
    let fx = fixture(&d).await;
    let bad: &[fn(&mut VideoReservation)] = &[
        |r| r.nonce.clear(),
        |r| r.reservation_id = r.nonce.clone(),
        |r| r.previous_receiver = "a".repeat(129),
        |r| r.public_stream_id = r.preview_stream_id.clone(),
        |r| r.preview_stream_id.push('/'),
    ];
    for change in bad {
        let mut s = source(&d, fx);
        change(video(&mut s));
        assert!(matches!(
            d.write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&s)))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    assert_eq!(count(&path, "durable_operations"), 0);
    let staged = source(&d, fx);
    let rolled_back = d
        .write(move |tx| {
            tx.accept_with_source(intent(fx, OP), Some(&staged))?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await;
    assert!(rolled_back.is_err());
    assert_eq!(count(&path, "durable_operations"), 0);
    let s = source(&d, fx);
    d.write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&s)))
        .await
        .expect("one valid row");
    d.close();
    let raw = Connection::open(&path).expect("damage fixture");
    for bytes in [
        vec![2, b'{', b'}'],
        vec![1, b'{', b'}'],
        vec![1; 2049],
        vec![],
    ] {
        raw.execute(
            "UPDATE durable_operations SET video_reservation=?1",
            [bytes],
        )
        .expect("alter payload");
        let d = open(&path);
        assert!(d.read(|r| r.unfinished_operations()).await.is_err());
        assert!(d.read(move |r| r.operation(fx.owner, OP)).await.is_err());
        d.close();
    }
}

#[test]
fn setup_is_bound_to_installation_caller_and_digest() {
    let ids = IdCodec::new(&TEST_SECRET).expect("codec");
    let owner = PrincipalKey::new(TenantKey::new(1), 1);
    let original = ids.video_identifiers(owner, OP, &DIGEST).expect("valid");
    for other in [
        ids.video_identifiers(owner, b"other", &DIGEST),
        ids.video_identifiers(owner, OP, &OTHER_DIGEST),
        ids.video_identifiers(PrincipalKey::new(TenantKey::new(1), 2), OP, &DIGEST),
        ids.video_identifiers(PrincipalKey::new(TenantKey::new(2), 1), OP, &DIGEST),
        IdCodec::new(&[9; 32])
            .expect("second installation")
            .video_identifiers(owner, OP, &DIGEST),
    ] {
        let other = other.expect("valid");
        assert_ne!(original.0, other.0);
        assert_ne!(original.1, other.1);
    }
}

#[tokio::test]
async fn migration_from_seven_preserves_the_original_without_inventing_a_reservation() {
    let path = db("video-migration");
    let d = open(&path);
    let fx = fixture(&d).await;
    let mut prior = source(&d, fx);
    let Some(OperationAuthority::Replacement(a)) = prior.authority.as_mut() else {
        panic!("original")
    };
    a.video = None;
    let saved = prior.clone();
    d.write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&saved)))
        .await
        .expect("no video");
    d.close();
    let raw = Connection::open(&path).expect("build v7");
    raw.execute_batch("ALTER TABLE durable_operations DROP COLUMN video_reservation; DELETE FROM durable_schema WHERE version=8;").expect("v7");
    drop(raw);
    let d = open(&path);
    let record = d
        .read(move |r| r.operation(fx.owner, OP))
        .await
        .expect("status")
        .value
        .expect("record retained");
    assert_eq!(record.source.as_deref(), Some(&prior));
    let unexpected = source(&d, fx);
    assert!(matches!(
        d.write(move |tx| tx.accept_with_source(intent(fx, OP), Some(&unexpected)))
            .await,
        Err(Error::Conflict(_))
    ));
}
