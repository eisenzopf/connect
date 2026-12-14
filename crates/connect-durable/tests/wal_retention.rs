//! A backfilled WAL can be logically short while its old allocation stays
//! at a burst's full high-water mark. Exercise both in a real shared file.
mod common;
use common::*;
use connect_durable::*;

#[tokio::test]
async fn a_large_committed_burst_is_readable_after_the_next_reset_trims_idle_wal_bytes() {
    let path = db("wal-reset");
    let wal_bytes = || {
        std::fs::metadata(format!("{}-wal", path.display()))
            .expect("read the WAL size")
            .len()
    };
    let config = Config {
        checkpoint_every: 10,
        ..metered()
    };
    let durable = Durable::open(&path, config).expect("open worker");
    let fx = fixture(&durable).await;
    let bytes = 1024 * 1024;
    durable
        .write(move |tx| {
            let recipients = [member(fx)];
            let body = vec![23; bytes];
            let mut row = event(fx, EventKind::ConnectionReplaced, None, &recipients);
            row.body = Some(&body);
            tx.append(&row)
        })
        .await
        .expect("commit burst");
    let peak = wal_bytes();
    assert!(peak > bytes as u64);
    assert_eq!(durable.checkpoint_requests(), 0);
    // Force a completed passive backfill with no concurrent writes. The
    // next commit can reset the log, independently of thread scheduling.
    let side = rusqlite::Connection::open(&path).expect("open checkpoint observer");
    let frames = || {
        side.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .expect("perform idle backfill")
    };
    let before = frames();
    assert_eq!(before.0, 0);
    assert_eq!(before.1, before.2);
    durable
        .write(move |tx| {
            tx.append(&event(
                fx,
                EventKind::ConnectionReplaced,
                None,
                &[member(fx)],
            ))
        })
        .await
        .expect("commit small event");
    let after = frames();
    assert_eq!(after.0, 0);
    assert!(
        after.1 > 0 && after.1 < before.1,
        "WAL did not reset {before:?} {after:?}"
    );
    let idle = wal_bytes();
    eprintln!("peak={peak}, retained={idle}, frames {before:?} -> {after:?}");
    assert!(
        idle <= 10 * 64 * 1024,
        "idle allocation is still {idle} bytes"
    );
    drop(side);
    durable.close();
    let reopened = open(&path);
    let entries = reopened
        .read(move |r| r.journal_after(fx.owner, &[fx.conversation], 0, 2))
        .await
        .expect("read both durable deliveries")
        .value;
    assert_eq!(entries.len(), 2);
    assert_eq!(
        entries[0].body.as_deref(),
        Some(vec![23u8; bytes].as_slice())
    );
    assert_eq!(entries[1].seq, entries[0].seq + 1);
}
