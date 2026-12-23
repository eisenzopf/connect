//! A database held by another connection is not a disk fault. The writer says
//! so, because only that holder's release can change the answer.
mod common;
use common::*;
use connect_durable::*;
use std::time::Duration;

#[tokio::test]
async fn a_held_database_is_contended_runs_nothing_and_succeeds_after_the_release() {
    let file = db("contended");
    let writer = Durable::open(
        &file,
        Config {
            busy_timeout: Duration::from_millis(50),
            ..metered()
        },
    )
    .unwrap();
    let other = rusqlite::Connection::open(&file).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = ran.clone();
    let refused = writer
        .write(move |tx| {
            seen.store(true, std::sync::atomic::Ordering::SeqCst);
            tx.provision_tenant("held")
        })
        .await;
    assert!(
        matches!(refused, Err(Error::Contended)),
        "{:?}",
        refused.err()
    );
    assert!(!ran.load(std::sync::atomic::Ordering::SeqCst));
    // A pinned result reports the same reason.
    let pinned = writer
        .write_published(|run| run(), |tx| tx.provision_tenant("held"))
        .await;
    assert!(matches!(pinned, Err(Error::Contended)));

    // A rollback writes nothing, so no commit would have announced it.
    other.execute_batch("ROLLBACK").unwrap();
    writer
        .write(|tx| tx.provision_tenant("held"))
        .await
        .expect("the writer is usable after the release");
    writer.close();
}
