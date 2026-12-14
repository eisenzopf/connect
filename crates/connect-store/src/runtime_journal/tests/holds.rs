//! Exercise the shared journal under the real Store and ordered worker.
use super::*;
use connect_durable as d;
use rusqlite::TransactionBehavior::Immediate;
mod offers;

fn writer(store: &Store) -> d::Durable {
    let journal = d::TransitionJournal::new(
        register_runtime_journal_writer,
        |c, k| conversation_id_in(c, k).map_err(|_| d::Error::Storage),
        |c, rows| append_runtime_journal_in(c, rows).map_err(|_| d::Error::Storage),
        RuntimeJournalEntry::bound_bytes,
    );
    d::Durable::open(
        store.path(),
        d::Config {
            installation_id: [4; 16],
            id_secret: [3; 32],
            meter: true,
            transition_journal: Some(store.session_capacity(journal).unwrap()),
            ..Default::default()
        },
    )
    .unwrap()
}

fn count(store: &Store) -> u64 {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events)",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn fits_one(store: &Store) -> bool {
    let mut c = store.connection_for_local_mutation().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    let fits = crate::conversations::capacity(&tx, 1, 0, store).unwrap();
    tx.commit().unwrap();
    fits
}

#[tokio::test]
async fn committed_append_counts_before_the_receiver_drops_its_unit() {
    let (_dir, mut store, owner, _, cid) = fixture();
    store.limits.journal_events = count(&store) + 1;
    let db = writer(&store);
    assert!(fits_one(&store));
    let mut unit = store.runtime_journal_unit(0).unwrap();
    let reply = db
        .write(move |tx| {
            tx.append_transition_journal(&[entry("rt-hold", &owner, &cid)])?;
            unit.appended(1);
            Ok(unit)
        })
        .await
        .unwrap();
    assert_eq!(count(&store), store.limits.journal_events);
    assert!(
        !fits_one(&store),
        "a delayed reply cannot hide a committed event"
    );
    drop(reply);
    assert!(!fits_one(&store));
}

#[tokio::test]
async fn ordinary_appends_observe_a_store_commit_and_rollback_without_overbooking() {
    let (_dir, mut store, owner, _, cid) = fixture();
    store.limits.journal_events = count(&store) + 3;
    let db = writer(&store);
    let first = entry("rt-first", &owner, &cid);
    db.write(move |tx| tx.append_transition_journal(&[first]))
        .await
        .unwrap();
    let retry = entry("rt-retry", &owner, &cid);
    let result = db
        .write(move |tx| {
            tx.append_transition_journal(&[retry])?;
            Err::<(), _>(d::Error::Invalid("roll back this savepoint"))
        })
        .await;
    assert!(matches!(result, Err(d::Error::Invalid(_))));
    assert!(fits_one(&store));
    // Keep a warm writer bound across the following Store mutation.
    let retry = entry("rt-retry", &owner, &cid);
    db.write(move |tx| tx.append_transition_journal(&[retry]))
        .await
        .unwrap();
    store
        .append_runtime_journal(&[entry("rt-store", &owner, &cid)])
        .unwrap();
    assert_eq!(
        store
            .append_runtime_journal(&[entry("rt-store", &owner, &cid)])
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .append_runtime_journal(&[entry("rt-store-over", &owner, &cid)])
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let last = entry("rt-over", &owner, &cid);
    let result = db
        .write(move |tx| tx.append_transition_journal(&[last]))
        .await;
    assert!(
        matches!(result, Err(d::Error::Busy)),
        "Store used the last row"
    );
    assert_eq!(count(&store), store.limits.journal_events);
}

#[test]
fn rolled_back_retention_never_publishes_a_lower_journal_count() {
    let (_dir, mut store, owner, _, cid) = fixture();
    {
        let mut c = store.connection_for_local_mutation().unwrap();
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        let source = entry("rt-aged", &owner, &cid);
        let mut old = source.journal_row().unwrap();
        old.observed_at = Some(1);
        append_new(&tx, &[old]).unwrap();
        tx.commit().unwrap();
    }
    store.limits.journal_events = count(&store);
    let mut c = store.connection_for_local_mutation().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    let (rows, permit) = store
        .authority_writer_boundary
        .capture_journal_retention(&store, &tx, 1, 1)
        .unwrap();
    assert_eq!(rows.len(), 1);
    tx.execute("DELETE FROM journal WHERE sequence=?1", [rows[0]])
        .unwrap();
    drop(permit);
    assert!(crate::conversations::capacity(&tx, 1, 0, &store).unwrap());
    tx.rollback().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    assert!(!crate::conversations::capacity(&tx, 1, 0, &store).unwrap());
}
