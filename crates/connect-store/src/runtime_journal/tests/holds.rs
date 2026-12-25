//! Exercise the shared journal under the real Store and ordered worker.
use super::*;
use connect_durable as d;
use rusqlite::TransactionBehavior::Immediate;
mod offers;
mod replace;
mod unowned;

/// Reopen under the fixture's limits as the owner of a metered journal that
/// records plain rows. The installed journal turns a replacement's finish into
/// a movement fact; these tests measure the hold accounting beneath it.
fn metered(store: Store) -> (Store, std::sync::Arc<d::Durable>) {
    let (path, limits) = (store.path().to_owned(), store.limits.clone());
    drop(store);
    let store = Store::open(&path, limits).unwrap();
    let journal = d::TransitionJournal::new(
        register_runtime_journal_writer,
        |c, k| conversation_id_in(c, k).map_err(|_| d::Error::Storage),
        |c, rows| append_runtime_journal_in(c, rows).map_err(|_| d::Error::Storage),
        RuntimeJournalEntry::bound_bytes,
    );
    let writer = std::sync::Arc::new(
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
        .unwrap(),
    );
    store.own_connector_journal(writer.clone()).unwrap();
    (store, writer)
}

fn count(store: &Store) -> u64 {
    crate::session_control::ending::budget::durable_usage(store).0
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
    let (store, db) = metered(store);
    assert!(fits_one(&store));
    let unit = store.runtime_journal_unit().unwrap();
    let reply = db
        .write(move |tx| {
            tx.append_transition_journal(&[entry("rt-hold", &owner, &cid)])?;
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
    let (store, db) = metered(store);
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
    store = store.reopened_for_test();
    let mut c = store.connection_for_local_mutation().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    let (rows, permit) = store
        .authority_writer_boundary
        .capture_journal_retention(&store, &tx, 1, 1)
        .unwrap();
    assert_eq!(rows.len(), 1);
    tx.execute("DELETE FROM journal WHERE sequence=?1", [rows[0]])
        .unwrap();
    crate::events::order::pruned(&tx, 1, rows[0]).unwrap();
    drop(permit);
    assert!(crate::conversations::capacity(&tx, 1, 0, &store).unwrap());
    tx.rollback().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    assert!(!crate::conversations::capacity(&tx, 1, 0, &store).unwrap());
}

#[test]
fn each_store_commit_preempts_the_ordered_writer_before_store_guard_release() {
    let (_dir, mut store, owner, _, cid) = fixture();
    let before = count(&store);
    store.limits.journal_events = before + 4;
    let (store, db) = metered(store);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ordered = |id| {
        let row = entry(id, &owner, &cid);
        runtime.block_on(db.write(move |tx| tx.append_transition_journal(&[row])))
    };

    ordered("rt-ordered-1").unwrap();
    // Keep the original Store unit open. The ordered worker uses an
    // independent connection and can acquire the writer lock immediately
    // after either COMMIT, before deferred notifications are dispatched.
    let mut c = store.connection_for_local_mutation().unwrap();
    let mut commit = |id| {
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        assert!(crate::conversations::capacity(&tx, 1, 0, &store).unwrap());
        assert_eq!(
            append_runtime_journal_in(&tx, &[entry(id, &owner, &cid)]).unwrap(),
            1
        );
        tx.commit().unwrap();
    };
    commit("rt-store-1");
    ordered("rt-ordered-2").unwrap();
    commit("rt-store-2");
    assert!(matches!(ordered("rt-over"), Err(d::Error::Busy)));
    drop(c);
    assert_eq!(count(&store), before + 4);
    assert!(!fits_one(&store));
}
