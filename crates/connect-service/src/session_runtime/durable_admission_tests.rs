//! Drop the acceptance acknowledgement after a real committed INSERT and
//! before installing its handle. Only that job can confirm it in process.
use super::*;

#[test]
fn withdrawn_intent_rolls_back_and_a_lost_ack_keeps_the_original_without_rechecking() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let f = fixture();
    let original = record("guarded-move", DIGEST);
    let active = Arc::new(AtomicBool::new(true));
    let checks = Arc::new(AtomicUsize::new(0));
    let ticket = || {
        let active = active.clone();
        let checks = checks.clone();
        Reservation::guarded(move || {
            checks.fetch_add(1, Ordering::AcqRel);
            active.load(Ordering::Acquire)
        })
    };
    let first = ticket();
    active.store(false, Ordering::Release);
    assert_eq!(
        f.sink.reserve(&original, &first),
        Err(DurableError::Refused)
    );
    assert_eq!(checks.load(Ordering::Acquire), 1);
    assert!(f.sink.stored(&original.key).unwrap().is_none());
    assert!(f.sink.lock().is_empty());

    // Only a fresh admission can claim the name after proven rollback.
    active.store(true, Ordering::Release);
    let issued = ticket();
    assert!(f
        .sink
        .issue_reservation(&original, &issued)
        .unwrap()
        .is_none());
    active.store(false, Ordering::Release);
    let row = f.sink.stored(&original.key).unwrap().unwrap();
    assert_eq!(
        f.sink.reserve(&original, &ticket()),
        Ok(Accept::Replay(row.clone()))
    );
    assert_eq!(
        f.sink.reserve(&original, &issued),
        Ok(Accept::New(row.accepted.clone()))
    );
    assert_eq!(checks.load(Ordering::Acquire), 2);
    f.sink
        .finish(&row.accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
}

#[test]
fn one_lost_accept_ack_is_confirmed_without_a_second_insert_or_another_executor() {
    let f = fixture();
    confirm_lost_accept(&f, record("ack-lost", DIGEST));
}

#[test]
fn a_lost_telephone_admission_receipt_keeps_the_same_journal_original() {
    let f = fixture();
    confirm_lost_accept(&f, telephone_record("phone-ack-lost"));
}

fn confirm_lost_accept(f: &Fixture, mut original: AcceptRecord) {
    original.expires_at = Some(1_999_999_999_000);
    let ticket = Reservation::default();
    let before = f.sink.spent();
    assert!(f
        .sink
        .issue_reservation(&original, &ticket)
        .unwrap()
        .is_none());
    let after_insert = f.sink.spent();
    assert_eq!(after_insert.data_statements() - before.data_statements(), 1);
    let row = f.sink.stored(&original.key).unwrap().unwrap();
    assert_eq!(row.state, DurableState::Accepted);
    assert!(f.sink.lock().is_empty());
    assert_eq!(
        f.sink.finish(&row.accepted, &Finish::Cancelled, &[]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(f.sink.accept(&original), Ok(Accept::Replay(row.clone())));
    for change_digest in [true, false] {
        let mut changed = original.clone();
        if change_digest {
            changed.digest = OTHER.into();
        } else {
            changed.authority.as_mut().unwrap().actor_epoch += 1;
        }
        assert_eq!(f.sink.reserve(&changed, &ticket), Ok(Accept::Conflict));
        assert!(f.sink.lock().is_empty());
    }
    let before_confirmation = f.sink.spent();
    let accepted = f.sink.reserve(&original, &ticket).unwrap();
    assert_eq!(accepted, Accept::New(row.accepted.clone()));
    let confirmed = f.sink.spent();
    // The writer already published the committed movement to its Rust
    // ledger. Confirmation may neither re-insert nor query SQLite.
    assert_eq!(confirmed, before_confirmation);
    assert_eq!(
        f.sink.reserve(&original, &ticket),
        Ok(Accept::Replay(row.clone()))
    );
    let done = f
        .sink
        .finish(&row.accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(done.state, DurableState::Cancelled);
    assert_eq!(done.accepted, row.accepted);
    assert_eq!(f.sink.reserve(&original, &ticket), Ok(Accept::Replay(done)));
    assert!(f.sink.lock().is_empty());
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn restart_owns_a_lost_ack_without_reusing_the_previous_process_handle() {
    use crate::session_runtime::{durable_open::test_config, replace_recovery::recover_unfinished};
    let f = fixture();
    let original = record("unanswered", DIGEST);
    let stale = Reservation::default();
    assert!(f
        .sink
        .issue_reservation(&original, &stale)
        .unwrap()
        .is_none());
    let first = f.sink.stored(&original.key).unwrap().unwrap();
    drop(f.sink);
    drop(f.journal);
    f.world.release_view();
    Arc::try_unwrap(f.durable).ok().unwrap().close();

    let db = Arc::new(
        durable::Durable::open(&f.dir.path().join("state.sqlite"), test_config(2)).unwrap(),
    );
    let world = f.world.reopen();
    world.install_history(&db, &f._runtime);
    let journal = Arc::new(TestJournal::new(world.store.clone()));
    let recovered = f
        ._runtime
        .block_on(recover_unfinished(
            &db,
            journal.clone(),
            chrono::Utc::now().timestamp_millis() as u64,
        ))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    let sink = DurableBinding::new(db, journal, f._runtime.handle().clone());
    assert_eq!(sink.reserve(&original, &stale), Err(DurableError::NotOpen));
    let interrupted = sink.stored(&original.key).unwrap().unwrap();
    assert_eq!(interrupted.accepted, first.accepted);
    assert_eq!(interrupted.outcome, Some(Finish::Interrupted));
    assert_eq!(world.operation_events(&f.start).len(), 1);
    let Accept::New(retried) = sink.accept(&original).unwrap() else {
        panic!("current re-admission")
    };
    assert_eq!(retried.record_id, first.accepted.record_id);
    assert!(retried.accepted_revision > first.accepted.accepted_revision);
    assert_eq!(sink.reserve(&original, &stale), Err(DurableError::NotOpen));
    assert_eq!(
        sink.finish(&first.accepted, &Finish::Cancelled, &[]),
        Err(DurableError::NotOpen)
    );
    sink.finish(&retried, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(world.operation_events(&f.start).len(), 2);
}

#[test]
fn retired_replacement_returns_gone_without_readmitting_or_losing_conflict() {
    use crate::session_runtime::{replace::ReplaceRefusal, replace_submit::refusal};
    let f = fixture();
    let request = record("retired-replacement", DIGEST);
    let Accept::New(accepted) = f.sink.accept(&request).unwrap() else {
        panic!("expected a new operation")
    };
    f.sink
        .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    f._runtime.block_on(f.durable.close_period()).unwrap();
    let report = f
        ._runtime
        .block_on(f.durable.purge_operations(i64::MAX, 16))
        .unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(f.sink.accept(&request), Err(DurableError::Gone));
    assert_eq!(refusal(ReplaceRefusal::Gone).code, "gone");
    let changed = record("retired-replacement", OTHER);
    assert_eq!(f.sink.accept(&changed), Ok(Accept::Conflict));
    assert_eq!(f.durable.counters().live_operations, 0);
    assert!(f.sink.lock().is_empty());
}
