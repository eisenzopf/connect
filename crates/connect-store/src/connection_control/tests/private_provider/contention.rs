//! A busy lock or the turn of a second delays private provider setup. Neither
//! one may end it.
use super::*;

/// Moves this thread's clock on by one second at the first statement, as if
/// that second ended while the check was reading.
fn next_second(_: &str) {
    thread_local! { static MOVED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
    if !MOVED.replace(true) {
        std::mem::forget(crate::test_clock::Clock::at(crate::now() + 1));
    }
}

/// Runs the delivered context's check while the clock moves on once, with the
/// context credential valid for `lifetime` seconds from the start.
fn check_across_a_second(lifetime: i64) -> crate::Result<Option<i64>> {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let start = crate::now();
    let _clock = crate::test_clock::Clock::at(start);
    let key = f
        .store
        .issue(&owner.identity_id, owner.scope.clone(), start + lifetime)
        .unwrap()
        .id;
    let context = f
        .store
        .prepare_private_provider_context(read(&f, &sources, &candidate, &origin), &key, &endpoint)
        .unwrap();
    delivered(&f, &context);
    established(&f, &sources, &candidate, &origin);
    let mut c = f.store.connection().unwrap();
    let pair = crate::transitions::private_execution::links::applied_lifetime(
        &c,
        origin.record_id(),
        false,
    )
    .unwrap()
    .unwrap();
    c.trace(Some(next_second));
    let answer = crate::private_provider::ready_until(
        &c,
        &f.store,
        origin.record_id(),
        &pair.selection,
        &pair.audience,
    );
    c.trace(None);
    assert_eq!(crate::now(), start + 1, "the second ended during the check");
    answer
}

#[test]
fn a_second_that_ends_during_the_check_does_not_refuse_a_valid_context() {
    assert!(check_across_a_second(600).unwrap().is_some());
}

#[test]
fn a_permission_that_runs_out_during_the_check_is_refused() {
    // Refused either as a missing permission or as an expired credential.
    let answer = check_across_a_second(1);
    assert!(!matches!(answer, Ok(Some(_))), "{answer:?}");
}
