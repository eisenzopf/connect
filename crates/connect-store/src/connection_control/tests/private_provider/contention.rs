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

/// Refuses `reserve` while another reader holds the conversation, then checks
/// that the release of exactly that reader wakes the caller.
async fn wakes_on_release<T>(
    f: &Fixture,
    context: &PrivateProviderContext,
    mut reserve: impl FnMut(crate::PrivateProviderRead) -> crate::Result<T>,
) -> T {
    let read = unbusy(|| f.store.try_private_provider_read(context));
    let conversation =
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let held = f.store.try_acquire_authority(&[conversation]).unwrap();
    let (refused, mut wake) = Store::contended_attempt(|| reserve(read));
    assert_eq!(refused.err().unwrap().code, "authority-busy");
    assert!(wake.blocked(), "the caller has no release to wait for");
    {
        let mut waiting = std::pin::pin!(wake.released());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let answer = std::future::Future::poll(waiting.as_mut(), &mut cx);
        assert!(answer.is_pending(), "nothing was released yet");
    }
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(5), wake.released())
        .await
        .expect("the holder's release wakes the caller");
    let mut read = Some(unbusy(|| f.store.try_private_provider_read(context)));
    unbusy(|| {
        let read = read
            .take()
            .map_or_else(|| f.store.try_private_provider_read(context), Ok)?;
        reserve(read)
    })
}

#[tokio::test]
async fn a_busy_conversation_delays_the_creation_and_the_export_until_its_release() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let attempt = wakes_on_release(&f, &context, |read| {
        f.store
            .begin_private_provider_context(context.clone(), read)
    })
    .await;
    let receipt = attempt.created("contended-provider".into()).unwrap();
    unbusy(|| f.store.record_private_provider_created(&receipt));
    wakes_on_release(&f, &context, |read| {
        f.store.begin_private_provider_export(context.clone(), read)
    })
    .await;
}

/// Runs `work` beside two readers whose holds always overlap, as media
/// refreshes and status reads of a busy call do. The conversation is never
/// free unless a writer waits.
fn beside_overlapping_readers<T>(f: &Fixture, work: impl FnOnce() -> T) -> T {
    let stop = std::sync::atomic::AtomicBool::new(false);
    let started = std::sync::Barrier::new(3);
    let hold = std::time::Duration::from_millis(40);
    std::thread::scope(|threads| {
        for offset in [hold / 2, hold] {
            let (stop, started) = (&stop, &started);
            threads.spawn(move || {
                let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read)
                    .unwrap();
                let first = f.store.try_acquire_authority(std::slice::from_ref(&scope));
                started.wait();
                std::thread::sleep(offset);
                drop(first.unwrap());
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Ok(held) = f.store.try_acquire_authority(std::slice::from_ref(&scope)) {
                        std::thread::sleep(hold);
                        drop(held);
                    }
                }
            });
        }
        started.wait();
        let result = work();
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        result
    })
}

#[test]
fn readers_that_keep_overlapping_do_not_end_the_creation() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    beside_overlapping_readers(&f, || {
        f.store
            .begin_private_provider_context(context.clone(), read)
    })
    .unwrap();
}

#[test]
fn readers_that_keep_overlapping_do_not_delay_the_record_of_an_outcome() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let attempt = f
        .store
        .begin_private_provider_context(context.clone(), read)
        .unwrap();
    let receipt = attempt.created("contended-provider".into()).unwrap();
    beside_overlapping_readers(&f, || f.store.record_private_provider_created(&receipt)).unwrap();
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let export = f
        .store
        .begin_private_provider_export(context.clone(), read)
        .unwrap();
    beside_overlapping_readers(&f, || f.store.private_provider_export_uncertain(&export)).unwrap();
}
