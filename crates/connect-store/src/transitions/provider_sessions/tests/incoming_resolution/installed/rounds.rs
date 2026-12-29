//! One round reads to the present, the cursor stays a lag behind, and a
//! round that imports nothing saves nothing.
use super::*;
use connect_connector_api::InboundVoiceReceipt;

const HOUR: i64 = 3_600_000;

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
fn cursors(f: &Mounted) -> (i64, i64) {
    f.store
        .provider_voice_route_cursors_for_test(&f.routes[0].id)
        .unwrap()
}
fn quiet(f: &Mounted, ms: i64) {
    for route in &f.routes {
        f.store
            .rewind_provider_voice_route_for_test(&route.id, ms)
            .unwrap();
    }
}
fn round(f: &Mounted, receipts: Vec<InboundVoiceReceipt>) -> ProviderVoiceImport {
    f.store
        .record_provider_voice_scan(&f.scan(0).capture(receipts).unwrap())
        .unwrap()
}
/// A call the provider created at `at`. A call's creation time never changes,
/// so a test fixes it once and tells the same call again from it.
fn call(at: i64, id: &str) -> InboundVoiceReceipt {
    incoming_receipt(at, id, "in-progress")
}
fn ended(at: i64, id: &str) -> InboundVoiceReceipt {
    incoming_receipt(at, id, "ended")
}

#[test]
fn twelve_quiet_hours_then_one_round_is_one_read_to_the_present_and_no_saved_fact() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    quiet(&f, 12 * HOUR);
    let (start, saved) = cursors(&f);
    assert_eq!(start, saved);
    let before = f.counts();
    let asked = now_ms();
    let scan = f.scan(0);
    let query = scan.query().unwrap();
    assert_eq!(query.scanned_until, start);
    assert!(
        query.scan_until >= asked,
        "the one read reaches the present"
    );
    let result = f
        .store
        .record_provider_voice_scan(&scan.capture(vec![]).unwrap())
        .unwrap();
    assert!(result.present);
    assert_eq!(f.counts(), before, "an empty round saves nothing");
    let (cursor, saved) = cursors(&f);
    assert_eq!(saved, start, "the saved cursor did not move");
    assert_eq!(cursor, result.scanned_until);
    assert!(cursor >= asked - PROVIDER_VOICE_LAG_MS);
    assert!(cursor <= now_ms() - PROVIDER_VOICE_LAG_MS);
    // The next round goes on from the cursor in memory.
    assert_eq!(f.scan(0).query().unwrap().scanned_until, cursor);
}

#[test]
fn a_call_after_a_quiet_time_is_imported_by_one_round_and_the_cursor_is_saved_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let attempts = f.host();
    quiet(&f, 12 * HOUR);
    let at = crate::now() - 2;
    let result = round(&f, vec![call(at, RESOURCE)]);
    assert_eq!(result.imported, 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    let (cursor, saved) = cursors(&f);
    assert_eq!(cursor, saved, "the import's group carries the cursor");
    assert!(cursor <= now_ms() - PROVIDER_VOICE_LAG_MS);
    assert!(
        cursor < at * 1000,
        "the cursor stays behind a call this young"
    );
}

#[test]
fn a_call_the_provider_lists_late_stays_inside_every_read_until_the_lag_has_passed() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let attempts = f.host();
    // Fixed times on the Store's clock. The route was configured at `start`.
    let start = crate::now();
    let created = start + 600;
    let clock = crate::test_clock::Clock::at(created + 1);
    // One second after the provider created the call its list does not show
    // it yet: the round of the call's first callback finds nothing.
    let before = f.counts();
    assert_eq!(round(&f, vec![]).imported, 0);
    assert_eq!(f.counts(), before);
    // The adapter reads forward from the query's start. The call is found
    // later only if that start has not passed the call's creation.
    let lag = PROVIDER_VOICE_LAG_MS / 1000;
    let next_read_from = |f: &Mounted| f.scan(0).query().unwrap().scanned_until;
    assert_eq!(next_read_from(&f), (created + 1 - lag) * 1000);
    assert!(
        next_read_from(&f) < created * 1000,
        "the cursor passed the call"
    );
    // Further empty rounds inside the lag still leave the call ahead.
    for later in [5, 30, lag] {
        clock.set(created + later);
        assert_eq!(round(&f, vec![]).imported, 0);
        assert!(next_read_from(&f) <= created * 1000, "after {later} s");
    }
    assert_eq!(f.counts(), before, "none of these rounds saved anything");
    // Now the list shows it. The round reads from before the call and
    // imports it once.
    let query = f.scan(0).query().unwrap();
    assert!(query.scanned_until <= created * 1000 && created * 1000 <= query.scan_until);
    assert_eq!(round(&f, vec![call(created, RESOURCE)]).imported, 1);
    let committed = f.counts();
    assert_eq!(round(&f, vec![call(created, RESOURCE)]).imported, 0);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(f.counts(), committed, "seen again, saved nothing");
    // The other side of the constant: once the lag has passed, the cursor
    // moves beyond the call's creation.
    clock.set(created + lag + 1);
    round(&f, vec![]);
    assert_eq!(next_read_from(&f), (created + 1) * 1000);
}

#[test]
fn rounds_over_the_same_imported_held_and_ignored_receipts_save_nothing_after_the_first() {
    let dir = tempfile::tempdir().unwrap();
    // Two routes for the same caller: every call of that caller is held.
    let held = Mounted::new(&dir.path().join("held.sqlite3"), 2);
    quiet(&held, 10 * 60_000);
    let at = crate::now() - 3;
    let receipts = || {
        let mut unknown = call(at, "unknown-caller-resource");
        unknown.call.caller = "+15555550999".into();
        vec![call(at, RESOURCE), unknown]
    };
    assert_eq!(round(&held, receipts()).imported, 0);
    assert_eq!(held.contacts().len(), 1);
    let first = held.counts();
    let position = cursors(&held);
    for _ in 0..3 {
        assert_eq!(round(&held, receipts()).imported, 0);
        assert_eq!(held.counts(), first);
    }
    assert_eq!(held.contacts().len(), 1);
    assert_eq!(cursors(&held).1, position.1);

    let routed = Mounted::new(&dir.path().join("routed.sqlite3"), 1);
    let attempts = routed.host();
    quiet(&routed, 10 * 60_000);
    assert_eq!(round(&routed, receipts()).imported, 1);
    let first = routed.counts();
    for _ in 0..3 {
        let again = round(&routed, receipts());
        assert_eq!((again.imported, again.calls.len()), (0, 1));
        assert_eq!(routed.counts(), first);
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[test]
fn an_answer_of_three_hundred_calls_is_recorded_whole_and_none_twice() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let attempts = f.host();
    quiet(&f, 10 * 60_000);
    let at = crate::now() - 40;
    // Finished calls hold no active slot; ten of them a second.
    let receipts = || -> Vec<_> {
        (0..300)
            .map(|i| ended(at + i / 10, &format!("burst-resource-{i:03}")))
            .collect()
    };
    let (start, _) = cursors(&f);
    let result = round(&f, receipts());
    assert_eq!(result.imported, 300);
    assert_eq!(result.calls.len(), 300);
    assert_eq!(attempts.load(Ordering::SeqCst), 300);
    let (cursor, saved) = cursors(&f);
    assert!(cursor > start && cursor == saved);
    let committed = f.counts();
    let again = round(&f, receipts());
    assert_eq!(again.imported, 0);
    assert_eq!(attempts.load(Ordering::SeqCst), 300);
    assert_eq!(f.counts(), committed);
}

#[test]
fn a_group_that_fails_leaves_the_cursor_behind_every_call_of_the_answer() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let attempts = f.host();
    quiet(&f, 10 * 60_000);
    let (start, saved) = cursors(&f);
    let at = crate::now() - 40;
    let mut receipts: Vec<_> = (0..300)
        .map(|i| ended(at + i / 10, &format!("burst-resource-{i:03}")))
        .collect();
    // The same call told twice with different content, in the third group.
    let mut crossed = ended(at + 29, "burst-resource-299");
    crossed.call.control_url = Some("https://fixture.vapi.ai/contradiction/control".into());
    receipts.push(crossed);
    let error = f
        .store
        .record_provider_voice_scan(&f.scan(0).capture(receipts).unwrap())
        .unwrap_err();
    assert_eq!(error.code, "conflict");
    assert_eq!(attempts.load(Ordering::SeqCst), 256, "two groups stand");
    assert_eq!(cursors(&f), (start, saved), "the cursor did not move");
}

#[test]
fn an_answer_over_the_budget_of_one_round_is_refused_before_anything_is_saved() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let receipts = (0..16_385)
        .map(|i| call(crate::now(), &format!("resource-{i}")))
        .collect();
    assert_eq!(
        f.scan(0).capture(receipts).err().unwrap().code,
        "capacity-exceeded"
    );
}

#[test]
fn a_shortened_read_moves_the_cursor_by_its_span_and_says_the_round_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    quiet(&f, 10 * 60_000);
    let (start, _) = cursors(&f);
    let reach = ProviderVoiceReach {
        span_ms: 120_000,
        look_back: false,
    };
    let scan = f
        .store
        .begin_provider_voice_scan_within(&f.worker, &f.routes[0], &manifest(), reach)
        .unwrap();
    assert_eq!(scan.query().unwrap().scan_until, start + 120_000);
    let result = f
        .store
        .record_provider_voice_scan(&scan.capture(vec![]).unwrap())
        .unwrap();
    assert!(!result.present);
    assert_eq!(cursors(&f).0, start + 120_000);
    assert!(f
        .store
        .begin_provider_voice_scan_within(
            &f.worker,
            &f.routes[0],
            &manifest(),
            ProviderVoiceReach {
                span_ms: 999,
                look_back: false
            }
        )
        .is_err());
}

#[test]
fn the_operators_round_reads_a_stated_span_before_the_saved_cursor_and_never_before_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    // A long quiet time: this empty round saves its cursor.
    quiet(&f, PROVIDER_VOICE_SAVE_SPAN_MS + 2 * HOUR);
    round(&f, vec![]);
    quiet(&f, 2 * HOUR);
    round(&f, vec![]);
    let (cursor, saved) = cursors(&f);
    assert!(cursor > saved);
    let operator = |f: &Mounted| {
        f.store
            .begin_provider_voice_scan_within(
                &f.worker,
                &f.routes[0],
                &manifest(),
                ProviderVoiceReach::OPERATOR,
            )
            .unwrap()
            .query()
            .unwrap()
    };
    assert_eq!(f.scan(0).query().unwrap().scanned_until, cursor);
    let query = operator(&f);
    assert_eq!(query.scanned_until, saved - PROVIDER_VOICE_LOOK_BACK_MS);
    assert!(query.scan_until >= cursor);
    // A young route: the look-back stops at its configuration time.
    let young = Mounted::new(&dir.path().join("young.sqlite3"), 1);
    let query = operator(&young);
    assert_eq!(query.scanned_until, query.since * 1000);
}

#[test]
fn an_empty_round_saves_the_cursor_once_it_is_a_stated_span_ahead_of_the_saved_one() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    quiet(&f, PROVIDER_VOICE_SAVE_SPAN_MS - HOUR);
    let before = f.counts();
    round(&f, vec![]);
    assert_eq!(f.counts(), before, "inside the span nothing is saved");
    let (memory, saved) = cursors(&f);
    assert!(memory > saved);
    quiet(&f, 2 * HOUR);
    let before = f.counts();
    round(&f, vec![]);
    f.appended(&before, 1, 0);
    let (memory, saved) = cursors(&f);
    assert_eq!(memory, saved);
    let before = f.counts();
    round(&f, vec![]);
    assert_eq!(f.counts(), before);
}

#[test]
fn a_restart_drops_the_unsaved_cursor_and_a_saved_cursor_far_ahead_replays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let f = Mounted::new(&path, 1);
    let (start, _) = cursors(&f);
    // Half an hour passes on the Store's clock; the credentials last an hour.
    let later = crate::test_clock::Clock::at(crate::now() + 1800);
    let before = f.counts();
    round(&f, vec![]);
    assert_eq!(f.counts(), before);
    let (memory, saved) = cursors(&f);
    assert_eq!(saved, start);
    assert_eq!(memory, crate::now() * 1000 - PROVIDER_VOICE_LAG_MS);
    let f = f.reopen(&path);
    assert_eq!(cursors(&f), (start, start), "the unsaved cursor is gone");
    // The same span is read again and a call in it is imported once.
    let attempts = f.host();
    let at = crate::now() - 600;
    assert_eq!(round(&f, vec![call(at, RESOURCE)]).imported, 1);
    let (memory, saved) = cursors(&f);
    assert_eq!(memory, saved);
    assert!(
        saved - start > 60_000,
        "further than the old limit of a read"
    );
    let f = f.reopen(&path);
    assert_eq!(cursors(&f), (saved, saved));
    f.host();
    assert_eq!(round(&f, vec![call(at, RESOURCE)]).imported, 0);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    drop(later);
}

thread_local! {
    static TRACED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}
// Only the first words of a statement, never bound values.
fn traced(text: &str) {
    let words = text
        .split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ");
    TRACED.with(|t| t.borrow_mut().push(words.to_ascii_uppercase()));
}

#[test]
fn a_round_without_a_call_reads_only_and_opens_no_write_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let _attempts = f.host();
    f.trace_all(traced);
    let statements = || TRACED.with(|t| std::mem::take(&mut *t.borrow_mut()));
    // The round of a callback that finds no call: at once, after two quiet
    // hours, and again.
    for quiet_ms in [0, 2 * HOUR, 0] {
        if quiet_ms > 0 {
            quiet(&f, quiet_ms);
        }
        let (before, saved) = cursors(&f);
        statements();
        assert_eq!(round(&f, vec![]).imported, 0);
        let seen = statements();
        assert!(!seen.is_empty(), "the trace does not work");
        for statement in &seen {
            assert!(statement.starts_with("SELECT "), "{seen:?}");
        }
        // The cursor moved in memory when there was anything to move to.
        let (after, still) = cursors(&f);
        assert!(after >= before && still == saved);
        assert!(quiet_ms == 0 || after > before);
    }
    // A cursor that must be saved is saved in one write transaction.
    quiet(&f, PROVIDER_VOICE_SAVE_SPAN_MS + 2 * HOUR);
    statements();
    round(&f, vec![]);
    let seen = statements();
    assert_eq!(seen.iter().filter(|s| *s == "BEGIN IMMEDIATE").count(), 1);
    assert_eq!(seen.iter().filter(|s| s.starts_with("INSERT ")).count(), 1);
    let (cursor, saved) = cursors(&f);
    assert_eq!(cursor, saved);
    // And the round after it reads only again.
    round(&f, vec![]);
    assert!(statements().iter().all(|s| s.starts_with("SELECT ")));
}
