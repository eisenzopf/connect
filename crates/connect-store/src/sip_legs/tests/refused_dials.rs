//! A dial or an end decided against from the server's own state leaves no
//! record. An end that waits on an unknown outcome stays recorded.
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use crate::operations::refusals;

const GOOD: &str = "sip:other@127.0.0.1:5099";

fn rows(store: &Store) -> i64 {
    let c = store.connection().unwrap();
    c.query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
        r.get(0)
    })
    .unwrap()
}
fn remembered(store: &Store, key: &str, id: &str) -> bool {
    let who = store.revalidate(key).unwrap().identity_id;
    let c = store.connection().unwrap();
    crate::sip_legs::saved(&c, &who, id).unwrap().is_some()
}
fn dial(f: &Fixture, id: &str, session: &str, destination: &str) -> Operation {
    Operation::SipDial {
        request_id: id.into(),
        conversation_id: f.cid.clone(),
        session_id: session.into(),
        destination: destination.into(),
    }
}
/// Refused with `code` and nothing of it kept, twice while the reason holds.
fn refused(store: &Store, key: &str, op: &Operation, code: &str) {
    let before = rows(store);
    for _ in 0..2 {
        assert_eq!(store.execute(key, op).unwrap_err().code, code);
        assert_eq!(rows(store), before, "{code} appended");
        assert!(
            !remembered(store, key, op.request_id().unwrap()),
            "{code} remembered"
        );
    }
}
/// Admitted once, and from then on the same answer without another row.
fn admitted_once(store: &Store, key: &str, op: &Operation) -> Outcome {
    let before = rows(store);
    let first = store.execute(key, op).unwrap();
    let after = rows(store);
    assert!(after > before);
    assert!(remembered(store, key, op.request_id().unwrap()));
    assert_eq!(store.execute(key, op).unwrap(), first);
    assert_eq!(rows(store), after);
    first
}

#[test]
fn a_dial_refused_for_its_caller_leaves_its_id_free() {
    let f = Fixture::new();
    let leg = f.invoke();
    // Only the person who started the call may dial out of it.
    refused(
        &f.store,
        &f.peer,
        &dial(&f, "mine", "accepted", GOOD),
        "forbidden",
    );
    // Had the refusal been kept, other inputs under its ID would conflict.
    admitted_once(&f.store, &f.peer, &f.end(&leg.id, "mine"));
}

#[test]
fn a_dial_refused_for_its_destination_leaves_its_id_free() {
    let f = Fixture::new();
    let wrong = dial(&f, "where", "accepted", "http://not-a-phone");
    refused(&f.store, &f.caller, &wrong, "invalid-request");
    admitted_once(&f.store, &f.caller, &dial(&f, "where", "accepted", GOOD));
}

#[test]
fn a_dial_refused_for_a_call_with_video_leaves_no_record() {
    let f = Fixture::new();
    let peer = f.store.revalidate(&f.peer).unwrap().identity_id;
    f.store
        .sip_session_fixture(&f.caller, &peer, &f.cid, "accepted", true)
        .unwrap();
    let request = dial(&f, "seen", "accepted", GOOD);
    refused(&f.store, &f.caller, &request, "unsupported-media-profile");
}

#[test]
fn a_dial_refused_for_room_is_decided_afresh_under_its_id() {
    let mut f = Fixture::new();
    let limit = f.store.limits.operation_receipts;
    // As many legs as the installation may hold, with receipts still free.
    for i in 0..3 {
        let held = dial(&f, &format!("held-{i}"), "accepted", GOOD);
        f.store.execute(&f.caller, &held).unwrap();
    }
    f.store.limits.operation_receipts = 3;
    let request = dial(&f, "full", "accepted", GOOD);
    refused(&f.store, &f.caller, &request, "capacity-exceeded");
    f.store.limits.operation_receipts = limit;
    admitted_once(&f.store, &f.caller, &request);
}

#[test]
fn a_dial_refused_by_a_closed_conversation_leaves_its_id_free() {
    let f = Fixture::new();
    let leg = f.invoke();
    crate::membership::journal::close_for_test(&f.store.connection().unwrap(), &f.cid);
    let late = dial(&f, "late", "accepted", GOOD);
    refused(&f.store, &f.caller, &late, "conversation-closed");
    // Ending a leg stays possible after the close.
    admitted_once(&f.store, &f.caller, &f.end(&leg.id, "late"));
}

#[test]
fn an_end_that_waits_on_an_unknown_outcome_stays_recorded() {
    let f = Fixture::new();
    let (copy, leg) = copied(&f);
    let end = f.end(&leg.id, "end");
    let before = rows(&copy);
    assert_eq!(
        copy.execute(&f.caller, &end).unwrap_err().code,
        "provider-uncertain"
    );
    assert_eq!(rows(&copy), before + 1);
    assert!(remembered(&copy, &f.caller, "end"));
    assert_eq!(
        copy.execute(&f.caller, &end).unwrap_err().code,
        "provider-uncertain"
    );
    assert_eq!(rows(&copy), before + 1);
}

#[test]
fn a_refused_release_is_still_not_recorded() {
    let f = Fixture::new();
    let leg = f.invoke();
    // Nothing was copied, so there is no hold to end.
    let op = release(&f, &leg.id, "let-go");
    let before = rows(&f.store);
    let answer = f.store.execute(&f.caller, &op).unwrap_err().code;
    assert_ne!(answer, "storage-unavailable");
    assert_eq!(rows(&f.store), before);
    assert!(!remembered(&f.store, &f.caller, "let-go"));
}

#[test]
fn refused_dials_leave_the_journal_as_it_was() {
    let f = Fixture::new();
    let before = rows(&f.store);
    for i in 0..40 {
        let by_peer = dial(&f, &format!("peer-{i}"), "accepted", GOOD);
        refused(&f.store, &f.peer, &by_peer, "forbidden");
        let wrong = dial(&f, &format!("wrong-{i}"), "accepted", "http://not-a-phone");
        refused(&f.store, &f.caller, &wrong, "invalid-request");
    }
    assert_eq!(rows(&f.store), before);
    let store = f.store.reopened_for_test();
    assert_eq!(rows(&store), before);
}

#[test]
fn a_journal_that_holds_recorded_refusals_still_opens_and_answers_them() {
    let f = Fixture::new();
    let before = rows(&f.store);
    let wrong = dial(&f, "old-wrong", "accepted", "http://not-a-phone");
    let by_peer = dial(&f, "old-peer", "accepted", GOOD);
    refusals::record_for_test(true);
    let saved = [
        f.store.execute(&f.caller, &wrong).unwrap_err().code,
        f.store.execute(&f.peer, &by_peer).unwrap_err().code,
    ];
    refusals::record_for_test(false);
    assert_eq!(saved, ["invalid-request", "forbidden"]);
    assert_eq!(rows(&f.store), before + 2);
    let Fixture {
        _dir,
        store,
        caller,
        peer,
        ..
    } = f;
    let store = store.reopened_for_test();
    assert_eq!(rows(&store), before + 2);
    assert_eq!(
        store.execute(&caller, &wrong).unwrap_err().code,
        "invalid-request"
    );
    assert_eq!(
        store.execute(&peer, &by_peer).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(rows(&store), before + 2);
}

/// What an accepted dial ran before refused dials stopped being recorded.
const ACCEPTED_DIAL_STATEMENTS: u64 = 3;

#[test]
fn an_accepted_dial_runs_what_it_did_and_a_refused_one_writes_nothing() {
    let _exclusive = exclusive_unit_test();
    let f = Fixture::new();
    let pilot = PilotRun::start();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let count = |key: &str, op: &Operation| {
        let before = thread_snapshot();
        let answer = f.store.execute(key, op);
        (thread_snapshot().since(before), answer.is_ok())
    };
    let wrong = |id: &str| dial(&f, id, "accepted", "http://not-a-phone");
    let (now, _) = count(&f.caller, &wrong("counted"));
    refusals::record_for_test(true);
    let (then, _) = count(&f.caller, &wrong("counted-as-recorded"));
    refusals::record_for_test(false);
    let (accepted, ok) = count(&f.caller, &f.dial);
    println!("refused dial: {now:?}; when it was recorded: {then:?}; accepted dial: {accepted:?}");
    assert!(ok);
    assert_eq!(now.dml, 0, "{now:?}");
    assert!(now.statements < then.statements, "{now:?} {then:?}");
    assert_eq!(accepted.statements, ACCEPTED_DIAL_STATEMENTS);
}
