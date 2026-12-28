//! A membership command decided against leaves no record. Nothing is appended
//! for it, and its operation ID is free to be decided afresh. An accepted
//! decision keeps its one result.
use super::removal_tests::{Fixture, ADMIN, CREATOR, GUEST, MEMBER};
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use connect_protocol::provisioning::IdentityKind;

const WEEK: i64 = 604_800;

fn rows(f: &Fixture) -> i64 {
    let c = f.store.connection().unwrap();
    c.query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
        r.get(0)
    })
    .unwrap()
}
/// What the installation remembers under one of the creator's operation IDs.
fn remembered(f: &Fixture, id: &str) -> bool {
    let c = f.store.connection().unwrap();
    journal::saved(&c, &f.who[CREATOR], id).unwrap().is_some()
}
fn send(f: &Fixture, request: &MembershipRequest) -> Result<MembershipOutcome> {
    f.store
        .execute_membership(&f.keys[CREATOR], request.clone())
}
fn add(f: &Fixture, role: &str) -> MembershipAction {
    MembershipAction::Add {
        identity_id: f.who[ADMIN].clone(),
        kind: IdentityKind::Human,
        role: role.into(),
    }
}
fn invite(f: &Fixture, lifetime: i64) -> MembershipAction {
    MembershipAction::Invite {
        identity_id: f.who[ADMIN].clone(),
        kind: IdentityKind::Human,
        role: "participant".into(),
        expires_at: now() + lifetime,
    }
}
fn ahead(f: &Fixture, id: &str) -> MembershipRequest {
    let mut request = f.request(id, add(f, "participant"));
    request.expected_revision += 1;
    request
}
fn save_as_old_builds(f: &Fixture, on: bool) {
    let c = f.store.connection().unwrap();
    journal::index(&c).unwrap().save_refusals_for_test(on);
}
/// Refused with `code`, and nothing of it kept. While the reason holds, the
/// same ID gets the same answer, decided again each time.
fn refused(f: &Fixture, request: &MembershipRequest, code: &str) {
    let before = rows(f);
    for _ in 0..2 {
        assert_eq!(send(f, request).unwrap_err().code, code);
        assert_eq!(rows(f), before, "{code} appended");
        assert!(!remembered(f, &request.operation_id), "{code} remembered");
    }
}
/// Admitted once, and from then on the same answer without another row.
fn admitted_once(f: &Fixture, request: &MembershipRequest) -> MembershipOutcome {
    let before = rows(f);
    let first = send(f, request).unwrap();
    let after = rows(f);
    assert!(after > before);
    assert!(remembered(f, &request.operation_id));
    assert_eq!(send(f, request).unwrap(), first);
    assert_eq!(rows(f), after);
    first
}

#[test]
fn a_command_refused_for_its_revision_is_decided_afresh_under_its_id() {
    let f = Fixture::new();
    let request = ahead(&f, "early");
    refused(&f, &request, "conflict");
    // Another change brings the conversation to the revision it named.
    f.remove(CREATOR, GUEST, "advance").unwrap();
    admitted_once(&f, &request);
}

#[test]
fn a_command_refused_for_room_is_decided_afresh_under_its_id() {
    let mut f = Fixture::new();
    f.store.limits.participants = 4;
    let request = f.request("full", add(&f, "participant"));
    refused(&f, &request, "capacity-exceeded");
    f.store.limits.participants = 5;
    let MembershipOutcome::Participant { participant, .. } = admitted_once(&f, &request) else {
        panic!("participant")
    };
    assert!(participant.active);
}

#[test]
fn a_command_refused_for_its_form_leaves_its_id_free() {
    let f = Fixture::new();
    refused(
        &f,
        &f.request("lifetime", invite(&f, WEEK + 600)),
        "invalid-request",
    );
    // Had the refusal been kept, other inputs under its ID would conflict.
    admitted_once(&f, &f.request("lifetime", invite(&f, 600)));
}

#[test]
fn a_command_refused_by_a_closed_conversation_leaves_its_id_free() {
    let f = Fixture::new();
    journal::close_for_test(&f.store.connection().unwrap(), &f.cid);
    refused(
        &f,
        &f.request("late", add(&f, "participant")),
        "conversation-closed",
    );
    // Leaving stays possible after the close.
    admitted_once(&f, &f.request("late", MembershipAction::Leave {}));
}

#[test]
fn an_accepted_decision_keeps_its_one_result_under_its_id() {
    let f = Fixture::new();
    let request = f.request("kept", add(&f, "participant"));
    let first = admitted_once(&f, &request);
    let after = rows(&f);
    let other = MembershipRequest {
        change: add(&f, "guest"),
        ..request.clone()
    };
    assert_eq!(send(&f, &other).unwrap_err().code, "conflict");
    assert_eq!(rows(&f), after);
    let f = f.reopen();
    assert_eq!(send(&f, &request).unwrap(), first);
    assert_eq!(send(&f, &other).unwrap_err().code, "conflict");
    assert_eq!(rows(&f), after);
}

/// `n` commands of each kind a conversation that is open can refuse.
fn refuse_each(f: &Fixture, round: &str, n: usize) {
    for i in 0..n {
        refused(f, &ahead(f, &format!("{round}-early-{i}")), "conflict");
        refused(
            f,
            &f.request(&format!("{round}-form-{i}"), invite(f, WEEK + 600)),
            "invalid-request",
        );
        refused(
            f,
            &f.request(&format!("{round}-full-{i}"), add(f, "participant")),
            "capacity-exceeded",
        );
    }
}

#[test]
fn refused_commands_leave_the_journal_as_it_was_below_its_limit_and_at_it() {
    let mut f = Fixture::new();
    f.store.limits.participants = 4;
    let before = rows(&f);
    refuse_each(&f, "below", 40);

    // The journal is full: a change the conversation allows has no room.
    f.store.limits.journal_events =
        crate::session_control::ending::budget::durable_usage(&f.store).0;
    let mut f = f.reopen();
    let role = MembershipAction::UpdateRole {
        participant_id: f.participant(GUEST),
        role: "participant".into(),
    };
    refused(&f, &f.request("no-room", role), "capacity-exceeded");
    // Each refusal still gives its own reason, and none is written past the limit.
    refuse_each(&f, "at", 40);
    journal::close_for_test(&f.store.connection().unwrap(), &f.cid);
    for i in 0..40 {
        refused(
            &f,
            &f.request(&format!("late-{i}"), add(&f, "participant")),
            "conversation-closed",
        );
    }
    assert_eq!(rows(&f), before);
    f.store.limits.participants = 5;
    let f = f.reopen();
    assert_eq!(rows(&f), before);
}

#[test]
fn a_journal_that_holds_saved_refusals_still_opens_and_answers_them() {
    let mut f = Fixture::new();
    f.store.limits.participants = 4;
    let before = rows(&f);
    save_as_old_builds(&f, true);
    let old = [
        (ahead(&f, "old-early"), "conflict"),
        (
            f.request("old-form", invite(&f, WEEK + 600)),
            "invalid-request",
        ),
        (
            f.request("old-full", add(&f, "participant")),
            "capacity-exceeded",
        ),
    ];
    for (request, code) in &old {
        assert_eq!(send(&f, request).unwrap_err().code, *code);
        assert!(remembered(&f, &request.operation_id));
    }
    journal::close_for_test(&f.store.connection().unwrap(), &f.cid);
    let late = f.request("old-late", add(&f, "participant"));
    assert_eq!(send(&f, &late).unwrap_err().code, "conversation-closed");
    assert_eq!(rows(&f), before + 4);

    // A restart reads all four. The close above was the fixture's alone, so
    // the conversation is open again, with room, and only what the journal
    // holds can refuse these IDs now.
    f.store.limits.participants = 5;
    let f = f.reopen();
    for (request, code) in old.iter().chain([&(late, "conversation-closed")]) {
        assert_eq!(send(&f, request).unwrap_err().code, *code);
    }
    assert_eq!(rows(&f), before + 4);
    // The same commands under new IDs are decided as they stand today.
    refused(&f, &ahead(&f, "new-early"), "conflict");
    admitted_once(&f, &f.request("new-full", add(&f, "participant")));
}

#[test]
fn a_caller_without_the_right_learns_nothing_of_the_conversation() {
    let f = Fixture::new();
    let before = rows(&f);
    // The creator would be told `conflict`. A member who may not add is
    // told only that, whatever the conversation's state.
    for request in [
        ahead(&f, "not-mine"),
        f.request("not-mine-now", add(&f, "participant")),
    ] {
        let answer = f.store.execute_membership(&f.keys[MEMBER], request);
        assert_eq!(answer.unwrap_err().code, "forbidden");
    }
    assert_eq!(rows(&f), before);
    let admin = f.store.revalidate(&f.keys[ADMIN]).unwrap();
    f.store.revoke(&admin, &f.keys[CREATOR]).unwrap();
    let before = rows(&f);
    let answer = send(&f, &ahead(&f, "revoked")).unwrap_err().code;
    assert!(
        matches!(answer.as_str(), "unauthorized" | "forbidden"),
        "{answer}"
    );
    assert_eq!(rows(&f), before);
}

#[test]
fn a_refused_command_beside_an_accepted_one_under_the_same_id_keeps_nothing() {
    let f = Fixture::new();
    let guest = f.participant(GUEST);
    // What one accepted role change alone appends.
    let role = |name: &str| MembershipAction::UpdateRole {
        participant_id: guest.clone(),
        role: name.into(),
    };
    let before = rows(&f);
    send(&f, &f.request("alone", role("observer"))).unwrap();
    let one = rows(&f) - before;
    for round in 0..12 {
        let id = format!("pair-{round}");
        let before = rows(&f);
        let good = f.request(&id, role(["participant", "observer"][round % 2]));
        let bad = f.request(&id, invite(&f, WEEK + 600));
        let (refusal, accepted) = std::thread::scope(|scope| {
            let bad = scope.spawn(|| send(&f, &bad));
            let good = scope.spawn(|| send(&f, &good));
            (bad.join().unwrap(), good.join().unwrap())
        });
        let accepted = accepted.unwrap();
        // Decided first, it is refused for its form. Decided second, the ID
        // already has the accepted command's inputs.
        let code = refusal.unwrap_err().code;
        assert!(
            matches!(code.as_str(), "invalid-request" | "conflict"),
            "{code}"
        );
        assert_eq!(rows(&f), before + one);
        assert_eq!(send(&f, &good).unwrap(), accepted);
        assert_eq!(send(&f, &bad).unwrap_err().code, "conflict");
        assert_eq!(rows(&f), before + one);
    }
}

#[test]
fn a_refused_command_runs_fewer_statements_than_when_it_was_saved_and_writes_none() {
    let _exclusive = exclusive_unit_test();
    let mut f = Fixture::new();
    f.store.limits.participants = 4;
    let pilot = PilotRun::start();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let count = |id: &str| {
        let request = f.request(id, add(&f, "participant"));
        let before = thread_snapshot();
        assert_eq!(send(&f, &request).unwrap_err().code, "capacity-exceeded");
        thread_snapshot().since(before)
    };
    let now = count("counted");
    save_as_old_builds(&f, true);
    let then = count("counted-as-saved");
    println!("refused command: {now:?}; when it was saved: {then:?}");
    assert_eq!(now.dml, 0, "{now:?}");
    assert!(now.statements < then.statements, "{now:?} {then:?}");
}
