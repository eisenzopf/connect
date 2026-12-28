#![allow(clippy::unwrap_used)]
//! A call start or end decided against from the server's own state leaves no
//! record. An end that waits on an unknown outcome stays recorded.
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use crate::operations::refusals;
use crate::{Scope as Rights, VoiceRoute};
use connect_protocol::{
    conversations::CreateRequest, transitions::CopiedCallRelease, Limits, Outcome,
};

const LISTED: &str = "+15555550101";
const UNLISTED: &str = "+15555550199";

struct Fixture {
    dir: tempfile::TempDir,
    store: Store,
    _writer: Arc<connect_durable::Durable>,
    /// A member with ordinary rights.
    key: String,
    cid: String,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("a.sqlite3"), Limits::default())
                .unwrap();
        let operator = store.create_identity("operator").unwrap().id;
        let bot = store.create_identity("bot").unwrap().id;
        let member = store.create_identity("member").unwrap().id;
        let issue = |who: &str, rights| store.issue(who, rights, crate::now() + 600).unwrap().id;
        let admin = issue(&operator, Rights::operator());
        let key = issue(&member, Rights::collaboration(vec!["*".into()]));
        let Outcome::Conversation(room) = store
            .execute(
                &admin,
                &Operation::Create {
                    request_id: "room".into(),
                    request: CreateRequest::persistent(vec![bot.clone(), member]),
                },
            )
            .unwrap()
        else {
            panic!("a Conversation")
        };
        let id = "12345678-1234-1234-1234-123456789012";
        let route = VoiceRoute {
            id: "voice".into(),
            conversation_id: room.id.clone(),
            identity_id: bot,
            assistant_id: id.into(),
            phone_number_id: id.into(),
            destinations: vec![LISTED.into()],
            enabled: true,
        };
        let writer = store.telephone_fixture().unwrap();
        store.configure_voice_route(&admin, &route).unwrap();
        Self {
            dir,
            store,
            _writer: writer,
            key,
            cid: room.id,
        }
    }
    fn start(&self, id: &str, destination: &str) -> Operation {
        Operation::CallStart {
            request_id: id.into(),
            conversation_id: self.cid.clone(),
            route_id: "voice".into(),
            destination: destination.into(),
        }
    }
    fn end(&self, id: &str, call: &str) -> Operation {
        Operation::CallEnd {
            request_id: id.into(),
            conversation_id: self.cid.clone(),
            call_id: call.into(),
        }
    }
    fn call(&self, id: &str) -> Call {
        let Outcome::Call(call) = self
            .store
            .execute(&self.key, &self.start(id, LISTED))
            .unwrap()
        else {
            panic!("a call")
        };
        call
    }
}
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
    saved(&c, &who, id).unwrap().is_some()
}
/// Refused with `code` and nothing of it kept, twice while the reason holds.
fn refused(f: &Fixture, op: &Operation, code: &str) {
    let before = rows(&f.store);
    for _ in 0..2 {
        assert_eq!(f.store.execute(&f.key, op).unwrap_err().code, code);
        assert_eq!(rows(&f.store), before, "{code} appended");
        assert!(
            !remembered(&f.store, &f.key, op.request_id().unwrap()),
            "{code} remembered"
        );
    }
}
/// Admitted once, and from then on the same answer without another row.
fn admitted_once(f: &Fixture, op: &Operation) -> Outcome {
    let before = rows(&f.store);
    let first = f.store.execute(&f.key, op).unwrap();
    let after = rows(&f.store);
    assert!(after > before);
    assert!(remembered(&f.store, &f.key, op.request_id().unwrap()));
    assert_eq!(f.store.execute(&f.key, op).unwrap(), first);
    assert_eq!(rows(&f.store), after);
    first
}

#[test]
fn a_call_refused_for_its_number_leaves_its_id_free() {
    let f = Fixture::new();
    refused(&f, &f.start("where", UNLISTED), "forbidden");
    // Had the refusal been kept, other inputs under its ID would conflict.
    admitted_once(&f, &f.start("where", LISTED));
}

#[test]
fn a_call_refused_for_room_is_decided_afresh_under_its_id() {
    let mut f = Fixture::new();
    let limit = f.store.limits.operation_receipts;
    // As many calls as the installation may hold, with receipts still free.
    for i in 0..3 {
        f.call(&format!("held-{i}"));
    }
    f.store.limits.operation_receipts = 3;
    let request = f.start("full", LISTED);
    refused(&f, &request, "capacity-exceeded");
    f.store.limits.operation_receipts = limit;
    admitted_once(&f, &request);
}

#[test]
fn a_call_refused_by_a_closed_conversation_leaves_its_id_free() {
    let f = Fixture::new();
    let call = f.call("first");
    crate::membership::journal::close_for_test(&f.store.connection().unwrap(), &f.cid);
    refused(&f, &f.start("late", LISTED), "conversation-closed");
    // Ending a call stays possible after the close.
    admitted_once(&f, &f.end("late", &call.id));
}

#[test]
fn an_end_that_waits_on_an_unknown_outcome_stays_recorded() {
    let f = Fixture::new();
    let call = f.call("dial");
    f.store.claim_voice_job().unwrap().unwrap();
    // A copy of the installation cannot know what became of the dial.
    let path = f.dir.path().join("copy.sqlite3");
    f.store.backup(&path).unwrap();
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = copy.telephone_fixture().unwrap();
    copy.recover_voice_calls().unwrap();
    let end = f.end("end", &call.id);
    let before = rows(&copy);
    for _ in 0..2 {
        assert_eq!(
            copy.execute(&f.key, &end).unwrap_err().code,
            "provider-uncertain"
        );
        assert_eq!(rows(&copy), before + 1);
        assert!(remembered(&copy, &f.key, "end"));
    }
}

#[test]
fn a_refused_release_is_still_not_recorded() {
    let f = Fixture::new();
    let call = f.call("dial");
    // Nothing was copied, so there is no hold to end.
    let op = Operation::CallRelease {
        request_id: "let-go".into(),
        conversation_id: f.cid.clone(),
        call_id: call.id,
        release: CopiedCallRelease {
            attestation: "The old machine is switched off".into(),
            original_stopped: true,
            call_over: true,
            accepted_by_unknown: false,
            without_ring_limit: false,
        },
    };
    let before = rows(&f.store);
    let answer = f.store.execute(&f.key, &op).unwrap_err().code;
    assert_ne!(answer, "storage-unavailable");
    assert_eq!(rows(&f.store), before);
    assert!(!remembered(&f.store, &f.key, "let-go"));
}

#[test]
fn refused_calls_leave_the_journal_as_it_was_below_its_limit_and_at_it() {
    let mut f = Fixture::new();
    let before = rows(&f.store);
    for i in 0..40 {
        refused(&f, &f.start(&format!("below-{i}"), UNLISTED), "forbidden");
    }
    // The journal is full: a call the route allows has no room.
    f.store.limits.journal_events =
        crate::session_control::ending::budget::durable_usage(&f.store).0;
    let Fixture {
        dir,
        store,
        _writer,
        key,
        cid,
    } = f;
    drop(_writer);
    let store = store.reopened_for_test();
    let _writer = store.telephone_fixture().unwrap();
    let f = Fixture {
        dir,
        store,
        _writer,
        key,
        cid,
    };
    refused(&f, &f.start("no-room", LISTED), "capacity-exceeded");
    for i in 0..40 {
        refused(&f, &f.start(&format!("at-{i}"), UNLISTED), "forbidden");
    }
    assert_eq!(rows(&f.store), before);
}

#[test]
fn a_journal_that_holds_recorded_refusals_still_opens_and_answers_them() {
    let f = Fixture::new();
    let before = rows(&f.store);
    let old = f.start("old", UNLISTED);
    refusals::record_for_test(true);
    let answer = f.store.execute(&f.key, &old).unwrap_err().code;
    refusals::record_for_test(false);
    assert_eq!(answer, "forbidden");
    assert_eq!(rows(&f.store), before + 1);
    let Fixture {
        dir: _dir,
        store,
        _writer,
        key,
        ..
    } = f;
    drop(_writer);
    let store = store.reopened_for_test();
    let _writer = store.telephone_fixture().unwrap();
    assert_eq!(store.execute(&key, &old).unwrap_err().code, "forbidden");
    assert_eq!(rows(&store), before + 1);
}

/// What an accepted call start ran before refused ones stopped being recorded.
const ACCEPTED_START_STATEMENTS: u64 = 4;

#[test]
fn an_accepted_call_runs_what_it_did_and_a_refused_one_writes_nothing() {
    let _exclusive = exclusive_unit_test();
    let f = Fixture::new();
    let pilot = PilotRun::start();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let count = |op: &Operation| {
        let before = thread_snapshot();
        let answer = f.store.execute(&f.key, op);
        (thread_snapshot().since(before), answer.is_ok())
    };
    let (now, _) = count(&f.start("counted", UNLISTED));
    refusals::record_for_test(true);
    let (then, _) = count(&f.start("counted-as-recorded", UNLISTED));
    refusals::record_for_test(false);
    let (accepted, ok) = count(&f.start("accepted", LISTED));
    println!("refused call: {now:?}; when it was recorded: {then:?}; accepted call: {accepted:?}");
    assert!(ok);
    assert_eq!(now.dml, 0, "{now:?}");
    assert!(now.statements < then.statements, "{now:?} {then:?}");
    assert_eq!(accepted.statements, ACCEPTED_START_STATEMENTS);
}
