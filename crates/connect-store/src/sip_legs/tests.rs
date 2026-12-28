#![allow(clippy::unwrap_used)]
use super::{
    journal::{Change, Command, Mutation},
    *,
};
use crate::{append_budget::measure, Scope};
use connect_protocol::transitions::CallCustody;
use connect_protocol::{conversations::CreateRequest, Limits, Operation, Outcome};

mod refused_dials;

struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    caller: String,
    peer: String,
    cid: String,
    dial: Operation,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("sip.sqlite3"), Limits::default())
                .unwrap();
        assert!(store.has_session_journal());
        crate::identity::test_installation(store.path());
        let create = |name| {
            let identity = store.create_identity(name).unwrap().id;
            let key = store
                .issue(&identity, Scope::operator(), crate::now() + 1200)
                .unwrap()
                .id;
            (identity, key)
        };
        let (_, caller) = create("caller");
        let (peer_id, peer) = create("peer");
        let Outcome::Conversation(room) = store
            .execute(
                &caller,
                &Operation::Create {
                    request_id: "room".into(),
                    request: CreateRequest::persistent(vec![peer_id.clone()]),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        store
            .sip_session_fixture(&caller, &peer_id, &room.id, "accepted", false)
            .unwrap();
        let dial = Operation::SipDial {
            request_id: "dial".into(),
            conversation_id: room.id.clone(),
            session_id: "accepted".into(),
            destination: "sip:private-name@127.0.0.1:5099".into(),
        };
        Self {
            _dir: dir,
            store,
            caller,
            peer,
            cid: room.id,
            dial,
        }
    }
    fn invoke(&self) -> SipLeg {
        let Outcome::SipLeg(leg) = self.store.execute(&self.caller, &self.dial).unwrap() else {
            panic!()
        };
        leg
    }
    /// The running server lost sight of a dial that it sent.
    fn report_uncertain(&self, job: &SipLegJob) {
        self.store.prepare_sip_leg(job, "wire").unwrap();
        assert!(self.store.sip_dispatch_allowed(job).unwrap());
        self.store
            .finish_sip_leg_job(job, "uncertain", None)
            .unwrap();
    }
    fn end(&self, id: &str, request: &str) -> Operation {
        Operation::SipEnd {
            request_id: request.into(),
            conversation_id: self.cid.clone(),
            sip_leg_id: id.into(),
        }
    }
    fn status(&self, id: &str) -> SipLeg {
        let Outcome::SipLeg(leg) = self
            .store
            .execute(
                &self.caller,
                &Operation::SipStatus {
                    conversation_id: self.cid.clone(),
                    sip_leg_id: id.to_owned(),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        leg
    }
}
#[test]
fn mounted_sip_append_budget_and_exact_end_generation() {
    let f = Fixture::new();
    let s = &f.store;
    let leg = measure(s, "sip.dial", (1, 0), || f.invoke());
    assert_eq!(measure(s, "sip.dial.replay", (0, 0), || f.invoke()), leg);
    assert_eq!(measure(s, "sip.status", (0, 0), || f.status(&leg.id)), leg);
    let start = measure(s, "sip.claim.start", (1, 0), || {
        s.claim_sip_leg_job().unwrap().unwrap()
    });
    let mut crossed = start.clone();
    crossed.credential_id = f.peer.clone();
    assert!(s.prepare_sip_leg(&crossed, "crossed").is_err());
    assert!(!s.sip_dispatch_allowed(&crossed).unwrap());
    measure(s, "sip.prepare", (0, 0), || {
        s.prepare_sip_leg(&start, "wire").unwrap()
    });
    assert!(measure(s, "sip.dispatch", (0, 0), || s
        .sip_dispatch_allowed(&start)
        .unwrap()));
    assert!(!s.sip_dispatch_allowed(&start).unwrap());
    measure(s, "sip.active", (1, 0), || {
        s.finish_sip_leg_job(&start, "active", None).unwrap()
    });
    let first = f.end(&leg.id, "end-first");
    let end = measure(s, "sip.end", (1, 0), || {
        s.execute(&f.caller, &first).unwrap()
    });
    assert_eq!(
        measure(s, "sip.end.replay", (0, 0), || s
            .execute(&f.caller, &first)
            .unwrap()),
        end
    );
    let previous = s.claim_sip_leg_job().unwrap().unwrap();
    s.execute(&f.peer, &f.end(&leg.id, "end-second")).unwrap();
    assert!(!s.sip_dispatch_allowed(&previous).unwrap());
    let current = measure(s, "sip.claim.end", (1, 0), || {
        s.claim_sip_leg_job().unwrap().unwrap()
    });
    assert_ne!(previous.end_intent_id, current.end_intent_id);
    assert_eq!(current.credential_id, f.peer);
    assert!(measure(s, "sip.bye", (0, 0), || s
        .sip_dispatch_allowed(&current)
        .unwrap()));
    assert!(!s.sip_dispatch_allowed(&current).unwrap());
    assert_eq!(
        s.execute(&f.caller, &f.end(&leg.id, "end-third"))
            .unwrap_err()
            .code,
        "provider-uncertain"
    );
    measure(s, "sip.ended", (1, 0), || {
        s.finish_sip_leg_job(&current, "ended", Some("local-hangup"))
            .unwrap()
    });
    measure(s, "sip.late", (0, 0), || {
        s.finish_sip_connection("wire", true, "late").unwrap()
    });
    assert_eq!(f.status(&leg.id).state, "ended");
    assert_eq!(f.invoke(), leg);
    let c = s.connection().unwrap();
    let writes: i64 = c.query_row("SELECT (SELECT count(*) FROM main.sip_legs)
        + (SELECT count(*) FROM main.resource_audiences WHERE kind='sip_leg')
        + (SELECT count(*) FROM main.audience_resources WHERE kind='sip_leg')
        + (SELECT count(*) FROM main.operations WHERE operation_id IN ('dial','end-first','end-second','end-third'))
        + (SELECT count(*) FROM main.operation_control_receipts)
        + (SELECT count(*) FROM main.media_end_intents)
        + (SELECT count(*) FROM main.media_start_admissions)",[],|r|r.get(0)).unwrap();
    assert_eq!(writes, 0);
    assert!(!c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM durable_journal_facts WHERE instr(body,'private-name')>0)",
            [],
            |r| r.get::<_, bool>(0)
        )
        .unwrap());
}

#[test]
fn mounted_sip_restart_preserves_original_without_reauthorizing_a_claim() {
    let mut f = Fixture::new();
    let original = f.invoke();
    let job = f.store.claim_sip_leg_job().unwrap().unwrap();
    f.store.prepare_sip_leg(&job, "temporary").unwrap();
    assert!(f.store.sip_dispatch_allowed(&job).unwrap());
    let db = f.store.path().to_owned();
    drop(f.store);
    f.store = Store::open_owned_for_test(&db, Limits::default()).unwrap();
    assert!(f.store.has_session_journal());
    assert!(!f.store.sip_dispatch_allowed(&job).unwrap());
    assert!(f.store.claim_sip_leg_job().unwrap().is_none());
    assert_eq!(
        measure(&f.store, "sip.restart", (1, 0), || f
            .store
            .recover_sip_legs()
            .unwrap()),
        1
    );
    assert_eq!(f.status(&original.id).state, "uncertain");
    assert_eq!(f.invoke(), original);
    assert_eq!(f.store.recover_sip_legs().unwrap(), 0);
    assert!(f.store.claim_sip_leg_job().unwrap().is_none());
}

#[test]
fn mounted_sip_failed_append_cannot_publish_work_and_tampering_stops_replay() {
    let f = Fixture::new();
    let db = f.store.path().to_owned();
    {
        let c = f.store.connection().unwrap();
        c.execute_batch(
            "CREATE TEMP TRIGGER fail_sip BEFORE INSERT ON main.durable_journal_facts
            WHEN NEW.subject_kind=50 BEGIN SELECT RAISE(ABORT,'fixture'); END",
        )
        .unwrap();
    }
    assert!(f.store.execute(&f.caller, &f.dial).is_err());
    assert!(f.store.claim_sip_leg_job().unwrap().is_none());
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER temp.fail_sip")
        .unwrap();
    f.invoke();
    drop(f.store);
    let c = Connection::open(&db).unwrap();
    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET body=zeroblob(length(body)) WHERE subject_kind=50",
            []
        )
        .unwrap(),
        1
    );
    drop(c);
    assert!(
        Store::open_owned_for_test(&db, Limits::default()).is_err(),
        "authenticated recovery must reject the changed call"
    );
}

#[test]
fn mounted_sip_cancellation_is_sticky_and_specific_to_one_start_claim() {
    let mut f = Fixture::new();
    let first = f.invoke();
    let first_job = f.store.claim_sip_leg_job().unwrap().unwrap();
    f.store.prepare_sip_leg(&first_job, "first-wire").unwrap();
    assert!(f.store.sip_dispatch_allowed(&first_job).unwrap());
    let index = f.store.telephone().unwrap().sip.clone();
    let token = |id: &str| {
        index
            .read()
            .unwrap()
            .originating
            .get(id)
            .map(|a| a.cancelled.clone())
    };
    let first_cancel = token(&first.id).unwrap();

    // Use the very same Conversation, Session, destination and issuer.
    let Operation::SipDial { request_id, .. } = &mut f.dial else {
        panic!()
    };
    *request_id = "second-dial".into();
    let second = f.invoke();
    let second_job = f.store.claim_sip_leg_job().unwrap().unwrap();
    f.store.prepare_sip_leg(&second_job, "second-wire").unwrap();
    assert!(f.store.sip_dispatch_allowed(&second_job).unwrap());
    let second_cancel = token(&second.id).unwrap();
    assert!(!first_cancel.is_cancelled());
    f.store
        .execute(&f.caller, &f.end(&second.id, "second-end"))
        .unwrap();
    assert!(second_cancel.is_cancelled());
    assert!(token(&second.id).is_none());
    assert!(!first_cancel.is_cancelled());
    f.store
        .finish_sip_leg_job(&second_job, "cancelled", None)
        .unwrap();
    assert!(!first_cancel.is_cancelled());
    f.store
        .execute(&f.caller, &f.end(&first.id, "first-end"))
        .unwrap();
    assert!(first_cancel.is_cancelled());
    assert!(token(&first.id).is_none());
}

#[test]
fn mounted_sip_late_authoritative_end_resolves_uncertain_start_even_after_restart() {
    for (restart, failed) in [(false, false), (true, false), (true, true)] {
        let mut f = Fixture::new();
        let leg = f.invoke();
        let start = f.store.claim_sip_leg_job().unwrap().unwrap();
        f.store.prepare_sip_leg(&start, "uncertain-wire").unwrap();
        assert!(f.store.sip_dispatch_allowed(&start).unwrap());
        f.store
            .execute(&f.caller, &f.end(&leg.id, "request-end"))
            .unwrap();
        measure(&f.store, "sip.cleanup.uncertain", (1, 0), || {
            f.store
                .finish_sip_leg_job(&start, "uncertain", Some("cleanup-failed"))
                .unwrap()
        });
        if restart {
            let db = f.store.path().to_owned();
            drop(f.store);
            f.store = Store::open_owned_for_test(&db, Limits::default()).unwrap();
            assert!(f.store.has_session_journal());
            assert_eq!(f.store.recover_sip_legs().unwrap(), 0);
        }
        let uncertain = f.status(&leg.id);
        assert_eq!(uncertain.state, "uncertain");
        assert_eq!(uncertain.connection_id.as_deref(), Some("uncertain-wire"));
        assert!(!f.store.sip_dispatch_allowed(&start).unwrap());
        assert!(f.store.claim_sip_leg_job().unwrap().is_none());
        measure(&f.store, "sip.cleanup.non_authoritative", (0, 0), || {
            f.store
                .finish_sip_connection("other-wire", failed, "crossed")
                .unwrap();
            f.store
                .observe_sip_connection_end(
                    "uncertain-wire",
                    SipConnectionEnd::Cancelled,
                    "cleanup",
                )
                .unwrap();
        });
        assert_eq!(f.status(&leg.id), uncertain);
        measure(&f.store, "sip.cleanup.observed", (1, 0), || {
            f.store
                .finish_sip_connection("uncertain-wire", failed, "remote-end")
                .unwrap()
        });
        let terminal = f.status(&leg.id);
        assert_eq!(terminal.state, if failed { "failed" } else { "ended" });
        assert_eq!(terminal.ended_reason.as_deref(), Some("remote-end"));
        measure(&f.store, "sip.cleanup.late", (0, 0), || {
            f.store
                .finish_sip_connection("uncertain-wire", !failed, "duplicate")
                .unwrap()
        });
        assert_eq!(f.status(&leg.id), terminal);
    }
}

impl Store {
    /// Snapshot the exact unclaimed end and its immutable predecessor for
    /// rollback tests without projecting private identities through SQL.
    pub(crate) fn pending_sip_end_for_test(&self, id: &str) -> (String, i64, [u8; 32]) {
        let index = required(&self.connection().unwrap()).unwrap();
        let rows = index.read().unwrap();
        let row = rows.legs.get(id).unwrap();
        assert!(row.ready() && row.leg.end_requested);
        assert!(rows.pending.contains(&(row.order, id.to_owned())));
        assert!(!rows.dispatched.contains_key(id));
        (row.end.as_ref().unwrap().id.clone(), row.order, row.digest)
    }
}

fn restored(f: &Fixture) -> Store {
    let path = f._dir.path().join("copy.sqlite3");
    f.store.backup(&path).unwrap();
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    // The Session is live again here, so only the copy check refuses the dial.
    let peer = copy.revalidate(&f.peer).unwrap().identity_id;
    copy.sip_session_fixture(&f.caller, &peer, &f.cid, "accepted", false)
        .unwrap();
    copy
}
#[test]
fn a_restored_copy_never_dials_a_leg_still_queued_at_the_backup() {
    let f = Fixture::new();
    let leg = f.invoke();
    let copy = restored(&f);
    assert_eq!(
        copy.execute(&f.caller, &f.end(&leg.id, "end-in-copy"))
            .unwrap_err()
            .code,
        "provider-uncertain"
    );
    copy.recover_sip_legs().unwrap();
    assert!(copy.claim_sip_leg_job().unwrap().is_none());
    let index = copy.telephone().unwrap();
    let seen = index.sip.row(&leg.id).unwrap().leg;
    assert_eq!(
        (seen.state.as_str(), seen.ended_reason),
        ("uncertain", None)
    );
    // This copy never sent it, so it holds nothing and a new leg can start.
    assert!(!index.busy(&f.cid).unwrap());
    let mut dial = f.dial.clone();
    if let Operation::SipDial { request_id, .. } = &mut dial {
        *request_id = "dial-in-copy".into();
    }
    let Outcome::SipLeg(next) = copy.execute(&f.caller, &dial).unwrap() else {
        panic!()
    };
    let job = copy.claim_sip_leg_job().unwrap().unwrap();
    assert_eq!((job.action, job.leg.id), (SipLegAction::Start, next.id));
    assert!(index.busy(&f.cid).unwrap());
    assert_eq!(f.store.claim_sip_leg_job().unwrap().unwrap().leg.id, leg.id);
}
#[test]
fn a_restored_copy_holds_a_leg_already_dispatched_at_the_backup() {
    for live in [false, true] {
        let f = Fixture::new();
        let leg = f.invoke();
        let start = f.store.claim_sip_leg_job().unwrap().unwrap();
        if live {
            f.store.prepare_sip_leg(&start, "wire").unwrap();
            assert!(f.store.sip_dispatch_allowed(&start).unwrap());
            f.store.finish_sip_leg_job(&start, "active", None).unwrap();
            f.store.execute(&f.caller, &f.end(&leg.id, "end")).unwrap();
        }
        let copy = restored(&f);
        assert_eq!(copy.recover_sip_legs().unwrap(), 1);
        assert!(copy.claim_sip_leg_job().unwrap().is_none());
        let index = copy.telephone().unwrap();
        assert_eq!(index.sip.row(&leg.id).unwrap().leg.state, "uncertain");
        assert!(index.busy(&f.cid).unwrap());
        assert_eq!(
            copy.execute(&f.caller, &f.end(&leg.id, "end-in-copy"))
                .unwrap_err()
                .code,
            "provider-uncertain"
        );
    }
}
#[test]
fn an_ordinary_reopen_still_dials_an_accepted_leg() {
    let f = Fixture::new();
    let leg = f.invoke();
    let peer = f.store.revalidate(&f.peer).unwrap().identity_id;
    let Fixture {
        _dir: dir,
        store,
        caller,
        cid,
        ..
    } = f;
    let path = store.path().to_owned();
    drop(store);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    store
        .sip_session_fixture(&caller, &peer, &cid, "accepted", false)
        .unwrap();
    store.recover_sip_legs().unwrap();
    assert_eq!(store.claim_sip_leg_job().unwrap().unwrap().leg.id, leg.id);
    drop(dir);
}

fn release(f: &Fixture, leg: &str, request: &str) -> Operation {
    Operation::SipRelease {
        request_id: request.into(),
        conversation_id: f.cid.clone(),
        sip_leg_id: leg.into(),
        release: connect_protocol::transitions::CopiedCallRelease {
            attestation: "The old machine is switched off".into(),
            original_stopped: true,
            call_over: true,
            accepted_by_unknown: false,
            without_ring_limit: false,
        },
    }
}
fn change(
    mut op: Operation,
    f: impl Fn(&mut connect_protocol::transitions::CopiedCallRelease),
) -> Operation {
    let Operation::SipRelease { release, .. } = &mut op else {
        panic!("a release")
    };
    f(release);
    op
}
/// What a status read of the leg shows about its hold.
fn shown(store: &Store, f: &Fixture, id: &str) -> Option<CallCustody> {
    let asked = Operation::SipStatus {
        conversation_id: f.cid.clone(),
        sip_leg_id: id.into(),
    };
    let Outcome::SipLeg(leg) = store.execute(&f.caller, &asked).unwrap() else {
        panic!("a leg")
    };
    leg.custody
}
fn refused(store: &Store, key: &str, op: &Operation) -> String {
    store.execute(key, op).unwrap_err().code
}
/// A leg the original dialled, in a server opened from its backup.
fn copied(f: &Fixture) -> (Store, SipLeg) {
    let leg = f.invoke();
    f.store.claim_sip_leg_job().unwrap().unwrap();
    let copy = restored(f);
    copy.recover_sip_legs().unwrap();
    assert!(copy.telephone().unwrap().busy(&f.cid).unwrap());
    let held = copy.telephone().unwrap().sip.row(&leg.id).unwrap().leg;
    (copy, held)
}

#[test]
fn a_person_releases_a_copied_leg_once_and_it_stays_uncertain_and_released() {
    let f = Fixture::new();
    let (copy, held) = copied(&f);
    let asked = release(&f, &held.id, "release");
    assert_eq!(shown(&f.store, &f, &held.id), None);
    assert_eq!(shown(&copy, &f, &held.id), Some(CallCustody::Held));
    let answer = copy.execute(&f.caller, &asked).unwrap();
    assert_eq!(answer, Outcome::SipLeg(held.clone()));
    assert_eq!(shown(&copy, &f, &held.id), Some(CallCustody::Released));
    let index = copy.telephone().unwrap();
    assert!(!index.busy(&f.cid).unwrap());
    // The same request reads the same answer, another one finds nothing held.
    assert_eq!(copy.execute(&f.caller, &asked).unwrap(), answer);
    let other = release(&f, &held.id, "again");
    assert_eq!(refused(&copy, &f.peer, &other), "conflict");
    assert!(!index.busy(&f.cid).unwrap());
    // The release dials nothing and ends nothing, and gives no right to.
    assert!(copy.claim_sip_leg_job().unwrap().is_none());
    assert_eq!(
        refused(&copy, &f.caller, &f.end(&held.id, "end")),
        "provider-uncertain"
    );
    // The original, still running after all, changes nothing here.
    f.store
        .execute(&f.caller, &f.end(&held.id, "original-end"))
        .unwrap();
    assert!(copy.claim_sip_leg_job().unwrap().is_none());

    let first = copy.path().to_owned();
    let second = f._dir.path().join("second.sqlite3");
    copy.backup(&second).unwrap();
    drop(index);
    drop(copy);
    // Two more starts, then a copy of the copy.
    for path in [&first, &first, &second] {
        let copy = Store::open_owned_for_test(path, Limits::default()).unwrap();
        copy.recover_sip_legs().unwrap();
        let index = copy.telephone().unwrap();
        assert!(!index.busy(&f.cid).unwrap());
        let row = index.sip.row(&held.id).unwrap();
        assert!(row.released);
        assert_eq!(row.leg, held);
        assert_eq!(shown(&copy, &f, &held.id), Some(CallCustody::Released));
        assert!(copy.claim_sip_leg_job().unwrap().is_none());
    }
}

#[test]
fn a_refused_release_of_a_copied_leg_changes_nothing_and_can_be_made_again() {
    let f = Fixture::new();
    let (copy, held) = copied(&f);
    let identity = copy.revalidate(&f.caller).unwrap().identity_id;
    let issue = |identity: &str, operations: &[&str]| {
        let scope = Scope {
            operations: operations.iter().map(|v| (*v).to_owned()).collect(),
            recipients: vec!["*".into()],
        };
        copy.issue(identity, scope, crate::now() + 600).unwrap().id
    };
    let outsider = copy.create_identity("outsider").unwrap().id;
    let asked = release(&f, &held.id, "release");
    for key in [
        issue(&identity, &["sip_end", "sip_status", "operation.observe"]),
        issue(&identity, &["sip_end", "sip_status", "operation.reconcile"]),
        issue(&outsider, &["*"]),
    ] {
        assert_eq!(refused(&copy, &key, &asked), "forbidden");
    }
    for (op, code) in [
        (
            change(asked.clone(), |r| r.original_stopped = false),
            "reconciliation-required",
        ),
        (
            change(asked.clone(), |r| r.accepted_by_unknown = true),
            "invalid-request",
        ),
        (
            change(asked.clone(), |r| r.attestation = String::new()),
            "invalid-request",
        ),
        (release(&f, "no-such-leg", "release"), "forbidden"),
    ] {
        assert_eq!(refused(&copy, &f.caller, &op), code);
    }
    let index = copy.telephone().unwrap();
    assert!(index.busy(&f.cid).unwrap());
    assert!(!index.sip.row(&held.id).unwrap().released);
    // None of them used up the request's name.
    copy.execute(&f.caller, &asked).unwrap();
    assert!(!index.busy(&f.cid).unwrap());
}

#[test]
fn a_server_does_not_release_a_leg_it_accepted_itself() {
    let f = Fixture::new();
    let leg = f.invoke();
    let asked = release(&f, &leg.id, "release");
    assert_eq!(
        refused(&f.store, &f.caller, &asked),
        "reconciliation-required"
    );
    f.store.claim_sip_leg_job().unwrap().unwrap();
    f.store.recover_sip_legs().unwrap();
    let index = f.store.telephone().unwrap();
    assert_eq!(index.sip.row(&leg.id).unwrap().leg.state, "uncertain");
    assert_eq!(
        refused(&f.store, &f.caller, &asked),
        "reconciliation-required"
    );
    assert!(index.busy(&f.cid).unwrap());
}

#[test]
fn a_leg_that_names_no_server_is_released_only_when_the_person_accepts_that() {
    let f = Fixture::new();
    let (copy, held) = copied(&f);
    let index = copy.telephone().unwrap();
    index
        .sip
        .write()
        .unwrap()
        .legs
        .get_mut(&held.id)
        .unwrap()
        .installation_copy = None;
    let asked = release(&f, &held.id, "release");
    assert_eq!(refused(&copy, &f.caller, &asked), "reconciliation-required");
    let explicit = change(asked, |r| r.accepted_by_unknown = true);
    let running = change(explicit.clone(), |r| r.original_stopped = false);
    assert_eq!(
        refused(&copy, &f.caller, &running),
        "reconciliation-required"
    );
    assert!(index.busy(&f.cid).unwrap());
    copy.execute(&f.caller, &explicit).unwrap();
    assert!(!index.busy(&f.cid).unwrap());
}

/// The same check runs for every signed release that is read back.
#[test]
fn a_recorded_release_that_does_not_fit_its_leg_is_refused() {
    let f = Fixture::new();
    let (copy, held) = copied(&f);
    let index = copy.telephone().unwrap();
    let row = index.sip.row(&held.id).unwrap();
    let here = index.sip.read().unwrap().copy.clone();
    let accepted = row.installation_copy.clone().unwrap();
    let peer = row
        .audience
        .iter()
        .find(|m| m.identity == row.scope.actor)
        .map(|m| (m.participant.clone(), m.epoch))
        .unwrap();
    let plan = |decided_by: &str, op: Operation, actor: &str| {
        let mut scope = row.scope.clone();
        scope.actor = actor.into();
        index
            .sip
            .prepare(
                &copy,
                scope,
                held.id.clone(),
                Change::Command(Box::new(Command {
                    op,
                    credential: "cred".into(),
                    digest: "digest".into(),
                    resources: vec![],
                    participant: peer.clone(),
                    task: None,
                    decision: Ok(Mutation::Release {
                        decided_by: crate::copied_calls::Decider {
                            copy: decided_by.into(),
                            taken_over: false,
                        },
                        ended_runtime: false,
                    }),
                })),
            )
            .is_ok()
    };
    let asked = release(&f, &held.id, "release");
    let actor = row.scope.actor.clone();
    assert!(plan(&here, asked.clone(), &actor));
    assert!(!plan(&accepted, asked.clone(), &actor));
    assert!(!plan("", asked.clone(), &actor));
    assert!(!plan(&here, asked.clone(), "someone-else"));
    assert!(!plan(&here, release(&f, "another-leg", "release"), &actor));
    assert!(!plan(
        &here,
        change(asked, |r| r.original_stopped = false),
        &actor
    ));
    assert!(!plan(&here, f.end(&held.id, "end"), &actor));
}

#[test]
fn a_takeover_speaks_for_the_original_until_the_next_restore() {
    let f = Fixture::new();
    let (copy, held) = copied(&f);
    let silent = change(release(&f, &held.id, "release"), |r| {
        r.original_stopped = false
    });
    assert_eq!(
        refused(&copy, &f.caller, &silent),
        "reconciliation-required"
    );
    let first = copy.path().to_owned();
    drop(copy);
    let owner = crate::InstallationOwnership::acquire(&first).unwrap();
    assert!(Store::take_over_provider_account(&owner, &first).unwrap());
    drop(owner);
    let second = f._dir.path().join("second.sqlite3");
    let copy = Store::open_owned_for_test(&first, Limits::default()).unwrap();
    copy.backup(&second).unwrap();

    // A copy made after the takeover needs its own statement or takeover.
    let restored = Store::open_owned_for_test(&second, Limits::default()).unwrap();
    assert_eq!(
        refused(&restored, &f.caller, &silent),
        "reconciliation-required"
    );
    assert!(restored.telephone().unwrap().busy(&f.cid).unwrap());

    // The takeover says nothing about the carrier.
    let running = change(silent.clone(), |r| r.call_over = false);
    assert_eq!(
        refused(&copy, &f.caller, &running),
        "reconciliation-required"
    );
    assert!(copy.telephone().unwrap().busy(&f.cid).unwrap());
    copy.execute(&f.caller, &silent).unwrap();
    assert!(!copy.telephone().unwrap().busy(&f.cid).unwrap());
    // The signed decision names the takeover, so it reads back without one.
    let third = f._dir.path().join("third.sqlite3");
    copy.backup(&third).unwrap();
    let restored = Store::open_owned_for_test(&third, Limits::default()).unwrap();
    assert!(!restored.telephone().unwrap().busy(&f.cid).unwrap());
}

/// What a person says about a leg that this server dialled itself.
fn release_own(f: &Fixture, leg: &str, request: &str) -> Operation {
    change(release(f, leg, request), |r| {
        r.attestation = "The trunk console shows no call".into();
        r.original_stopped = false;
        r.without_ring_limit = true;
    })
}
fn reopen(store: Store) -> Store {
    let path = store.path().to_owned();
    drop(store);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    store.recover_sip_legs().unwrap();
    store
}
fn busy(store: &Store, f: &str) -> bool {
    store.telephone().unwrap().busy(f).unwrap()
}

#[test]
fn a_person_releases_an_own_leg_that_a_crash_left_uncertain() {
    // Seen as uncertain only at the start, or already before the crash.
    for reported in [false, true] {
        let mut f = Fixture::new();
        let dialled = crate::now();
        let leg = {
            let _clock = crate::test_clock::Clock::at(dialled);
            let leg = f.invoke();
            let job = f.store.claim_sip_leg_job().unwrap().unwrap();
            if reported {
                f.report_uncertain(&job);
            }
            leg
        };
        f.store = reopen(f.store);
        let asked = release_own(&f, &leg.id, "release");
        let held = f.status(&leg.id);
        assert_eq!(
            (held.state.as_str(), held.custody),
            ("uncertain", Some(CallCustody::Held))
        );
        {
            let _clock = crate::test_clock::Clock::at(dialled + 180 + 32 + 32 - 1);
            assert_eq!(
                refused(&f.store, &f.caller, &asked),
                "reconciliation-required"
            );
        }
        let _clock = crate::test_clock::Clock::at(dialled + 180 + 32 + 32);
        for (op, code) in [
            (
                change(asked.clone(), |r| r.call_over = false),
                "reconciliation-required",
            ),
            (
                change(asked.clone(), |r| r.original_stopped = true),
                "invalid-request",
            ),
            (
                change(asked.clone(), |r| r.accepted_by_unknown = true),
                "invalid-request",
            ),
            (
                change(asked.clone(), |r| r.without_ring_limit = false),
                "invalid-request",
            ),
        ] {
            assert_eq!(refused(&f.store, &f.caller, &op), code);
        }
        assert!(busy(&f.store, &f.cid));
        let answer = f.store.execute(&f.caller, &asked).unwrap();
        assert!(!busy(&f.store, &f.cid));
        assert_eq!(f.store.execute(&f.caller, &asked).unwrap(), answer);
        assert_eq!(
            refused(
                &f.store,
                &f.peer,
                &release_own(&f, &leg.id, "release-again")
            ),
            "conflict"
        );
        // Nothing is dialled or ended, and later starts agree.
        for _ in 0..2 {
            assert!(f.store.claim_sip_leg_job().unwrap().is_none());
            let now = f.status(&leg.id);
            assert_eq!(
                (now.state.as_str(), now.custody),
                ("uncertain", Some(CallCustody::Released))
            );
            assert!(!busy(&f.store, &f.cid));
            f.store = reopen(f.store);
        }
        // The decision stands in a copy too.
        let path = f._dir.path().join("copy.sqlite3");
        f.store.backup(&path).unwrap();
        let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        copy.recover_sip_legs().unwrap();
        assert!(!busy(&copy, &f.cid));
    }
}

#[test]
fn a_leg_that_became_uncertain_in_the_running_server_is_never_released() {
    let f = Fixture::new();
    let leg = f.invoke();
    let job = f.store.claim_sip_leg_job().unwrap().unwrap();
    f.report_uncertain(&job);
    let _clock = crate::test_clock::Clock::at(crate::now() + 1000);
    let asked = release_own(&f, &leg.id, "release");
    assert_eq!(
        refused(&f.store, &f.caller, &asked),
        "reconciliation-required"
    );
    assert!(busy(&f.store, &f.cid));
}

#[test]
fn a_restored_copy_releases_its_own_lost_leg_only_after_a_takeover() {
    let f = Fixture::new();
    let copy = restored(&f);
    let Outcome::SipLeg(leg) = copy.execute(&f.caller, &f.dial).unwrap() else {
        panic!()
    };
    copy.claim_sip_leg_job().unwrap().unwrap();
    let copy = reopen(copy);
    let asked = release_own(&f, &leg.id, "release");
    let clock = crate::test_clock::Clock::at(crate::now() + 300);
    assert_eq!(refused(&copy, &f.caller, &asked), "reconciliation-required");
    assert!(busy(&copy, &f.cid));
    drop(clock);
    let path = copy.path().to_owned();
    drop(copy);
    let owner = crate::InstallationOwnership::acquire(&path).unwrap();
    assert!(Store::take_over_provider_account(&owner, &path).unwrap());
    drop(owner);
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _clock = crate::test_clock::Clock::at(crate::now() + 300);
    copy.execute(&f.caller, &asked).unwrap();
    assert!(!busy(&copy, &f.cid));
}
