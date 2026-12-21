//! Count actual SQLite statements on the Store connection, including triggers.
use super::*;
use std::cell::Cell;

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
struct Writes {
    facts: usize,
    deliveries: usize,
    other: usize,
    triggers: usize,
}

thread_local! { static WRITES: Cell<Writes> = Cell::new(Writes::default()); }

fn trace(sql: &str) {
    let sql = sql.trim_start();
    let mut w = WRITES.get();
    if sql.starts_with("INSERT INTO durable_journal_facts ") {
        w.facts += 1;
    } else if sql.starts_with("INSERT INTO durable_journal_deliveries(") {
        w.deliveries += 1;
    } else if sql.starts_with("-- TRIGGER ") {
        w.triggers += 1;
    } else if matches!(
        sql.split_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase()
            .as_str(),
        "INSERT" | "UPDATE" | "REPLACE" | "DELETE"
    ) {
        w.other += 1;
    }
    WRITES.set(w);
}

fn observe(f: &F) {
    WRITES.set(Writes::default());
    f.s.connection().unwrap().trace(Some(trace));
}

fn expect(facts: usize, deliveries: usize) {
    assert_eq!(
        WRITES.replace(Writes::default()),
        Writes {
            facts,
            deliveries,
            ..Default::default()
        }
    );
}

#[test]
fn sms_custody_and_addressed_send_share_one_append_without_ordinary_writes() {
    let f = F::new(1, false);
    let facts = f.count("durable_journal_facts");
    let deliveries = f.count("durable_journal_deliveries");
    observe(&f);
    assert!(f
        .receive("callback", "provider-resource", "private message")
        .unwrap());
    expect(1, 1);
    assert_eq!(f.count("durable_journal_facts"), facts + 3);
    assert_eq!(f.count("durable_journal_deliveries"), deliveries + 2);
    let contact = f.contacts().remove(0);
    assert_eq!(contact.state, IncomingContactState::Resolved);
    let id = contact
        .decision
        .as_ref()
        .unwrap()
        .message_id
        .as_deref()
        .unwrap();
    let c = f.s.connection().unwrap();
    let (_, message) = crate::messages::journal::lookup(&c, &f.rooms[0], id)
        .unwrap()
        .unwrap();
    assert_eq!(message.body, "private message");
    assert_eq!(message.audience.len(), 2);
    drop(c);
    assert!(!f
        .receive("callback", "provider-resource", "private message")
        .unwrap());
    expect(0, 0);
    assert!(!f
        .receive("repeat", "provider-resource", "private message")
        .unwrap());
    expect(1, 0);
    assert_eq!(f.contacts(), vec![contact]);
    for table in [
        "messages",
        "incoming_contact_resources",
        "incoming_contact_holds",
        "incoming_contact_receipts",
        "incoming_contact_deliveries",
        "incoming_contact_audit",
    ] {
        assert_eq!(f.count(table), 0, "{table}");
    }
    assert_eq!(
        f.s.audit_message_bytes(),
        (0, "private message".len() as u64)
    );
}

#[test]
fn sms_held_resolution_rejection_and_cursor_are_journal_owned() {
    let f = F::new(2, false);
    observe(&f);
    assert!(!f
        .receive("first", "resource-a", "hold-private-body-A")
        .unwrap());
    expect(1, 0);
    assert!(!f
        .receive("second", "resource-b", "hold-private-body-B")
        .unwrap());
    expect(1, 0);
    let mut page = f.s.incoming_contacts(&f.root, None, 1).unwrap();
    let a = page.contacts.remove(0);
    let cursor = page.next.unwrap();
    let b =
        f.s.incoming_contacts(&f.root, Some(&cursor), 1)
            .unwrap()
            .contacts
            .remove(0);
    assert_ne!(a.id, b.id);
    let foreign = f.s.incoming_contacts(&f.owner, Some(&cursor), 1);
    assert!(foreign.is_err());
    let plaintext:bool=f.s.connection().unwrap().query_row(
        "SELECT EXISTS(SELECT 1 FROM durable_journal_facts WHERE subject_kind=48 AND instr(body,'hold-private-body')>0)",[],|r|r.get(0)).unwrap();
    assert!(!plaintext);
    f.s.reject_incoming_contact(&f.root, "reject", &a.id, 0, "do not deliver")
        .unwrap();
    expect(1, 0);
    assert!(f
        .s
        .resolve_incoming_sms_contact(&f.root, "reject", &b.id, 0, &b.candidates[0].id)
        .is_err());
    expect(0, 0);
    f.s.resolve_incoming_sms_contact(&f.root, "resolve", &b.id, 0, &b.candidates[0].id)
        .unwrap();
    expect(1, 1);
    assert!(f
        .s
        .reject_incoming_contact(&f.root, "late", &b.id, 0, "late")
        .is_err());
    assert_eq!(f.messages(), 1);
    expect(0, 0);
}

#[test]
fn sms_admission_and_first_delivery_roll_back_together_at_the_contact_budget() {
    let mut f = F::new(1, false);
    let facts = f.count("durable_journal_facts");
    let deliveries = f.count("durable_journal_deliveries");
    let limit = f.s.limits.operation_receipts;
    f.s.limits.operation_receipts = 2;
    assert_eq!(
        f.receive("event", "resource", "body").unwrap_err().code,
        "capacity-exceeded"
    );
    f.s.limits.operation_receipts = limit;
    assert_eq!(f.count("durable_journal_facts"), facts);
    assert_eq!(f.count("durable_journal_deliveries"), deliveries);
    assert!(f.contacts().is_empty());
    assert!(f.receive("event", "resource", "body").unwrap());
    assert_eq!(f.messages(), 1);
}

#[test]
fn expired_sms_grant_at_commit_preserves_the_original_held_contact() {
    let f = F::new(2, false);
    assert!(!f.receive("event", "resource", "body").unwrap());
    let before = f.held();
    let facts = f.count("durable_journal_facts");
    {
        let mut c = f.s.connection().unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let (actor, tenant) = admin(&tx, &f.root).unwrap();
        let original = visible(&tx, &actor, &tenant, &before.id).unwrap();
        let chosen = &original.candidates[0];
        let mut admission = checked(&tx, chosen, true).unwrap();
        assert!(admission.until > crate::now());
        // Model the admitted lease expiring after selection, without a delay.
        admission.until = crate::now();
        let mut batch = incoming::Batch::decisions(&tx).unwrap();
        deliver(
            &tx, &mut batch, &original, chosen, admission, &actor, "choice", RESOLVE, &f.s,
        )
        .unwrap();
        assert_eq!(
            batch.commit(&f.s, tx, || true).unwrap_err().code,
            "forbidden"
        );
    }
    assert_eq!(f.held(), before);
    assert_eq!(f.messages(), 0);
    assert_eq!(f.count("durable_journal_facts"), facts);
    f.s.resolve_incoming_sms_contact(&f.root, "choice", &before.id, 0, &before.candidates[0].id)
        .unwrap();
    assert_eq!(f.messages(), 1);
}

#[test]
fn stop_is_one_append_and_start_cannot_revive_a_pending_sms_after_two_restarts() {
    let f = F::new(1, false);
    let peer =
        f.s.issue(&f.peer, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
    let room = &f.rooms[0];
    let status = |s: &Store| {
        let Outcome::ProviderStatus { deliveries } = s
            .execute(
                &peer,
                &Operation::ProviderStatus {
                    conversation_id: room.clone(),
                },
            )
            .unwrap()
        else {
            panic!("provider status")
        };
        assert_eq!(deliveries.len(), 1);
        deliveries.into_iter().next().unwrap()
    };
    f.s.execute(
        &peer,
        &Operation::Send {
            request_id: "queued-before-stop".into(),
            conversation_id: room.clone(),
            message: connect_protocol::messages::MessageDraft::text_all("pending"),
        },
    )
    .unwrap();
    let id = status(&f.s).job_id;
    let now = crate::now();
    let control = |event: &str, keyword: &str, at: i64| {
        f.s.receive_sms_control(event, event, "+15555550101", "+15555550102", keyword, at)
    };
    f.s.connection().unwrap().execute_batch("CREATE TEMP TRIGGER refuse_stop BEFORE INSERT ON main.durable_journal_facts WHEN NEW.subject_kind=49 BEGIN SELECT RAISE(ABORT,'rollback'); END;").unwrap();
    assert!(control("stop", "STOP", now).is_err());
    f.s.connection()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_stop")
        .unwrap();
    assert_eq!(status(&f.s).state, "pending");
    observe(&f);
    assert!(control("stop", "STOP", now).unwrap());
    expect(1, 0);
    let verify = |s: &Store| {
        let job = status(s);
        assert_eq!(job.job_id, id);
        assert_eq!(job.state, "cancelled");
        assert_eq!(job.sms_decision.as_deref(), Some("opted-out"));
        assert!(s.claim_provider_job().unwrap().is_none());
    };
    verify(&f.s);
    assert!(control("start", "START", now + 1).unwrap());
    assert!(!control("stop", "STOP", now).unwrap());
    verify(&f.s);
    let backup = f._tmp.path().join("outbox-backup.sqlite3");
    let path = f._tmp.path().join("outbox-restored.sqlite3");
    f.s.backup(&backup).unwrap();
    std::fs::copy(&backup, &path).unwrap();
    Store::protected_sdp_snapshot(&backup, Some(f._writer.ids()), Some(&path)).unwrap();
    for _ in 0..2 {
        let restored = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let _writer = crate::artifacts::bind_test_writer(&restored, &[]);
        restored.load_runtime_memberships().unwrap();
        f.enroll_on(&restored, 1, true);
        verify(&restored);
    }
}

#[test]
fn mounted_sms_accept_without_an_early_final_is_one_append_and_no_reads() {
    let f = F::new(1, false);
    let peer =
        f.s.issue(&f.peer, Scope::operator(), crate::now() + 600)
            .unwrap();
    f.s.execute(
        &peer.id,
        &Operation::Send {
            request_id: "sms-outbound".into(),
            conversation_id: f.rooms[0].clone(),
            message: connect_protocol::messages::MessageDraft::text_all("pending"),
        },
    )
    .unwrap();
    let job = f.s.claim_provider_job().unwrap().unwrap();
    assert_eq!(job.route.connector, "telnyx");
    let finish = |job, label, expected| {
        let (result, cost) = crate::append_budget::measure_cost(&f.s, label, expected, || {
            f.s.finish_provider_job(job, "accepted", Some("fresh-id"), None)
        });
        assert_eq!(cost.reads, 0, "{label}");
        result
    };
    let mut wrong = job.clone();
    wrong.claim_token = Some("foreign-claim".into());
    assert_eq!(
        finish(&wrong, "sms.foreign-claim", (0, 0))
            .unwrap_err()
            .code,
        "conflict"
    );
    finish(&job, "sms.accept", (1, 0)).unwrap();
    let c = f.s.connection().unwrap();
    let stored = crate::messages::journal::providers::job(&c, &job.id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, "accepted");
    assert_eq!(stored.external.as_deref(), Some("fresh-id"));
    assert!(stored.observation.is_none());
}

#[test]
fn mounted_sms_unknown_final_without_a_number_pair_never_reserves_an_event() {
    let f = F::new(1, false);
    let (_, cost) = crate::append_budget::measure_cost(&f.s, "sms.unattributed", (0, 0), || {
        let refusal =
            f.s.delivery_sms("evt", "digest", "new", "delivered")
                .unwrap_err();
        assert_eq!(refusal.code, "forbidden");
        let refusal = f
            .s
            .delivery_sms_for_routes("evt", "digest", "new", "delivered", &["sms-0".into()], None)
            .unwrap_err();
        assert_eq!(refusal.code, "forbidden");
    });
    assert_eq!(cost.reads, 0);
    let submit = || {
        f.s.delivery_sms_for_routes(
            "evt",
            "digest",
            "new",
            "delivered",
            &["sms-0".into()],
            Some(("+15555550102", "+15555550101")),
        )
        .unwrap()
    };
    assert!(crate::append_budget::measure(
        &f.s,
        "sms.attributed",
        (1, 0),
        submit
    ));
    assert!(!crate::append_budget::measure(
        &f.s,
        "sms.replay",
        (0, 0),
        submit
    ));
}
