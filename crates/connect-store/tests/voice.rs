#![allow(clippy::unwrap_used)]
use connect_protocol::transitions::CallCustody;
use connect_protocol::{Call, Limits, Operation, Outcome};
use connect_store::{CapturedVoiceResult, Scope, Store, VoiceAction, VoiceRoute};
struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    _writer: std::sync::Arc<connect_durable::Durable>,
    human: String,
    bot: String,
    key: String,
    operator: String,
    conversation: String,
    route: VoiceRoute,
}
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
            .unwrap();
    let human = store.create_identity("human").unwrap().id;
    let bot = store.create_identity("bot").unwrap().id;
    let expires = chrono::Utc::now().timestamp() + 600;
    let operator = store.issue(&human, Scope::operator(), expires).unwrap().id;
    let key = store
        .issue(&human, Scope::communications(vec![bot.clone()]), expires)
        .unwrap()
        .id;
    let conversation = match store
        .execute(
            &key,
            &Operation::Create {
                request_id: "create".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    bot.clone()
                ]),
            },
        )
        .unwrap()
    {
        Outcome::Conversation(c) => c.id,
        _ => panic!(),
    };
    let route = VoiceRoute {
        id: "test-voice".into(),
        conversation_id: conversation.clone(),
        identity_id: bot.clone(),
        assistant_id: "12345678-1234-1234-1234-123456789012".into(),
        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
        destinations: vec!["+15555550101".into()],
        enabled: true,
    };
    let writer = store.telephone_fixture().unwrap();
    store.configure_voice_route(&operator, &route).unwrap();
    Fixture {
        _dir: dir,
        _writer: writer,
        store,
        human,
        bot,
        key,
        operator,
        conversation,
        route,
    }
}
fn start(f: &Fixture, id: &str) -> Operation {
    Operation::CallStart {
        request_id: id.into(),
        conversation_id: f.conversation.clone(),
        route_id: f.route.id.clone(),
        destination: f.route.destinations[0].clone(),
    }
}
fn call(o: Outcome) -> Call {
    if let Outcome::Call(c) = o {
        c
    } else {
        panic!()
    }
}
#[test]
fn replay_is_one_start_and_crash_is_never_redialed() {
    let f = fixture();
    let op = start(&f, "dial-1");
    let accepted = f.store.execute(&f.key, &op).unwrap();
    assert_eq!(accepted, f.store.execute(&f.key, &op).unwrap());
    let job = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!(job.action, VoiceAction::Start);
    assert!(f.store.claim_voice_job().unwrap().is_none());
    f.store.recover_voice_calls().unwrap();
    assert!(f.store.claim_voice_job().unwrap().is_none());
    let c = call(accepted);
    let state = call(
        f.store
            .execute(
                &f.key,
                &Operation::CallStatus {
                    conversation_id: f.conversation.clone(),
                    call_id: c.id.clone(),
                },
            )
            .unwrap(),
    );
    assert_eq!(state.state, "uncertain");
    assert_eq!(
        f.store
            .execute(
                &f.key,
                &Operation::CallEnd {
                    request_id: "end".into(),
                    conversation_id: f.conversation,
                    call_id: c.id
                }
            )
            .unwrap_err()
            .code,
        "provider-uncertain"
    );
}
#[test]
fn voice_requires_grant_destination_membership_and_current_dispatch_authority() {
    let f = fixture();
    let messaging = f
        .store
        .issue(
            &f.human,
            Scope::messaging(vec![f.bot.clone()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute(&messaging.id, &start(&f, "no-grant"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let mut disallowed = start(&f, "disallowed");
    if let Operation::CallStart { destination, .. } = &mut disallowed {
        *destination = "+15555550102".into();
    }
    assert_eq!(
        f.store.execute(&f.key, &disallowed).unwrap_err().code,
        "forbidden"
    );
    let op = start(&f, "revoked");
    f.store.execute(&f.key, &op).unwrap();
    f.store
        .revoke(&f.store.revalidate(&f.operator).unwrap(), &f.key)
        .unwrap();
    assert!(f.store.claim_voice_job().unwrap().is_none());
    assert_eq!(
        f.store.execute(&f.key, &op).unwrap_err().code,
        "unauthorized"
    );
}
#[test]
fn pending_end_cancels_without_provider_effect_and_journal_snapshots_are_immutable() {
    let f = fixture();
    let c = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap());
    let end = Operation::CallEnd {
        request_id: "end".into(),
        conversation_id: f.conversation.clone(),
        call_id: c.id.clone(),
    };
    assert_eq!(
        call(f.store.execute(&f.key, &end).unwrap()).state,
        "cancelled"
    );
    assert!(f.store.claim_voice_job().unwrap().is_none());
    let page = f
        .store
        .execute(
            &f.key,
            &Operation::Inbox {
                cursor: None,
                limit: 100,
                wait_ms: 0,
            },
        )
        .unwrap();
    if let Outcome::Inbox { events, .. } = page {
        let states: Vec<_> = events
            .iter()
            .filter_map(|e| e.call.as_ref().map(|c| c.state.as_str()))
            .collect();
        assert_eq!(states, vec!["pending", "cancelled"]);
    } else {
        panic!()
    }
    assert_eq!(
        call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).state,
        "pending"
    );
    let outsider = f.store.create_identity("outsider").unwrap().id;
    let key = f
        .store
        .issue(
            &outsider,
            Scope::communications(vec![f.human.clone(), f.bot.clone()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute(
                &key.id,
                &Operation::CallStatus {
                    conversation_id: f.conversation,
                    call_id: c.id
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn call_metadata_is_covered_by_verified_backup() {
    let f = fixture();
    let c = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap());
    let job = f.store.claim_voice_job().unwrap().unwrap();
    f.store
        .finish_voice_job(
            &job,
            "ringing",
            Some("12345678-1234-1234-1234-123456789015"),
            None,
            None,
        )
        .unwrap();
    let backup = f._dir.path().join("backup.sqlite3");
    let before = f.store.backup(&backup).unwrap();
    assert_eq!(before.schema, connect_store::SCHEMA_VERSION);
    let state = call(
        f.store
            .execute(
                &f.key,
                &Operation::CallStatus {
                    conversation_id: f.conversation.clone(),
                    call_id: c.id.clone(),
                },
            )
            .unwrap(),
    );
    assert_eq!(state.state, "ringing");
    assert_eq!(before, Store::inspect_snapshot(&backup).unwrap());
}

#[test]
fn inbound_is_deduplicated_scoped_recoverable_and_not_a_dial() {
    let f = fixture();
    f.store
        .configure_voice_ingress(&f.operator, &f.route.id, &f.route.phone_number_id)
        .unwrap();
    let mut incoming = connect_store::InboundCall {
        provider_id: uuid::Uuid::new_v4().to_string(),
        assistant_id: f.route.assistant_id.clone(),
        phone_number_id: f.route.phone_number_id.clone(),
        caller: f.route.destinations[0].clone(),
        created_at: chrono::Utc::now().timestamp(),
        state: "in-progress".into(),
        control_url: None,
        ended_reason: None,
    };
    assert!(f
        .store
        .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
        .unwrap());
    assert!(!f
        .store
        .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
        .unwrap());
    f.store.recover_voice_calls().unwrap();
    let job = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!(job.action, VoiceAction::Poll);
    assert_eq!(job.call.direction, "inbound");
    f.store
        .finish_voice_job(
            &job,
            "ended",
            Some(&incoming.provider_id),
            None,
            Some("customer-ended-call"),
        )
        .unwrap();
    assert!(f.store.claim_voice_job().unwrap().is_none());
    incoming.provider_id = uuid::Uuid::new_v4().to_string();
    incoming.caller = "+15555559999".into();
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
            .unwrap_err()
            .code,
        "forbidden"
    );
    incoming.caller = f.route.destinations[0].clone();
    incoming.phone_number_id = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
            .unwrap_err()
            .code,
        "forbidden"
    );
    incoming.phone_number_id = f.route.phone_number_id.clone();
    incoming.created_at -= 3600;
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
            .unwrap_err()
            .code,
        "forbidden"
    );
    incoming.created_at += 3600;
    let mut disabled = f.route.clone();
    disabled.enabled = false;
    f.store
        .configure_voice_route(&f.operator, &disabled)
        .unwrap();
    assert!(f.store.voice_ingresses().unwrap().is_empty());
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.store
        .configure_voice_route(&f.operator, &f.route)
        .unwrap();
    f.store
        .revoke(&f.store.revalidate(&f.operator).unwrap(), &f.operator)
        .unwrap();
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &incoming_receipt(&incoming))
            .unwrap_err()
            .code,
        "unauthorized"
    );
}

fn ready_call(f: &Fixture) -> Call {
    let c = call(f.store.execute(&f.key, &start(f, "start-ready")).unwrap());
    let job = f.store.claim_voice_job().unwrap().unwrap();
    f.store
        .finish_voice_job(
            &job,
            "in-progress",
            Some("12345678-1234-1234-1234-123456789015"),
            None,
            None,
        )
        .unwrap();
    c
}
#[test]
fn operator_reconciliation_hints_coalesce_and_never_append() {
    let f = fixture();
    let issued = ready_call(&f);
    let db = rusqlite::Connection::open(f.store.path()).unwrap();
    let count = || {
        db.query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    let before = count();
    assert_eq!(f.store.request_voice_reconciliation(1).unwrap(), 1);
    assert_eq!(f.store.request_voice_reconciliation(1).unwrap(), 0);
    let job = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!(job.action, VoiceAction::Poll);
    assert_eq!(job.call.id, issued.id);
    assert!(f.store.claim_voice_job().unwrap().is_none());
    assert_eq!(before, count());
}
#[test]
fn end_intent_survives_a_racing_poll_and_uncertain_end_is_not_repeated() {
    let f = fixture();
    let c = ready_call(&f);
    f.store.request_voice_observation(&c.id).unwrap();
    let poll = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!(poll.action, VoiceAction::Poll);
    let end = Operation::CallEnd {
        request_id: "end-race".into(),
        conversation_id: f.conversation.clone(),
        call_id: c.id.clone(),
    };
    assert!(call(f.store.execute(&f.key, &end).unwrap()).end_requested);
    f.store
        .finish_voice_job(&poll, "in-progress", None, None, None)
        .unwrap();
    let end_job = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!(end_job.action, VoiceAction::End);
    f.store
        .finish_voice_job(&end_job, "uncertain", None, None, None)
        .unwrap();
    f.store.recover_voice_calls().unwrap();
    f.store.request_voice_observation(&c.id).unwrap();
    let reconcile = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!(reconcile.action, VoiceAction::Poll);
    assert!(reconcile.call.end_requested);
    f.store
        .finish_voice_job(
            &reconcile,
            "ended",
            None,
            None,
            Some("assistant-ended-call"),
        )
        .unwrap();
    let current = call(
        f.store
            .execute(
                &f.key,
                &Operation::CallStatus {
                    conversation_id: f.conversation.clone(),
                    call_id: c.id,
                },
            )
            .unwrap(),
    );
    assert_eq!(current.state, "ended");
    assert!(!current.end_requested);
    assert!(call(f.store.execute(&f.key, &end).unwrap()).end_requested); // Immutable acceptance receipt.
    assert!(f.store.claim_voice_job().unwrap().is_none());
}
#[test]
fn end_dispatch_uses_the_current_authority_of_the_actual_requester() {
    let f = fixture();
    let c = ready_call(&f);
    let end_key = f
        .store
        .issue(
            &f.human,
            Scope::communications(vec![f.bot.clone()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    f.store
        .execute(
            &end_key.id,
            &Operation::CallEnd {
                request_id: "revoked-end".into(),
                conversation_id: f.conversation.clone(),
                call_id: c.id.clone(),
            },
        )
        .unwrap();
    f.store
        .revoke(&f.store.revalidate(&f.operator).unwrap(), &end_key.id)
        .unwrap();
    assert!(f.store.claim_voice_job().unwrap().is_none());
    let current = call(
        f.store
            .execute(
                &f.key,
                &Operation::CallStatus {
                    conversation_id: f.conversation.clone(),
                    call_id: c.id,
                },
            )
            .unwrap(),
    );
    assert!(!current.end_requested);
    assert_eq!(current.state, "in-progress");
}
#[test]
fn inbound_scan_watermark_is_durable_and_rechecked_on_commit() {
    let f = fixture();
    f.store
        .configure_voice_ingress(&f.operator, &f.route.id, &f.route.phone_number_id)
        .unwrap();
    let mut b = f.store.voice_ingresses().unwrap().remove(0);
    assert_eq!(b.scanned_until, 0);
    b.scan_until = chrono::Utc::now().timestamp_millis();
    f.store.complete_voice_scan(&b).unwrap();
    let reopened = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
    assert_eq!(
        reopened.voice_ingresses().unwrap()[0].scanned_until,
        b.scan_until
    );
    let mut disabled = f.route.clone();
    disabled.enabled = false;
    f.store
        .configure_voice_route(&f.operator, &disabled)
        .unwrap();
    assert_eq!(
        f.store.complete_voice_scan(&b).unwrap_err().code,
        "invalid-request"
    );
    f.store
        .configure_voice_route(&f.operator, &f.route)
        .unwrap();
    f.store
        .revoke(&f.store.revalidate(&f.operator).unwrap(), &f.operator)
        .unwrap();
    assert!(f.store.voice_ingresses().unwrap().is_empty());
    assert_eq!(
        f.store.complete_voice_scan(&b).unwrap_err().code,
        "unauthorized"
    );
}

fn incoming_receipt(c: &connect_store::InboundCall) -> connect_connector_api::InboundVoiceReceipt {
    use connect_connector_api::lifecycle::{Verification, VoiceState};
    connect_connector_api::InboundVoiceReceipt {
        call: connect_store::InboundCall {
            provider_id: c.provider_id.clone(),
            assistant_id: c.assistant_id.clone(),
            phone_number_id: c.phone_number_id.clone(),
            caller: c.caller.clone(),
            created_at: c.created_at,
            state: c.state.clone(),
            control_url: c.control_url.clone(),
            ended_reason: c.ended_reason.clone(),
        },
        event_id: format!("discover:{}:{}", c.provider_id, c.state),
        state: match c.state.as_str() {
            "queued" | "ringing" => VoiceState::Starting,
            "in-progress" => VoiceState::Active,
            "ended" => VoiceState::Ended,
            _ => VoiceState::Uncertain,
        },
        verification: Verification::Reconciliation,
    }
}
fn inbound_fixture(f: &Fixture) -> connect_connector_api::InboundVoiceReceipt {
    f.store
        .configure_voice_ingress(&f.operator, &f.route.id, &f.route.phone_number_id)
        .unwrap();
    incoming_receipt(&connect_store::InboundCall {
        provider_id: uuid::Uuid::new_v4().to_string(),
        assistant_id: f.route.assistant_id.clone(),
        phone_number_id: f.route.phone_number_id.clone(),
        caller: f.route.destinations[0].clone(),
        created_at: chrono::Utc::now().timestamp(),
        state: "ended".into(),
        control_url: None,
        ended_reason: Some("customer-ended-call".into()),
    })
}
#[test]
fn inbound_discovery_updates_the_original_call_once_and_rejects_conflicting_event_ids() {
    use connect_connector_api::lifecycle::VoiceState;
    let f = fixture();
    let ended = inbound_fixture(&f);
    let mut active = incoming_receipt(&ended.call);
    active.state = VoiceState::Active;
    active.event_id = "verified-active".into();
    active.call.state = "in-progress".into();
    active.call.ended_reason = None;
    assert!(f.store.import_voice_call(&f.route.id, &active).unwrap());
    let id = f
        .store
        .voice_provider_binding(&active.call.provider_id)
        .unwrap()
        .unwrap();
    assert!(!f.store.import_voice_call(&f.route.id, &ended).unwrap());
    let db = rusqlite::Connection::open(f.store.path()).unwrap();
    let count = || {
        db.query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=50",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let before = count();
    assert!(!f.store.import_voice_call(&f.route.id, &ended).unwrap());
    active.event_id = ended.event_id.clone();
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &active)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(count(), before);
    assert_eq!(f.store.voice_evidence(&id).unwrap().0.state, "ended");
    assert_eq!(f.store.voice_calls_for_test().unwrap().len(), 1);
}
#[test]
fn inbound_import_atomically_binds_typed_receipt_and_rechecks_replays() {
    use connect_connector_api::lifecycle::{Projection, State, VoiceState};
    let f = fixture();
    let receipt = inbound_fixture(&f);
    assert!(f.store.import_voice_call(&f.route.id, &receipt).unwrap());
    assert!(!f.store.import_voice_call(&f.route.id, &receipt).unwrap());
    let db = rusqlite::Connection::open(f.store.path()).unwrap();
    let id = f
        .store
        .voice_provider_binding(&receipt.call.provider_id)
        .unwrap()
        .unwrap();
    let p: Projection = f.store.voice_evidence(&id).unwrap().1.unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM main.voice_calls", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(db.query_row("SELECT count(*) FROM durable_journal_facts WHERE subject_kind=50 AND instr(body, ?1)>0",[&receipt.call.provider_id],|r|r.get::<_,i64>(0)).unwrap(),0);
    assert_eq!(p.mutation_id, id);
    assert_eq!(
        p.external_id.as_deref(),
        Some(receipt.call.provider_id.as_str())
    );
    assert_eq!(p.state, State::Voice(VoiceState::Ended));
    assert_eq!(
        serde_json::to_value(&p).unwrap()["events"]
            .as_object()
            .unwrap()
            .len(),
        1
    );
    let owner = f.store.revalidate(&f.operator).unwrap();
    f.store.revoke(&owner, &f.operator).unwrap();
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &receipt)
            .unwrap_err()
            .code,
        "unauthorized"
    );
}
#[test]
fn inbound_import_refuses_unverified_mismatched_and_invalid_receipts_without_effects() {
    use connect_connector_api::lifecycle::{Verification, VoiceState};
    let f = fixture();
    for case in 0..5 {
        let mut r = inbound_fixture(&f);
        match case {
            0 => r.state = VoiceState::Active,
            1 => r.verification = Verification::LocalAttempt,
            2 => r.event_id.clear(),
            3 => r.event_id = "x".repeat(257),
            _ => r.event_id = "bad\nreference".into(),
        }
        assert_eq!(
            f.store.import_voice_call(&f.route.id, &r).unwrap_err().code,
            "invalid-request"
        );
    }
    let db = rusqlite::Connection::open(f.store.path()).unwrap();
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM voice_calls", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db.query_row(
            "SELECT COUNT(*) FROM connector_voice_observations",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
}
#[test]
fn inbound_projection_storage_failure_rolls_back_call_and_journal() {
    let f = fixture();
    let receipt = inbound_fixture(&f);
    let db = rusqlite::Connection::open(f.store.path()).unwrap();
    let before: u64 = db
        .query_row("SELECT COUNT(*) FROM durable_journal_facts", [], |r| {
            r.get(0)
        })
        .unwrap();
    db.execute_batch("CREATE TRIGGER refuse_voice_projection BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=50 BEGIN SELECT RAISE(ABORT, 'designated fixture storage failure'); END;").unwrap();
    assert_eq!(
        f.store
            .import_voice_call(&f.route.id, &receipt)
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM voice_calls", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM durable_journal_facts", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        before
    );
    assert!(f
        .store
        .voice_provider_binding(&receipt.call.provider_id)
        .unwrap()
        .is_none());
    db.execute_batch("DROP TRIGGER refuse_voice_projection")
        .unwrap();
    assert!(f.store.import_voice_call(&f.route.id, &receipt).unwrap());
}

#[test]
fn telephone_claim_reopens_twice_without_redial_or_a_second_recovery_write() {
    let f = fixture();
    let op = start(&f, "survive-start");
    let accepted = f.store.execute(&f.key, &op).unwrap();
    let id = call(accepted.clone()).id;
    f.store.claim_voice_job().unwrap().unwrap();
    let Fixture {
        _dir: dir,
        store,
        _writer: writer,
        key,
        ..
    } = f;
    drop(writer);
    drop(store);
    for _ in 0..2 {
        let store =
            Store::open_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let _writer = store.telephone_fixture().unwrap();
        store.recover_voice_calls().unwrap();
        assert!(store.claim_voice_job().unwrap().is_none());
        assert_eq!(store.execute(&key, &op).unwrap(), accepted);
        assert_eq!(store.voice_evidence(&id).unwrap().0.state, "uncertain");
        let db = rusqlite::Connection::open(store.path()).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=50",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            3
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM main.voice_calls", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
    }
}

const PROVIDER_CALL: &str = "12345678-1234-1234-1234-123456789015";
/// Back up the running state and open the backup beside the original.
fn restored(f: &Fixture, name: &str) -> (Store, std::sync::Arc<connect_durable::Durable>) {
    let path = f._dir.path().join(name);
    f.store.backup(&path).unwrap();
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let writer = copy.telephone_fixture().unwrap();
    (copy, writer)
}
fn end(f: &Fixture, id: &str, request: &str) -> Operation {
    Operation::CallEnd {
        request_id: request.into(),
        conversation_id: f.conversation.clone(),
        call_id: id.into(),
    }
}
#[test]
fn a_restored_copy_never_dials_a_call_still_queued_at_the_backup() {
    let f = fixture();
    let id = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    let (copy, _writer) = restored(&f, "copy.sqlite3");
    // The copy cannot promise that a call the original may dial is cancelled.
    assert_eq!(
        copy.execute(&f.key, &end(&f, &id, "end-in-copy"))
            .unwrap_err()
            .code,
        "provider-uncertain"
    );
    copy.recover_voice_calls().unwrap();
    assert!(copy.claim_voice_job().unwrap().is_none());
    let seen = copy.voice_evidence(&id).unwrap().0;
    assert_eq!(
        (seen.state.as_str(), seen.ended_reason),
        ("uncertain", None)
    );
    // This copy never sent it, so it holds nothing and a new call can start.
    assert!(!copy.telephone_holds_for_test(&f.conversation).unwrap());
    let next = call(copy.execute(&f.key, &start(&f, "new-in-copy")).unwrap()).id;
    let job = copy.claim_voice_job().unwrap().unwrap();
    assert_eq!((job.action, &job.call.id), (VoiceAction::Start, &next));
    assert!(copy.telephone_holds_for_test(&f.conversation).unwrap());
    copy.finish_voice_job(&job, "failed", None, None, None)
        .unwrap();
    // Replaying the journal, here and in a copy of the copy, agrees.
    let second = f._dir.path().join("second.sqlite3");
    copy.backup(&second).unwrap();
    let first = copy.path().to_owned();
    drop(_writer);
    drop(copy);
    for path in [first, second] {
        let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let _writer = copy.telephone_fixture().unwrap();
        copy.recover_voice_calls().unwrap();
        assert!(copy.claim_voice_job().unwrap().is_none());
        assert_eq!(copy.voice_evidence(&id).unwrap().0.state, "uncertain");
        assert!(!copy.telephone_holds_for_test(&f.conversation).unwrap());
    }
    // The original still dials its own call, exactly once.
    let job = f.store.claim_voice_job().unwrap().unwrap();
    assert_eq!((job.action, job.call.id), (VoiceAction::Start, id));
    assert!(f.store.claim_voice_job().unwrap().is_none());
}
#[test]
fn a_restored_copy_holds_a_call_already_dispatched_at_the_backup() {
    let f = fixture();
    let id = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    f.store.claim_voice_job().unwrap().unwrap();
    let (copy, _writer) = restored(&f, "copy.sqlite3");
    copy.recover_voice_calls().unwrap();
    assert!(copy.claim_voice_job().unwrap().is_none());
    assert_eq!(copy.voice_evidence(&id).unwrap().0.state, "uncertain");
    assert!(copy.telephone_holds_for_test(&f.conversation).unwrap());
}
#[test]
fn a_restored_copy_reads_but_never_hangs_up_the_original_call() {
    let f = fixture();
    let id = ready_call(&f).id;
    let (idle, _idle) = restored(&f, "idle.sqlite3");
    f.store.execute(&f.key, &end(&f, &id, "end")).unwrap();
    let (asked, _asked) = restored(&f, "asked.sqlite3");
    f.store.claim_voice_job().unwrap().unwrap();
    let (ending, _ending) = restored(&f, "ending.sqlite3");
    for copy in [&idle, &asked, &ending] {
        copy.recover_voice_calls().unwrap();
        let mut read = None;
        for _ in 0..4 {
            if let Some(job) = copy.claim_voice_job().unwrap() {
                assert_eq!((job.action, &job.call.id), (VoiceAction::Poll, &id));
                read = Some(job);
            }
        }
        // A read that finds the call live must not make it endable here.
        copy.finish_voice_job(
            &read.unwrap(),
            "in-progress",
            Some(PROVIDER_CALL),
            None,
            None,
        )
        .unwrap();
        assert_eq!(copy.voice_evidence(&id).unwrap().0.state, "in-progress");
        assert_eq!(
            copy.execute(&f.key, &end(&f, &id, "end-in-copy"))
                .unwrap_err()
                .code,
            "provider-uncertain"
        );
        assert!(copy.claim_voice_job().unwrap().is_none());
        assert!(copy.telephone_holds_for_test(&f.conversation).unwrap());
        // A read that finds it ended releases it.
        copy.request_voice_observation(&id).unwrap();
        let read = copy.claim_voice_job().unwrap().unwrap();
        assert_eq!(read.action, VoiceAction::Poll);
        copy.finish_voice_job(&read, "ended", Some(PROVIDER_CALL), None, None)
            .unwrap();
        assert!(!copy.telephone_holds_for_test(&f.conversation).unwrap());
    }
}
#[test]
fn an_ordinary_reopen_still_dials_and_ends_accepted_calls() {
    let f = fixture();
    let id = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    let request = end(&f, &id, "end");
    let Fixture {
        _dir: dir,
        store,
        _writer: writer,
        key,
        ..
    } = f;
    drop(writer);
    drop(store);
    let path = dir.path().join("state.sqlite3");
    let open = || {
        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let writer = store.telephone_fixture().unwrap();
        store.recover_voice_calls().unwrap();
        (store, writer)
    };
    let (store, writer) = open();
    let job = store.claim_voice_job().unwrap().unwrap();
    assert_eq!((job.action, &job.call.id), (VoiceAction::Start, &id));
    store
        .finish_voice_job(&job, "in-progress", Some(PROVIDER_CALL), None, None)
        .unwrap();
    store.execute(&key, &request).unwrap();
    drop(writer);
    drop(store);
    let (store, _writer) = open();
    assert_eq!(
        store.claim_voice_job().unwrap().unwrap().action,
        VoiceAction::End
    );
}

/// A provider notice for a call that this state has never seen.
fn unknown_call(f: &Fixture, created_at: i64) -> connect_connector_api::InboundVoiceReceipt {
    use connect_connector_api::lifecycle::Verification;
    let mut receipt = incoming_receipt(&connect_store::InboundCall {
        provider_id: uuid::Uuid::new_v4().to_string(),
        assistant_id: f.route.assistant_id.clone(),
        phone_number_id: f.route.phone_number_id.clone(),
        caller: f.route.destinations[0].clone(),
        created_at,
        state: "in-progress".into(),
        control_url: None,
        ended_reason: None,
    });
    receipt.verification = Verification::VerifiedCallback;
    receipt
}
fn taken_over(
    copy: Store,
    writer: std::sync::Arc<connect_durable::Durable>,
) -> (Store, std::sync::Arc<connect_durable::Durable>) {
    let path = copy.path().to_owned();
    drop(writer);
    drop(copy);
    let owner = connect_store::InstallationOwnership::acquire(&path).unwrap();
    assert!(Store::take_over_provider_account(&owner, &path).unwrap());
    drop(owner);
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let writer = copy.telephone_fixture().unwrap();
    copy.recover_voice_calls().unwrap();
    (copy, writer)
}
#[test]
fn a_restored_copy_refuses_an_unknown_incoming_call_until_the_takeover() {
    let f = fixture();
    f.store
        .configure_voice_ingress(&f.operator, &f.route.id, &f.route.phone_number_id)
        .unwrap();
    let (copy, writer) = restored(&f, "copy.sqlite3");
    let now = chrono::Utc::now().timestamp();
    let notice = unknown_call(&f, now);
    assert_eq!(
        copy.import_voice_call(&f.route.id, &notice)
            .unwrap_err()
            .code,
        "authority-unavailable"
    );
    assert_eq!(
        copy.voice_ingresses().err().unwrap().code,
        "authority-unavailable"
    );
    assert!(copy.voice_calls_for_test().unwrap().is_empty());
    assert!(copy.claim_voice_job().unwrap().is_none());
    // The original takes it.
    assert!(f.store.import_voice_call(&f.route.id, &notice).unwrap());

    std::thread::sleep(std::time::Duration::from_millis(1100));
    let (copy, writer) = taken_over(copy, writer);
    // That call rang before the takeover, so it stays the original's.
    assert_eq!(
        copy.import_voice_call(&f.route.id, &notice)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let binding = copy.voice_ingresses().unwrap().remove(0);
    assert!(binding.since > now);
    assert_eq!(binding.scanned_until, binding.since * 1000);
    assert!(binding.scan_until >= binding.scanned_until);
    let later = unknown_call(&f, chrono::Utc::now().timestamp());
    assert!(copy.import_voice_call(&f.route.id, &later).unwrap());
    // The later start is saved with a scan and replays.
    std::thread::sleep(std::time::Duration::from_millis(2100));
    let binding = copy.voice_ingresses().unwrap().remove(0);
    assert!(binding.scan_until > binding.scanned_until);
    copy.complete_voice_scan(&binding).unwrap();
    let path = copy.path().to_owned();
    drop(writer);
    drop(copy);
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = copy.telephone_fixture().unwrap();
    let again = copy.voice_ingresses().unwrap().remove(0);
    assert_eq!(
        (again.since, again.scanned_until),
        (binding.since, binding.scan_until)
    );
}
/// Run the claimed read through the transport boundary, as the worker does.
fn read(copy: &Store, state: Option<&str>, event: &str) {
    let answer = answered(copy, state, event);
    copy.record_voice_dispatch(&answer).unwrap();
}
/// The provider answered the claimed read, but nobody recorded it yet.
fn answered(copy: &Store, state: Option<&str>, event: &str) -> CapturedVoiceResult {
    use connect_connector_api::{lifecycle::*, Failure, RemoteCall, VoiceReceipt};
    let job = copy.claim_voice_job().unwrap().unwrap();
    assert_eq!(job.action, VoiceAction::Poll);
    let dispatch = copy.begin_voice_dispatch(&job).unwrap().unwrap();
    let result = state.map_or(Err(Failure::Uncertain), |state| {
        Ok(VoiceReceipt {
            call: RemoteCall {
                id: PROVIDER_CALL.into(),
                state: state.into(),
                control_url: None,
                ended_reason: None,
            },
            observation: Observation {
                mutation_id: job.call.id.clone(),
                external_id: Some(PROVIDER_CALL.into()),
                event_id: event.into(),
                state: State::Voice(match state {
                    "in-progress" => VoiceState::Active,
                    _ => VoiceState::Ended,
                }),
                verification: Verification::Reconciliation,
            },
        })
    });
    dispatch.capture(result)
}
#[test]
fn after_a_takeover_each_end_of_the_original_call_needs_a_read_that_finds_it_live() {
    let f = fixture();
    let id = ready_call(&f).id;
    let (live, live_writer) = restored(&f, "live.sqlite3");
    let (gone, gone_writer) = restored(&f, "gone.sqlite3");
    for (copy, writer, ended) in [(live, live_writer, false), (gone, gone_writer, true)] {
        let (copy, _writer) = taken_over(copy, writer);
        // The start-up read is older than the end request, so it is no proof.
        read(&copy, Some("in-progress"), "start-up");
        copy.execute(&f.key, &end(&f, &id, "end-in-copy")).unwrap();
        read(&copy, Some("in-progress"), "seen-live");
        let job = copy.claim_voice_job().unwrap().unwrap();
        assert_eq!(job.action, VoiceAction::End);
        // That end changed nothing. The read was used up.
        copy.finish_voice_job(&job, "in-progress", Some(PROVIDER_CALL), None, None)
            .unwrap();
        copy.execute(&f.key, &end(&f, &id, "end-again")).unwrap();
        if ended {
            read(&copy, Some("ended"), "seen-ended");
            assert!(copy.claim_voice_job().unwrap().is_none());
            assert_eq!(copy.voice_evidence(&id).unwrap().0.state, "ended");
        } else {
            read(&copy, Some("in-progress"), "seen-live-again");
            assert_eq!(
                copy.claim_voice_job().unwrap().unwrap().action,
                VoiceAction::End
            );
            assert!(copy.claim_voice_job().unwrap().is_none());
        }
    }
}
#[test]
fn after_a_takeover_a_read_older_than_the_end_or_than_ten_seconds_ends_nothing() {
    let f = fixture();
    let id = ready_call(&f).id;
    let (copy, writer) = restored(&f, "copy.sqlite3");
    let (copy, _writer) = taken_over(copy, writer);
    // The start-up read is not recorded yet when the end is asked for.
    let early = answered(&copy, Some("in-progress"), "early");
    copy.execute(&f.key, &end(&f, &id, "end-in-copy")).unwrap();
    let own = answered(&copy, Some("in-progress"), "too-old");
    copy.record_voice_dispatch(&early).unwrap();
    assert!(copy.claim_voice_job().unwrap().is_none());
    // The read made for this end comes back, but nobody acts on it in time.
    copy.record_voice_dispatch(&own).unwrap();
    std::thread::sleep(std::time::Duration::from_secs(10));
    assert!(copy.claim_voice_job().unwrap().is_none());
    // The next reconciliation finds it live, and the waiting end goes out.
    copy.request_voice_reconciliation(1).unwrap();
    read(&copy, Some("in-progress"), "fresh");
    assert_eq!(
        copy.claim_voice_job().unwrap().unwrap().action,
        VoiceAction::End
    );
}
#[test]
fn after_a_takeover_a_failed_read_ends_nothing_and_is_not_repeated() {
    let f = fixture();
    let id = ready_call(&f).id;
    let (copy, writer) = restored(&f, "copy.sqlite3");
    let (copy, _writer) = taken_over(copy, writer);
    // Drop the start-up read without an answer.
    copy.claim_voice_job().unwrap().unwrap();
    copy.execute(&f.key, &end(&f, &id, "end-in-copy")).unwrap();
    // The worker drops a failed read.
    let job = copy.claim_voice_job().unwrap().unwrap();
    assert_eq!(job.action, VoiceAction::Poll);
    assert!(copy.claim_voice_job().unwrap().is_none());
    // The next reconciliation finds it live, and the waiting end goes out.
    copy.request_voice_reconciliation(1).unwrap();
    read(&copy, Some("in-progress"), "later");
    assert_eq!(
        copy.claim_voice_job().unwrap().unwrap().action,
        VoiceAction::End
    );
}

fn release(f: &Fixture, id: &str, request: &str, original_stopped: bool) -> Operation {
    Operation::CallRelease {
        request_id: request.into(),
        conversation_id: f.conversation.clone(),
        call_id: id.into(),
        release: connect_protocol::transitions::CopiedCallRelease {
            attestation: "The old machine is switched off".into(),
            original_stopped,
            call_over: true,
            accepted_by_unknown: false,
            without_ring_limit: false,
        },
    }
}
#[test]
fn a_start_frees_a_call_still_queued_in_the_original_without_a_worker() {
    let f = fixture();
    let id = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    let (copy, _writer) = restored(&f, "copy.sqlite3");
    copy.recover_voice_calls().unwrap();
    assert_eq!(shown(&copy, &f, &id), Some(CallCustody::Released));
    assert!(copy.claim_voice_job().unwrap().is_none());
    // The original still sends it.
    f.store.recover_voice_calls().unwrap();
    assert!(f.store.claim_voice_job().unwrap().is_some());
}
/// What a status read of the call shows about its hold.
fn shown(store: &Store, f: &Fixture, id: &str) -> Option<CallCustody> {
    let asked = Operation::CallStatus {
        conversation_id: f.conversation.clone(),
        call_id: id.into(),
    };
    call(store.execute(&f.key, &asked).unwrap()).custody
}
#[test]
fn a_person_releases_a_copied_call_once_and_it_stays_uncertain_and_released() {
    let f = fixture();
    let id = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    f.store.claim_voice_job().unwrap().unwrap();
    let (copy, writer) = restored(&f, "copy.sqlite3");
    copy.recover_voice_calls().unwrap();
    let held = copy.voice_evidence(&id).unwrap().0;
    let refused = |key: &str, op: &Operation| copy.execute(key, op).unwrap_err().code;
    let asked = release(&f, &id, "release", true);
    // This credential may end calls but not decide about lost ones.
    assert_eq!(refused(&f.key, &asked), "forbidden");
    assert_eq!(
        refused(&f.operator, &release(&f, &id, "release", false)),
        "reconciliation-required"
    );
    assert!(copy.telephone_holds_for_test(&f.conversation).unwrap());

    assert_eq!(shown(&f.store, &f, &id), None);
    assert_eq!(shown(&copy, &f, &id), Some(CallCustody::Held));
    let answer = copy.execute(&f.operator, &asked).unwrap();
    assert_eq!(call(answer.clone()), held);
    assert_eq!(shown(&copy, &f, &id), Some(CallCustody::Released));
    assert!(!copy.telephone_holds_for_test(&f.conversation).unwrap());
    assert_eq!(copy.execute(&f.operator, &asked).unwrap(), answer);
    assert_eq!(
        refused(&f.operator, &release(&f, &id, "again", true)),
        "conflict"
    );
    assert_eq!(
        refused(&f.operator, &end(&f, &id, "end")),
        "provider-uncertain"
    );
    assert!(copy.claim_voice_job().unwrap().is_none());

    let first = copy.path().to_owned();
    let second = f._dir.path().join("second.sqlite3");
    copy.backup(&second).unwrap();
    drop(writer);
    drop(copy);
    // Two more starts, then a copy of the copy.
    for path in [&first, &first, &second] {
        let copy = Store::open_owned_for_test(path, Limits::default()).unwrap();
        let _writer = copy.telephone_fixture().unwrap();
        copy.recover_voice_calls().unwrap();
        assert!(copy.claim_voice_job().unwrap().is_none());
        assert_eq!(copy.voice_evidence(&id).unwrap().0, held);
        assert_eq!(shown(&copy, &f, &id), Some(CallCustody::Released));
        assert!(!copy.telephone_holds_for_test(&f.conversation).unwrap());
    }
}
#[test]
fn a_call_the_provider_can_report_on_or_this_server_accepted_is_not_released() {
    let f = fixture();
    let own = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    f.store.claim_voice_job().unwrap().unwrap();
    f.store.recover_voice_calls().unwrap();
    assert_eq!(f.store.voice_evidence(&own).unwrap().0.state, "uncertain");
    let refused = |store: &Store, id: &str| {
        store
            .execute(&f.operator, &release(&f, id, "release", true))
            .unwrap_err()
            .code
    };
    assert_eq!(refused(&f.store, &own), "reconciliation-required");
    assert!(f.store.telephone_holds_for_test(&f.conversation).unwrap());

    let f = fixture();
    let id = ready_call(&f).id;
    let (copy, _writer) = restored(&f, "copy.sqlite3");
    copy.recover_voice_calls().unwrap();
    let error = copy
        .execute(&f.operator, &release(&f, &id, "release", true))
        .unwrap_err();
    assert_eq!(error.code, "reconciliation-required");
    assert!(copy.telephone_holds_for_test(&f.conversation).unwrap());
}
#[test]
fn a_takeover_of_this_copy_stands_in_for_the_statement_until_the_next_restore() {
    let f = fixture();
    let id = call(f.store.execute(&f.key, &start(&f, "dial")).unwrap()).id;
    f.store.claim_voice_job().unwrap().unwrap();
    let (copy, writer) = restored(&f, "copy.sqlite3");
    let (copy, writer) = taken_over(copy, writer);
    let silent = release(&f, &id, "release", false);
    let second = f._dir.path().join("second.sqlite3");
    copy.backup(&second).unwrap();
    // The takeover says nothing about the provider's call.
    let mut running = silent.clone();
    if let Operation::CallRelease { release, .. } = &mut running {
        release.call_over = false;
    }
    let refused = copy.execute(&f.operator, &running).unwrap_err();
    assert_eq!(refused.code, "reconciliation-required");
    assert!(copy.telephone_holds_for_test(&f.conversation).unwrap());
    copy.execute(&f.operator, &silent).unwrap();
    assert!(!copy.telephone_holds_for_test(&f.conversation).unwrap());
    drop(writer);
    drop(copy);

    let restored = Store::open_owned_for_test(&second, Limits::default()).unwrap();
    let _writer = restored.telephone_fixture().unwrap();
    restored.recover_voice_calls().unwrap();
    assert_eq!(
        restored.execute(&f.operator, &silent).unwrap_err().code,
        "reconciliation-required"
    );
    assert!(restored.telephone_holds_for_test(&f.conversation).unwrap());
}
