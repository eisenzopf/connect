use super::*;
use rusqlite::{params, Connection};

fn journal() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!(
        "../../../../connect-durable/migrations/013_session_journal.sql"
    ))
    .unwrap();
    db
}

fn fixture() -> Source {
    let mut targets = BTreeMap::new();
    for name in ["to-a", "to-b"] {
        let snapshot = json!({"identity_id":name,"participant_id":name,"membership_epoch":1,"generation":1,
            "connection_id":name,"credential_id":"private-credential","key_id":"private-key"});
        targets.insert(
            name.into(),
            Recipient::capture(&snapshot, "native", Some("private-registration")).unwrap(),
        );
    }
    Source {
        record: "record".into(),
        operation: "signal".into(),
        tenant: "tenant".into(),
        owner: "caller".into(),
        route_owner: None,
        binding: None,
        conversation: "room".into(),
        session: "session".into(),
        connection: "source".into(),
        participant: "participant".into(),
        epoch: 1,
        parent: "offer".into(),
        expected: Some(1),
        expires: crate::now() + 40,
        observation: Origin::Signed(SourceObservation {
            envelope_id: "envelope".into(),
            received_at: chrono::Utc::now(),
            stream_revision: 1,
            credential_revision: 1,
            signing_key_id: "signing-key".into(),
            signing_algorithm: "EdDSA".into(),
        }),
        targets,
    }
}

fn add(db: &Connection, ids: &IdCodec, seq: i64, phase: Phase, change: Change<'_>) {
    let a = Address::new(1, 2, 3, &fixture());
    let mut fact = Fact {
        tenant_k: 1,
        actor_k: 2,
        conversation_k: Some(3),
        session_k: Some(a.session),
        subject_kind: SUBJECT_SIGNAL,
        subject_k: a.subject,
        revision: Some(seq),
        phase,
        occurred_ms: crate::now() * 1000,
        body: serde_json::to_vec(&change).unwrap(),
        deliveries: vec![],
    };
    let body = std::str::from_utf8(&fact.body).unwrap();
    for private in [
        "private-credential",
        "private-registration",
        "private-key",
        "digits",
    ] {
        assert!(!body.contains(private));
    }
    let tag = seal(ids, &fact, &fact.body).unwrap();
    fact.body.extend_from_slice(&tag);
    let (kind, attempt, name, digest) = match &fact.phase {
        Phase::Admission {
            mutation_id,
            digest,
        } => (2, None, Some(mutation_id), Some(digest.as_slice())),
        Phase::Attempt { .. } => (4, Some(seq), None, None),
        Phase::Final { .. } => (3, None, None, None),
        Phase::Settlement { attempt_seq, .. } => (5, Some(*attempt_seq), None, None),
        Phase::Unknown { attempt_seq, .. } => (6, Some(*attempt_seq), None, None),
        Phase::Observation { .. } => (7, None, None, None),
        _ => unreachable!(),
    };
    let terminal = matches!(
        fact.phase,
        Phase::Final { .. } | Phase::Settlement { terminal: true, .. }
    );
    db.execute(
        "INSERT INTO durable_journal_facts VALUES(?1,1,3,?2,15,?3,?1,?4,1,?5,2,?6,?7,1,?8,?9,?10)",
        params![
            seq,
            a.session,
            a.subject,
            kind,
            fact.occurred_ms,
            name,
            digest,
            attempt,
            terminal,
            fact.body
        ],
    )
    .unwrap();
}

fn open(db: &Connection, ids: &IdCodec) {
    add(
        db,
        ids,
        1,
        Phase::Admission {
            mutation_id: "signal".into(),
            digest: [7; 32],
        },
        Change::Open(&fixture()),
    );
}

#[test]
fn recovery_keeps_confirmed_sibling_and_marks_only_the_unanswered_attempt_unknown() {
    let db = journal();
    let ids = IdCodec::new(&[24; 32]).unwrap();
    open(&db, &ids);
    for (seq, target, frame) in [(2, "to-a", "frame-a"), (3, "to-b", "frame-b")] {
        add(
            &db,
            &ids,
            seq,
            Phase::Attempt { original_seq: 1 },
            Change::Start {
                target,
                frame,
                channel: "native",
            },
        );
    }
    add(
        &db,
        &ids,
        4,
        Phase::Settlement {
            original_seq: 1,
            attempt_seq: 2,
            terminal: false,
        },
        Change::Outcome {
            target: "to-a",
            disposition: Disposition::LocalSubmitted,
        },
    );
    let original = Index::recover(&db, &ids, 1)
        .unwrap()
        .find("tenant", "caller", "signal")
        .unwrap()
        .unwrap();
    let r = original.finished().unwrap();
    assert_eq!(r.state, OperationState::Unknown);
    let problem = r.problem.unwrap();
    let targets = &problem["signal"]["recipients"];
    assert_eq!(targets[0]["frame_id"], "frame-a");
    assert_eq!(targets[0]["disposition"], "local_submitted");
    assert_eq!(targets[1]["frame_id"], "frame-b");
    assert_eq!(targets[1]["disposition"], "outcome_unknown");
    assert!(Index::recover(&db, &IdCodec::new(&[25; 32]).unwrap(), 1).is_err());
    assert!(Index::recover(&db, &ids, 0).is_err());
    db.execute("INSERT INTO durable_journal_deliveries VALUES(1,2,1,1)", [])
        .unwrap();
    assert!(Index::recover(&db, &ids, 1).is_err());
}

#[test]
fn recovery_rejects_cross_target_settlement_and_unissued_work_is_interrupted() {
    let db = journal();
    let ids = IdCodec::new(&[26; 32]).unwrap();
    open(&db, &ids);
    let index = Index::recover(&db, &ids, 1).unwrap();
    let record = index
        .find("tenant", "caller", "signal")
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    assert_eq!(record.state, OperationState::Interrupted);
    add(
        &db,
        &ids,
        2,
        Phase::Attempt { original_seq: 1 },
        Change::Start {
            target: "to-a",
            frame: "frame-a",
            channel: "native",
        },
    );
    add(
        &db,
        &ids,
        3,
        Phase::Settlement {
            original_seq: 1,
            attempt_seq: 2,
            terminal: false,
        },
        Change::Outcome {
            target: "to-b",
            disposition: Disposition::LocalSubmitted,
        },
    );
    assert!(Index::recover(&db, &ids, 1).is_err());
}

#[test]
fn unknown_first_keeps_later_sibling_evidence_without_closing_unsettled_attempt() {
    let ids = IdCodec::new(&[27; 32]).unwrap();
    for (issued, tampered) in [(true, false), (true, true), (false, false), (false, true)] {
        let db = journal();
        open(&db, &ids);
        let mut state = State::default();
        let mut next = 2;
        for (target, frame) in [("to-a", "frame-a"), ("to-b", "frame-b")] {
            let status = state.targets.entry(target.to_string()).or_default();
            if target == "to-b" && !issued {
                continue;
            }
            add(
                &db,
                &ids,
                next,
                Phase::Attempt { original_seq: 1 },
                Change::Start {
                    target,
                    frame,
                    channel: "native",
                },
            );
            status.attempt = Some((next, frame.into()));
            next += 1;
        }
        let (phase, complete) = state
            .outcome_phase("to-a", Disposition::OutcomeUnknown, 1)
            .unwrap();
        assert!(!complete);
        add(
            &db,
            &ids,
            next,
            phase,
            Change::Outcome {
                target: "to-a",
                disposition: Disposition::OutcomeUnknown,
            },
        );
        state.targets.get_mut("to-a").unwrap().outcome = Some(Disposition::OutcomeUnknown);
        let disposition = if issued {
            Disposition::LocalSubmitted
        } else {
            Disposition::NotStarted
        };
        let (phase, complete) = state.outcome_phase("to-b", disposition, 1).unwrap();
        assert!(complete);
        assert_eq!(
            phase,
            if issued {
                Phase::Settlement {
                    original_seq: 1,
                    attempt_seq: 3,
                    terminal: false,
                }
            } else {
                Phase::Observation { original_seq: 1 }
            }
        );
        let sibling = || Change::Outcome {
            target: "to-b",
            disposition,
        };
        if tampered {
            // A valid seal cannot authorize closure of the unresolved attempt.
            let terminal = if issued {
                Phase::Settlement {
                    original_seq: 1,
                    attempt_seq: 3,
                    terminal: true,
                }
            } else {
                Phase::Final { original_seq: 1 }
            };
            add(&db, &ids, next + 1, terminal, sibling());
            assert!(Index::recover(&db, &ids, 1).is_err());
            continue;
        }
        add(&db, &ids, next + 1, phase, sibling());
        let index = Index::recover(&db, &ids, 1).unwrap();
        assert_eq!(index.recovered(false, 1).unwrap(), 0);
        let result = index
            .find("tenant", "caller", "signal")
            .unwrap()
            .unwrap()
            .finished()
            .unwrap();
        assert_eq!(result.state, OperationState::Unknown);
        let problem = result.problem.unwrap();
        let recipients = &problem["signal"]["recipients"];
        assert_eq!(recipients[0]["disposition"], "outcome_unknown");
        assert_eq!(recipients[0]["frame_id"], "frame-a");
        assert_eq!(recipients[1]["disposition"], json!(disposition));
        assert_eq!(
            recipients[1]["frame_id"],
            json!(issued.then_some("frame-b"))
        );
    }
}

#[tokio::test]
async fn a_queue_full_of_reads_releases_the_captured_frame_without_a_commit() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("queue.sqlite"), Default::default()).unwrap();
    let writer = Arc::new(
        connect_durable::Durable::open(
            store.path(),
            connect_durable::Config {
                queue: 1,
                installation_id: [3; 16],
                id_secret: [7; 32],
                transition_journal: Some(crate::runtime_transition_journal()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    store.bind_session_writer(&writer).unwrap();
    let index = store.signals().unwrap();
    let marks = Arc::new(AtomicUsize::new(0));
    let storage = marks.clone();
    let queue = Arc::new(AtomicUsize::new(0));
    let space = queue.clone();
    assert!(store
        .bind_signal_recovery(
            &writer,
            move |_| {
                storage.fetch_add(1, Ordering::Relaxed);
            },
            move || {
                space.fetch_add(1, Ordering::Relaxed);
            },
        )
        .unwrap());

    // Exercise only the captured-outcome boundary, using the real private
    // append and the same signed observation as the restart controls above.
    let mut source = fixture();
    source.targets.remove("to-b");
    source.owner = store.create_identity("caller").unwrap().id;
    let issuer = store.identity_durable_keys(&source.owner).unwrap();
    source.tenant = issuer.tenant_id;
    let (tenant, actor) = issuer.keys.unwrap();
    let address = Address::new(tenant, actor, 3, &source);
    let created = crate::now();
    let digest = [7; 32];
    let original = address
        .append(
            &store,
            Phase::Admission {
                mutation_id: source.operation.clone(),
                digest,
            },
            created,
            1,
            &Change::Open(&source),
            || true,
        )
        .unwrap();
    let principal = source.owner.clone();
    let tenant_id = source.tenant.clone();
    let key = source.key();
    let receipt = Arc::new(Receipt::new(source, address, digest, original, created));
    index.entries.lock().unwrap().insert(key, receipt.clone());
    receipt
        .start(
            &store,
            "to-a",
            "frame-a",
            "native",
            SignalReservation::direct(),
            || true,
        )
        .unwrap();
    let progress = writer.write_progress();
    let before = progress.generation();

    // The first reader owns the worker and the second fills the only slot.
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let first = writer.read(move |_| {
        entered.send(()).unwrap();
        hold.recv_timeout(Duration::from_secs(10)).unwrap();
        Ok(())
    });
    tokio::pin!(first);
    tokio::select! {
        biased;
        _ = &mut first => panic!("first read must stay blocked"),
        ready = running => ready.unwrap(),
    }
    let second = writer.read(|_| Ok(()));
    tokio::pin!(second);
    tokio::select! {
        biased;
        _ = &mut second => panic!("second read must stay queued"),
        _ = std::future::ready(()) => {}
    }
    let capture = || {
        receipt.outcome(
            &store,
            "to-a",
            Disposition::LocalSubmitted,
            &mut crate::NativeRecoveryWait::default(),
        )
    };
    assert_eq!(capture().unwrap_err().code, "storage-unavailable");
    assert_eq!(capture().unwrap_err().code, "storage-unavailable");
    assert_eq!(queue.load(Ordering::Relaxed), 1);
    assert_eq!(marks.load(Ordering::Relaxed), 0);
    assert_eq!(store.signal_writer_restored().unwrap(), 0);
    let slot = writer.wait_for_queue_space();
    tokio::pin!(slot);
    tokio::select! {
        biased;
        _ = &mut slot => panic!("no free queue position"),
        _ = std::future::ready(()) => {}
    }
    release.send(()).unwrap();
    first.await.unwrap();
    second.await.unwrap();
    let slot = slot.await.unwrap();
    assert_eq!(progress.generation(), before);
    assert!(matches!(
        writer.try_write_observed(|_| Ok(()), |_| panic!("stole reserved queue position")),
        Err(connect_durable::Error::Busy)
    ));
    store.signal_queue_space(slot).unwrap();
    assert_eq!(progress.generation(), before + 1);
    assert_eq!(queue.load(Ordering::Relaxed), 1);
    assert_eq!(marks.load(Ordering::Relaxed), 0);
    let done = receipt.finished().unwrap();
    assert_eq!(done.state, OperationState::Completed);
    let recovered = Index::recover(&store.connection().unwrap(), writer.ids(), 1).unwrap();
    let actual = recovered
        .find(&tenant_id, &principal, "signal")
        .unwrap()
        .unwrap();
    assert_eq!(actual.finished().unwrap(), done);
}

// The installed telephone owner and the standalone route share the
// sip-established journal kind. Neither the runtime handle nor the raw SIP
// call, registration or account belongs in a durable receipt.
fn moved_phone(db: &Connection, ids: &IdCodec, channel: &str) {
    let mut source = fixture();
    source.targets.clear();
    let phone = json!({
        "identity_id":"recipient", "participant_id":"member", "membership_epoch":3,
        "connection_id":"phone", "generation":17, "route_owner_id":"carrier",
        "route_credential_id":"private-route", "sip_call_id":"private-dialog",
        "runtime_connection_id":"private-runtime"
    });
    source.targets.insert(
        "move".into(),
        Recipient::capture(&phone, "sip-established", Some("private-registration")).unwrap(),
    );
    add(
        db,
        ids,
        1,
        Phase::Admission {
            mutation_id: "signal".into(),
            digest: [7; 32],
        },
        Change::Open(&source),
    );
    add(
        db,
        ids,
        2,
        Phase::Attempt { original_seq: 1 },
        Change::Start {
            target: "move",
            frame: "phone-frame",
            channel,
        },
    );
}

#[test]
fn moved_phone_recovers_only_the_reserved_generation_and_never_reissues_a_tone() {
    for channel in ["sip-info", "sip-rfc4733"] {
        let db = journal();
        let ids = IdCodec::new(&[37; 32]).unwrap();
        moved_phone(&db, &ids, channel);
        let writes = db.total_changes();
        for _ in 0..2 {
            let receipt = Index::recover(&db, &ids, 1)
                .unwrap()
                .find("tenant", "caller", "signal")
                .unwrap()
                .unwrap();
            let phone = &receipt.source.targets["move"];
            assert_eq!(phone.kind, "sip-established");
            assert_eq!(phone.generation, 17);
            assert_eq!(phone.epoch, 3);
            assert_eq!(phone.route_owner.as_deref(), Some("carrier"));
            assert!(
                phone.call_tag.is_some()
                    && phone.route_tag.is_some()
                    && phone.registration_tag.is_some()
            );
            assert!(phone.credential_tag.is_none());
            let result = receipt.finished().unwrap();
            assert_eq!(result.state, OperationState::Unknown);
            let problem = result.problem.unwrap();
            let recipients = problem["signal"]["recipients"].as_array().unwrap();
            assert_eq!(recipients.len(), 1);
            assert_eq!(recipients[0]["frame_id"], "phone-frame");
            assert_eq!(recipients[0]["disposition"], "outcome_unknown");
            assert!(receipt.lock().unwrap().done);
        }
        assert_eq!(db.total_changes(), writes);
    }
}

#[test]
fn moved_phone_recovery_refuses_a_native_attempt_and_changed_route_or_dialog() {
    let ids = IdCodec::new(&[38; 32]).unwrap();
    let db = journal();
    moved_phone(&db, &ids, "native");
    assert!(Index::recover(&db, &ids, 1).is_err());
    let db = journal();
    moved_phone(&db, &ids, "sip-info");
    let original: Vec<u8> = db
        .query_row(
            "SELECT body FROM durable_journal_facts WHERE seq=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let (json, seal) = original.split_at(original.len() - 32);
    assert!(!std::str::from_utf8(json).unwrap().contains("private-"));
    for (key, replacement) in [
        ("generation", json!(18)),
        ("route_tag", json!("0".repeat(64))),
        ("call_tag", json!("1".repeat(64))),
        ("registration_tag", json!("2".repeat(64))),
    ] {
        let value: serde_json::Value = serde_json::from_slice(json).unwrap();
        let target = &value["Open"]["targets"]["move"];
        let prior = target.get(key).unwrap();
        assert_ne!(prior, &replacement);
        // Change exactly one field. Re-encoding the entire map could also
        // change the byte order and invalidate an otherwise identical fact.
        let field = format!("\"{key}\":{prior}");
        let text = std::str::from_utf8(json).unwrap();
        assert_eq!(text.matches(&field).count(), 1);
        let mut body = text
            .replace(&field, &format!("\"{key}\":{replacement}"))
            .into_bytes();
        body.extend_from_slice(seal);
        db.execute(
            "UPDATE durable_journal_facts SET body=?1 WHERE seq=1",
            [body],
        )
        .unwrap();
        assert!(Index::recover(&db, &ids, 1).is_err(), "{key}");
    }
}
