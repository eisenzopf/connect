//! One counter-test for each writer rule: the rule refuses, and a refused
//! change leaves nothing behind.
mod common;
use common::*;
use connect_durable::*;

async fn journal_count(durable: &Durable, fx: Fixture) -> usize {
    durable
        .read(move |r| r.journal_after(fx.owner, 0, 1000).map(|e| e.len()))
        .await
        .expect("read")
        .value
}

async fn stored(durable: &Durable, fx: Fixture, op: &'static [u8]) -> Option<OperationRecord> {
    durable
        .read(move |r| r.operation(fx.owner, op))
        .await
        .expect("read")
        .value
}

// ---- operations ----

#[tokio::test]
async fn o1_operation_id_is_1_to_128_bytes_and_longer_is_refused() {
    let path = db("o1");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    for (what, len) in [("empty", 0usize), ("129 bytes", 129), ("4 KiB", 4096)] {
        let id = vec![0xA5u8; len];
        let error = durable
            .write(move |tx| tx.accept(intent(fx, &id)).map(|_| ()))
            .await
            .expect_err(what);
        assert_eq!(error, Error::Invalid("operation_id"), "{what}");
    }
    // The boundary itself: exactly 128 bytes, binary, is accepted.
    let id = vec![0xFFu8; MAX_KEY_BYTES];
    let check = id.clone();
    let handle = durable
        .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
        .await
        .expect("128 bytes")
        .value;
    let record = durable
        .read(move |r| r.operation(fx.owner, &check))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.operation_id.len(), 128);
    assert_eq!(record.op, handle.op());
    assert_eq!(count(&path, "durable_operations"), 1);
}

#[tokio::test]
async fn o2_terminal_reserve_is_required_for_native_and_null_otherwise() {
    let path = db("o2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                terminal_reserve: None,
                ..intent(fx, b"op-1")
            })
            .map(|_| ())
        })
        .await
        .expect_err("native without reserve");
    assert!(matches!(error, Error::Invalid(_)), "{error:?}");
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                command: Command::MessageSend,
                ..intent(fx, b"op-2")
            })
            .map(|_| ())
        })
        .await
        .expect_err("non-native with reserve");
    assert!(matches!(error, Error::Invalid(_)), "{error:?}");
    durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                command: Command::MessageSend,
                terminal_reserve: None,
                ..intent(fx, b"op-3")
            })
            .map(|_| ())
        })
        .await
        .expect("non-native, NULL reserve");
    let record = stored(&durable, fx, b"op-3").await.expect("row");
    assert_eq!(record.terminal_reserve, None);
    assert_eq!(record.capacity_kind(), CapacityKind::Operation);
    durable.close();
    let c = rusqlite::Connection::open(&path).expect("open");
    let nulls: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM durable_operations WHERE terminal_reserve IS NULL",
            [],
            |r| r.get(0),
        )
        .expect("count");
    assert_eq!(nulls, 1);
    assert_eq!(count(&path, "durable_operations"), 1);
}

#[test]
fn o2_capacity_kind_is_one_mapping_from_the_command_code() {
    // Every command maps; only offer and replace are native, and the codes
    // round-trip, so a rehold after restart derives the kind from the row.
    let native: Vec<Command> = Command::ALL
        .iter()
        .copied()
        .filter(|c| c.capacity_kind() == CapacityKind::Native)
        .collect();
    assert_eq!(
        native,
        vec![Command::ConnectionOffer, Command::ConnectionReplace]
    );
    assert_eq!(Command::NativeStream.capacity_kind(), CapacityKind::Stream);
    assert_eq!(
        Command::NativeDataWrite.capacity_kind(),
        CapacityKind::DataWrite
    );
    assert_eq!(
        Command::NativeDtmfDelivery.capacity_kind(),
        CapacityKind::DtmfDelivery
    );
    for command in Command::ALL {
        assert_eq!(Command::from_code(command.code()), Ok(*command));
    }
    assert!(Command::from_code(0).is_err());
}

#[tokio::test]
async fn o3_keys_the_writer_never_assigned_are_refused() {
    let durable = open(&db("o3"));
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                session: Some(SessionKey::from_external("se_ff")?),
                ..intent(fx, b"op-1")
            })
            .map(|_| ())
        })
        .await
        .expect_err("unassigned session");
    assert_eq!(error, Error::Invalid("session key"));
    assert!(ConversationKey::from_external("cv_0").is_err());
    assert!(ConversationKey::from_external("se_1").is_err());
    assert_eq!(
        ConversationKey::from_external(&fx.conversation.external()),
        Ok(fx.conversation)
    );
}

#[tokio::test]
async fn o5_same_operation_id_with_another_digest_conflicts() {
    let durable = open(&db("o5"));
    let fx = fixture(&durable).await;
    let _open = accept(&durable, fx, "op-1").await;
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                digest: &OTHER_DIGEST,
                ..intent(fx, b"op-1")
            })
            .map(|_| ())
        })
        .await
        .expect_err("digest mismatch");
    assert_eq!(
        error,
        Error::Conflict("operation ID was used for a different command")
    );
}

#[tokio::test]
async fn o6_replay_of_a_finished_operation_returns_its_outcome_without_writing() {
    let path = db("o6");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-1").await;
    durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some(b"created:c-9"))))
        .await
        .expect("finish");
    let done = durable
        .write(move |tx| tx.accept(intent(fx, b"op-1")))
        .await
        .expect("replay");
    let Accept::Replay(record) = done.value else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Succeeded);
    assert_eq!(record.outcome.as_deref(), Some(&b"created:c-9"[..]));
    // One INSERT that did nothing, one read on the unique key.
    assert_eq!(done.cost.data_statements(), 2);
    assert_eq!(count(&path, "durable_operations"), 1);
    assert_eq!(count(&path, "durable_operation_outcomes"), 1);
}

#[tokio::test]
async fn o7_a_finish_without_payload_writes_no_outcome_row() {
    let path = db("o7");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-1").await;
    let done = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
        .await
        .expect("finish");
    assert_eq!(done.cost.data_statements(), 1);
    assert_eq!(count(&path, "durable_operation_outcomes"), 0);
    // An empty payload is malformed, not "no payload".
    let handle = accept(&durable, fx, "op-2").await;
    let error = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some(b""))))
        .await
        .expect_err("empty payload");
    assert_eq!(error, Error::Invalid("outcome"));
    let record = stored(&durable, fx, b"op-2").await.expect("row");
    assert_eq!(record.state, OperationState::Accepted, "stays open");
}

#[tokio::test]
async fn o8_finish_of_an_attempt_that_is_no_longer_open_conflicts() {
    let path = db("o8");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let stale = accept(&durable, fx, "op-1").await;
    durable.close();
    let durable = open(&path);
    let (closed, _) = recover(&durable).await;
    assert_eq!(closed.len(), 1);
    let error = durable
        .write(move |tx| tx.finish(stale, Outcome::Succeeded(None)))
        .await
        .expect_err("stale finish");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let record = durable
        .read(move |r| r.operation_by_key(closed[0].op))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(record.code, Some(FailureCode::Interrupted));
}

#[tokio::test]
async fn o8_a_retry_after_interruption_refuses_the_older_handle() {
    let path = db("o8b");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let first = accept(&durable, fx, "op-1").await;
    durable.close();
    let durable = open(&path);
    recover(&durable).await;
    let second = accept(&durable, fx, "op-1").await;
    assert_eq!(second.op(), first.op(), "the same row, a new attempt");
    assert_eq!(second.revision(), 3);
    let error = durable
        .write(move |tx| tx.finish(first, Outcome::Succeeded(None)))
        .await
        .expect_err("older attempt");
    assert!(matches!(error, Error::Conflict(_)));
    durable
        .write(move |tx| tx.finish(second, Outcome::Succeeded(None)))
        .await
        .expect("current attempt finishes");
}

#[tokio::test]
async fn o9_close_out_codes_are_reserved() {
    let durable = open(&db("o9"));
    let fx = fixture(&durable).await;
    for (n, code) in [FailureCode::Interrupted, FailureCode::Expired]
        .into_iter()
        .enumerate()
    {
        let handle = accept(&durable, fx, &format!("op-{n}")).await;
        let error = durable
            .write(move |tx| {
                tx.finish(
                    handle,
                    Outcome::Failed {
                        code,
                        payload: None,
                    },
                )
            })
            .await
            .expect_err("reserved");
        assert!(matches!(error, Error::Invalid(_)), "{code:?}: {error:?}");
    }
}

#[tokio::test]
async fn o9_a_cancel_is_learned_only_from_the_committed_finish() {
    let durable = open(&db("o9c"));
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-1").await;
    let op = handle.op();
    durable
        .write(move |tx| tx.finish(handle, Outcome::Cancelled(None)))
        .await
        .expect("finish cancelled");
    let record = durable.wait_outcome(op).await.expect("outcome");
    assert_eq!(record.state, OperationState::Cancelled);
}

#[tokio::test]
async fn o10_close_out_applies_only_to_its_state_and_read_revision() {
    let durable = open(&db("o10"));
    let fx = fixture(&durable).await;
    let mut handle = accept(&durable, fx, "op-1").await;
    let op = handle.op();
    for (from, close) in [
        (OperationState::Accepted, Close::Unknown),
        (OperationState::Committing, Close::Interrupted),
        (OperationState::Committing, Close::Expired),
        (OperationState::Succeeded, Close::Interrupted),
    ] {
        let error = durable
            .write(move |tx| tx.close_operation(op, from, 1, close))
            .await
            .expect_err("wrong pair");
        assert!(matches!(error, Error::Invalid(_)), "{from:?} {close:?}");
    }
    let error = durable
        .write(move |tx| tx.close_operation(op, OperationState::Accepted, 7, Close::Interrupted))
        .await
        .expect_err("stale revision");
    assert_eq!(
        error,
        Error::Conflict("operation changed since it was read")
    );
    handle = durable
        .write(move |tx| {
            tx.begin_effect(&mut handle, effect(b"k-1"))?;
            Ok(handle)
        })
        .await
        .expect("begin")
        .value;
    assert_eq!(handle.revision(), 2);
    let error = durable
        .write(move |tx| tx.close_operation(op, OperationState::Accepted, 1, Close::Interrupted))
        .await
        .expect_err("state changed");
    assert!(matches!(error, Error::Conflict(_)));
    let closed = durable
        .write(move |tx| tx.close_operation(op, OperationState::Committing, 2, Close::Unknown))
        .await
        .expect("close")
        .value;
    assert_eq!(closed.state, OperationState::Unknown);
}

#[tokio::test]
async fn o11_only_an_unknown_operation_is_reconciled() {
    let durable = open(&db("o11"));
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-1").await;
    let op = handle.op();
    let error = durable
        .write(move |tx| tx.reconcile_operation(op, 1, Outcome::Succeeded(None)))
        .await
        .expect_err("not unknown");
    assert!(matches!(error, Error::Conflict(_)));
}

#[tokio::test]
async fn o12_terminal_writes_are_never_refused_for_capacity() {
    // The writer carries no budget check on terminal writes: an operation
    // admitted with the largest reserve finishes, and so does one admitted
    // with none, whatever the live counters say.
    let durable = open(&db("o12"));
    let fx = fixture(&durable).await;
    for n in 0..50 {
        accept(&durable, fx, &format!("filler-{n}")).await;
    }
    let big = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                terminal_reserve: Some(u16::MAX),
                ..intent(fx, b"op-big")
            })
            .map(accepted)
        })
        .await
        .expect("accept")
        .value;
    let link = big.link();
    durable
        .write(move |tx| {
            let r = [member(fx)];
            tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))?;
            tx.finish(big, Outcome::Succeeded(None))
        })
        .await
        .expect("terminal write");
    let source =
        include_str!("../src/operations.rs").to_owned() + include_str!("../src/journal.rs");
    for budget in [
        "conversations::capacity",
        "fn budget",
        "QuotaExceeded",
        "journal_limit",
        "receipt_limit",
    ] {
        assert!(!source.contains(budget), "writer mentions {budget}");
    }
}

// ---- journal ----

#[tokio::test]
async fn j1_malformed_events_are_refused_before_any_statement() {
    let durable = open(&db("j1"));
    let fx = fixture(&durable).await;
    for change in 0..6 {
        let done = durable
            .write(move |tx| {
                let r = [member(fx)];
                let long = [1u8; 129];
                let mut e = event(fx, EventKind::ConnectionReplaced, None, &r);
                match change {
                    0 => e.body = Some(b""),
                    1 => e.resource.key = 0,
                    2 => e.observed_at = Some(0),
                    3 => e.recipients = &[],
                    4 => {
                        e.source = Some(Source {
                            kind: SourceKind::Provider,
                            correlation: &long,
                        })
                    }
                    _ => e.conversation = ConversationKey::from_external("cv_ff")?,
                }
                Ok(tx.append(&e))
            })
            .await
            .expect("job");
        assert!(
            matches!(done.value, Err(Error::Invalid(_))),
            "{change}: {:?}",
            done.value
        );
        assert_eq!(done.cost.data_statements(), 0, "{change}");
    }
    assert_eq!(journal_count(&durable, fx).await, 0);
}

#[tokio::test]
async fn j2_correlation_is_up_to_128_bytes_and_stored_binary() {
    let durable = open(&db("j2c"));
    let fx = fixture(&durable).await;
    let seq = durable
        .write(move |tx| {
            let r = [member(fx)];
            let correlation = [0xEEu8; 128];
            let mut e = event(fx, EventKind::ConnectionReplaced, None, &r);
            e.source = Some(Source {
                kind: SourceKind::Provider,
                correlation: &correlation,
            });
            tx.append(&e)
        })
        .await
        .expect("128 bytes")
        .value;
    let stored = durable
        .read(move |r| r.journal_after(fx.owner, 0, 10))
        .await
        .expect("read")
        .value;
    assert_eq!(stored[0].seq, seq);
    assert_eq!(stored[0].correlation, vec![0xEE; 128]);
    assert_eq!(stored[0].id(), event_id(seq));
}

#[tokio::test]
async fn j2_recipient_membership_must_match_the_basis() {
    let durable = open(&db("j2"));
    let fx = fixture(&durable).await;
    let cases = [
        (
            "epoch above membership",
            0,
            Error::Forbidden("recipient epoch is outside the membership"),
        ),
        (
            "epoch zero",
            1,
            Error::Forbidden("recipient epoch is outside the membership"),
        ),
        (
            "missing epoch",
            2,
            Error::Invalid("entry must name the recipient's membership"),
        ),
        (
            "no membership but named",
            3,
            Error::Forbidden("recipient has no active membership"),
        ),
        (
            "recipient twice",
            4,
            Error::Invalid("recipient named twice"),
        ),
    ];
    for (what, change, expected) in cases {
        let error = durable
            .write(move |tx| {
                let mut r = vec![member(fx)];
                match change {
                    0 => r[0].epoch = Some(3),
                    1 => r[0].epoch = Some(0),
                    2 => r[0].epoch = None,
                    3 => r[0].membership = None,
                    _ => r.push(member(fx)),
                }
                tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
            })
            .await
            .expect_err(what);
        assert_eq!(error, expected, "{what}");
    }
    // An earlier epoch of the same membership is kept; a recipient without
    // membership is delivered without one.
    durable
        .write(move |tx| {
            let mut r = [member(fx)];
            r[0].epoch = Some(1);
            tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))?;
            r[0].epoch = None;
            r[0].membership = None;
            tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
        })
        .await
        .expect("kept");
    let stored = durable
        .read(move |r| r.journal_after(fx.owner, 0, 10))
        .await
        .expect("read")
        .value;
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].recipient_epoch, Some(1));
    assert_eq!(stored[1].recipient_epoch, None);
}

#[tokio::test]
async fn j3_resource_revision_must_be_present_and_current() {
    let durable = open(&db("j3"));
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            let r = [member(fx)];
            let mut e = event(fx, EventKind::ConnectionReplaced, None, &r);
            e.resource_revision = 6;
            tx.append(&e)
        })
        .await
        .expect_err("stale revision");
    assert_eq!(
        error,
        Error::Conflict("resource revision is not the current one")
    );
    let error = durable
        .write(move |tx| {
            let r = [member(fx)];
            let mut e = event(fx, EventKind::ConnectionReplaced, None, &r);
            e.resource_revision = 0;
            e.basis.resource_revision = 0;
            tx.append(&e)
        })
        .await
        .expect_err("missing revision");
    assert_eq!(error, Error::Invalid("resource revision is required"));
    assert_eq!(journal_count(&durable, fx).await, 0);
}

#[tokio::test]
async fn j5_operation_events_name_their_operation_and_derive_provenance() {
    let durable = open(&db("j5"));
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            let r = [member(fx)];
            tx.append(&event(fx, EventKind::OperationCompleted, None, &r))
        })
        .await
        .expect_err("unlinked operation event");
    assert_eq!(
        error,
        Error::Invalid("operation entry must name its operation")
    );
    let handle = accept(&durable, fx, "op-1").await;
    let link = handle.link();
    durable
        .write(move |tx| {
            let r = [member(fx)];
            tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))
        })
        .await
        .expect("linked event");
    let stored = durable
        .read(move |r| r.journal_after(fx.owner, 0, 10))
        .await
        .expect("read")
        .value;
    assert_eq!(stored[0].op, Some(handle.op()));
    assert_eq!(stored[0].source_kind, SourceKind::OperationLedger);
    assert_eq!(stored[0].correlation, b"op-1".to_vec());
}

#[tokio::test]
async fn j6_a_fact_is_one_event_and_one_delivery_row_per_recipient() {
    let path = db("j6");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let recipients = durable
        .write(move |tx| {
            let mut r = vec![member(fx)];
            for n in 0..15 {
                let p = tx.principal(fx.tenant, &format!("viewer-{n}"))?;
                r.push(Recipient {
                    recipient: p,
                    epoch: None,
                    membership: None,
                });
            }
            Ok(r)
        })
        .await
        .expect("principals")
        .value;
    let done = durable
        .write(move |tx| tx.append(&event(fx, EventKind::ConnectionReplaced, None, &recipients)))
        .await
        .expect("append");
    assert_eq!(done.cost.data_statements(), 2);
    assert_eq!(count(&path, "durable_journal_events"), 1);
    assert_eq!(count(&path, "durable_journal_deliveries"), 16);
    assert_eq!(durable.counters().journal_deliveries, 16);
    assert_eq!(durable.counters().journal_events, 1);
}

// ---- external effects ----

fn effect(key: &[u8]) -> EffectIntent<'_> {
    EffectIntent {
        provider: Provider::SipInitial,
        idempotency_key: key,
        provider_ref: None,
    }
}

async fn begun(durable: &Durable, fx: Fixture, op: &str, key: &'static [u8]) -> EffectKey {
    let mut handle = accept(durable, fx, op).await;
    durable
        .write(move |tx| tx.begin_effect(&mut handle, effect(key)))
        .await
        .expect("begin")
        .value
}

#[tokio::test]
async fn e1_malformed_effect_is_refused() {
    let durable = open(&db("e1"));
    let fx = fixture(&durable).await;
    let mut handle = accept(&durable, fx, "op-1").await;
    let error = durable
        .write(move |tx| tx.begin_effect(&mut handle, effect(&[0u8; 129])))
        .await
        .expect_err("key too long");
    assert_eq!(error, Error::Invalid("idempotency_key"));
}

#[tokio::test]
async fn e2_begin_effect_writes_submitting_and_marks_the_operation_committing() {
    let path = db("e2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let mut handle = accept(&durable, fx, "op-1").await;
    let done = durable
        .write(move |tx| tx.begin_effect(&mut handle, effect(b"k-1")))
        .await
        .expect("begin");
    assert_eq!(done.cost.data_statements(), 2);
    let record = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!(record.state, OperationState::Committing);
    // Committed as Submitting before the write returned.
    let other = rusqlite::Connection::open(&path).expect("independent connection");
    let state: i64 = other
        .query_row(
            "SELECT state FROM durable_external_effects WHERE effect_k=?1",
            [done.value.get()],
            |r| r.get(0),
        )
        .expect("committed row");
    assert_eq!(state, EffectState::Submitting.code());
}

#[tokio::test]
async fn e3_an_effect_key_is_never_submitted_twice() {
    let durable = open(&db("e3"));
    let fx = fixture(&durable).await;
    let first = begun(&durable, fx, "op-1", b"k-1").await;
    let mut handle = accept(&durable, fx, "op-2").await;
    let error = durable
        .write(move |tx| tx.begin_effect(&mut handle, effect(b"k-1")))
        .await
        .expect_err("same provider key");
    assert_eq!(
        error,
        Error::Conflict("external effect was already submitted")
    );
    durable
        .write(move |tx| tx.settle_effect(first, Settlement::Failed, None))
        .await
        .expect("settle");
    let mut handle = accept(&durable, fx, "op-3").await;
    let error = durable
        .write(move |tx| tx.begin_effect(&mut handle, effect(b"k-1")))
        .await
        .expect_err("resubmission after settle");
    assert!(matches!(error, Error::Conflict(_)));
}

#[tokio::test]
async fn e4_settle_once() {
    let durable = open(&db("e4"));
    let fx = fixture(&durable).await;
    let fx_key = begun(&durable, fx, "op-1", b"k-1").await;
    durable
        .write(move |tx| tx.settle_effect(fx_key, Settlement::Confirmed, Some("ref-1")))
        .await
        .expect("settle");
    for settlement in [Settlement::Confirmed, Settlement::Failed] {
        let error = durable
            .write(move |tx| tx.settle_effect(fx_key, settlement, None))
            .await
            .expect_err("second settle");
        assert_eq!(error, Error::Conflict("external effect is already settled"));
    }
}

#[tokio::test]
async fn e6_known_provider_reference_is_never_replaced_even_if_the_error_is_ignored() {
    let durable = open(&db("e6"));
    let fx = fixture(&durable).await;
    let mut handle = accept(&durable, fx, "op-1").await;
    let fx_key = durable
        .write(move |tx| {
            tx.begin_effect(
                &mut handle,
                EffectIntent {
                    provider_ref: Some("ref-1"),
                    ..effect(b"k-1")
                },
            )
        })
        .await
        .expect("begin")
        .value;
    let error = durable
        .write(move |tx| {
            let _ignored = tx.settle_effect(fx_key, Settlement::Confirmed, Some("ref-2"));
            Ok(())
        })
        .await
        .expect_err("poisoned");
    assert_eq!(
        error,
        Error::Conflict("provider reference is already known")
    );
    let stored = durable
        .read(move |r| r.effect(fx_key))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(stored.state, EffectState::Submitting);
    assert_eq!(stored.provider_ref.as_deref(), Some("ref-1"));
}

#[tokio::test]
async fn e7_settling_an_unknown_effect_is_not_found() {
    let durable = open(&db("e7"));
    let error = durable
        .write(|tx| {
            tx.settle_effect(
                EffectKey::from_external("fx_9")?,
                Settlement::Confirmed,
                None,
            )
        })
        .await
        .expect_err("unknown id");
    assert_eq!(error, Error::NotFound);
}

#[tokio::test]
async fn e8_close_out_never_touches_an_attempt_of_this_process() {
    let durable = open(&db("e8"));
    let fx = fixture(&durable).await;
    let fx_key = begun(&durable, fx, "op-1", b"k-1").await;
    let current = durable.owner_epoch();
    let error = durable
        .write(move |tx| tx.close_effect_unknown(fx_key, current))
        .await
        .expect_err("own epoch");
    assert!(matches!(error, Error::Invalid(_)));
    let error = durable
        .write(move |tx| tx.close_effect_unknown(fx_key, 42))
        .await
        .expect_err("epoch differs from the row");
    assert!(matches!(error, Error::Conflict(_)));
}

// ---- call records ----

fn answered(fx: Fixture, call_id: &str, answered_at: i64) -> CallAnswered<'_> {
    CallAnswered {
        call_id,
        tenant: fx.tenant,
        conversation: fx.conversation,
        session: Some(fx.session),
        operation: None,
        parent: None,
        direction: Direction::Inbound,
        from_uri: "sip:+15550100@example.test",
        to_uri: "sip:+15550199@example.test",
        answered_at,
    }
}

#[tokio::test]
async fn c1_malformed_call_is_refused() {
    let durable = open(&db("c1"));
    let fx = fixture(&durable).await;
    for what in ["call_id", "answered_at", "parent"] {
        let error = durable
            .write(move |tx| {
                let mut call = answered(fx, "call-1", 1_000);
                match what {
                    "call_id" => call.call_id = "",
                    "answered_at" => call.answered_at = 0,
                    _ => call.parent = Some(CallKey::from_external("cl_5")?),
                }
                tx.call_answered(call)
            })
            .await
            .expect_err(what);
        assert!(matches!(error, Error::Invalid(_)), "{what}");
    }
}

#[tokio::test]
async fn c2_call_id_is_plain_text_and_every_answered_leg_appends() {
    let path = db("c2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let (first, consult) = durable
        .write(move |tx| {
            let first = tx.call_answered(answered(fx, "call-1", 1_000))?;
            // A consult leg sharing the Call-ID is its own row.
            let consult = tx.call_answered(CallAnswered {
                parent: Some(first.call()),
                ..answered(fx, "call-1", 1_500)
            })?;
            Ok((first, consult))
        })
        .await
        .expect("answers")
        .value;
    assert_ne!(first.call(), consult.call());
    let record = durable
        .read(move |r| r.call(consult.call()))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.parent, Some(first.call()));
    assert_eq!(count(&path, "durable_call_answers"), 2);
    durable.close();
    let c = rusqlite::Connection::open(&path).expect("open");
    let indexes: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM pragma_index_list('durable_call_answers')",
            [],
            |r| r.get(0),
        )
        .expect("indexes");
    assert_eq!(indexes, 0, "no index, UNIQUE or otherwise, on call_id");
}

#[tokio::test]
async fn c3_a_call_ends_once_with_one_insert_and_never_before_its_answer() {
    let path = db("c3");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let call = durable
        .write(move |tx| tx.call_answered(answered(fx, "call-1", 5_000)))
        .await
        .expect("answer")
        .value;
    let error = durable
        .write(move |tx| tx.call_ended(call, 4_000, EndReason::Hangup))
        .await
        .expect_err("before answer");
    assert_eq!(error, Error::Invalid("call cannot end before its answer"));
    let done = durable
        .write(move |tx| tx.call_ended(call, 6_000, EndReason::Hangup))
        .await
        .expect("end");
    assert_eq!(done.cost.data_statements(), 1);
    let error = durable
        .write(move |tx| tx.call_ended(call, 7_000, EndReason::Hangup))
        .await
        .expect_err("second end");
    assert_eq!(error, Error::Conflict("call has already ended"));
    let record = durable
        .read(move |r| r.call(call.call()))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.ended_at, Some(6_000));
    assert_eq!(record.end_reason, Some(EndReason::Hangup));
    assert_eq!(count(&path, "durable_call_ends"), 1);
}

// ---- dictionaries ----

#[tokio::test]
async fn d1_the_name_map_holds_only_live_entries_and_a_miss_is_one_read() {
    let durable = open(&db("d1"));
    let fx = fixture(&durable).await;
    assert_eq!(
        durable.live_sizes().await.expect("sizes"),
        LiveSizes {
            tenants: 1,
            principals: 1,
            conversations: 0
        }
    );
    // A hit: no statement, one more pin.
    let hit = durable
        .write(move |tx| tx.principal(fx.tenant, "identity-1"))
        .await
        .expect("hit");
    assert_eq!(hit.value, fx.owner);
    assert_eq!(hit.cost.data_statements(), 0);
    // Releasing both pins empties the map entry.
    durable
        .release(vec![Pin::Principal(fx.owner), Pin::Principal(fx.owner)])
        .await
        .expect("release");
    assert_eq!(durable.live_sizes().await.expect("sizes").principals, 0);
    // A miss on an existing name: exactly one indexed read, no write.
    let miss = durable
        .write(move |tx| tx.principal(fx.tenant, "identity-1"))
        .await
        .expect("miss");
    assert_eq!(miss.value, fx.owner);
    assert_eq!(miss.cost.data_statements(), 1);
    // A new name: one read, one INSERT.
    let new = durable
        .write(move |tx| tx.principal(fx.tenant, "identity-2"))
        .await
        .expect("new");
    assert_eq!(new.cost.data_statements(), 2);
    // Many transient principals, each released, leave nothing behind.
    for n in 0..100 {
        let p = durable
            .write(move |tx| tx.principal(fx.tenant, &format!("transient-{n}")))
            .await
            .expect("transient")
            .value;
        durable
            .release(vec![Pin::Principal(p)])
            .await
            .expect("release");
    }
    assert_eq!(durable.live_sizes().await.expect("sizes").principals, 2);
}

#[tokio::test]
async fn d2_a_rolled_back_job_leaves_no_map_entry_or_key_gap() {
    let path = db("d2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            tx.principal(fx.tenant, "ghost")?;
            Err::<(), _>(Error::Invalid("caller gave up"))
        })
        .await
        .expect_err("rolled back");
    assert_eq!(error, Error::Invalid("caller gave up"));
    assert_eq!(durable.live_sizes().await.expect("sizes").principals, 1);
    let next = durable
        .write(move |tx| tx.principal(fx.tenant, "real"))
        .await
        .expect("next")
        .value;
    assert_eq!(next.get(), fx.owner.get() + 1, "keys stay dense");
}

// ---- membership ----

fn write(fx: Fixture, principal: PrincipalKey, base_revision: u64) -> MemberWrite {
    MemberWrite {
        conversation: fx.conversation,
        principal,
        base_revision,
    }
}

#[tokio::test]
async fn m2_a_stale_base_revision_is_refused_with_a_typed_error() {
    let durable = open(&db("m2"));
    let fx = fixture(&durable).await;
    let revision = durable
        .write(move |tx| tx.member_admit(write(fx, fx.owner, 0), Role::Owner, 1))
        .await
        .expect("admit")
        .value;
    assert_eq!(revision, 1);
    let error = durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 0), Role::Member))
        .await
        .expect_err("stale");
    assert_eq!(error, Error::Stale { current: 1 });
    // Loaded: the check is answered from memory, with no read.
    let snapshot = durable
        .load_conversation(fx.conversation)
        .await
        .expect("load");
    assert_eq!(snapshot.value.revision, 1);
    assert_eq!(snapshot.cost.data_statements(), 3, "one query per table");
    let error = durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 0), Role::Member))
        .await
        .expect_err("stale while loaded");
    assert_eq!(error, Error::Stale { current: 1 });
    let done = durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 1), Role::Moderator))
        .await
        .expect("current");
    assert_eq!(done.value, 2);
    assert_eq!(done.cost.data_statements(), 2, "record + revision");
    // A rolled-back write restores the in-memory revision.
    let error = durable
        .write(move |tx| {
            tx.member_role(write(fx, fx.owner, 2), Role::Member)?;
            Err::<(), _>(Error::Invalid("caller gave up"))
        })
        .await
        .expect_err("rolled back");
    assert_eq!(error, Error::Invalid("caller gave up"));
    durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 2), Role::Member))
        .await
        .expect("revision 2 is still current");
}

#[tokio::test]
async fn m3_admission_depart_and_return_follow_the_epoch() {
    let durable = open(&db("m3"));
    let fx = fixture(&durable).await;
    durable
        .write(move |tx| tx.member_admit(write(fx, fx.owner, 0), Role::Member, 1))
        .await
        .expect("admit");
    let error = durable
        .write(move |tx| tx.member_admit(write(fx, fx.owner, 1), Role::Member, 2))
        .await
        .expect_err("already active");
    assert!(matches!(error, Error::Conflict(_)));
    durable
        .write(move |tx| tx.member_depart(write(fx, fx.owner, 1)))
        .await
        .expect("depart");
    let error = durable
        .write(move |tx| tx.member_depart(write(fx, fx.owner, 2)))
        .await
        .expect_err("not active");
    assert!(matches!(error, Error::Conflict(_)));
    let error = durable
        .write(move |tx| tx.member_admit(write(fx, fx.owner, 2), Role::Member, 1))
        .await
        .expect_err("epoch not newer");
    assert!(matches!(error, Error::Conflict(_)));
    durable
        .write(move |tx| tx.member_admit(write(fx, fx.owner, 2), Role::Member, 2))
        .await
        .expect("return at epoch 2");
    let snapshot = durable
        .load_conversation(fx.conversation)
        .await
        .expect("load")
        .value;
    assert_eq!(snapshot.revision, 3);
    assert_eq!(
        snapshot.members,
        vec![Member {
            principal: fx.owner,
            role: Role::Member,
            epoch: 2,
            active: true
        }]
    );
}

#[tokio::test]
async fn m4_a_principal_of_another_tenant_is_refused() {
    let durable = open(&db("m4"));
    let fx = fixture(&durable).await;
    let stranger = durable
        .write(|tx| {
            let other = tx.tenant("tenant-2")?;
            tx.principal(other, "identity-1")
        })
        .await
        .expect("stranger")
        .value;
    let error = durable
        .write(move |tx| tx.member_admit(write(fx, stranger, 0), Role::Member, 1))
        .await
        .expect_err("foreign tenant");
    assert_eq!(
        error,
        Error::Forbidden("principal belongs to another tenant")
    );
}

#[tokio::test]
async fn m6_invitations_close_once_and_expiry_is_computed() {
    let durable = open(&db("m6"));
    let fx = fixture(&durable).await;
    let soon = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64
        + 300;
    let error = durable
        .write(move |tx| tx.invitation_issue(write(fx, fx.owner, 0), Role::Member, 1_000))
        .await
        .expect_err("already expired");
    assert_eq!(error, Error::Invalid("invitation expiry"));
    let (invite, revision) = durable
        .write(move |tx| tx.invitation_issue(write(fx, fx.owner, 0), Role::Member, soon))
        .await
        .expect("issue")
        .value;
    let (later, revision) = durable
        .write(move |tx| {
            tx.invitation_issue(write(fx, fx.owner, revision), Role::Observer, soon + 60_000)
        })
        .await
        .expect("issue")
        .value;
    let revision = durable
        .write(move |tx| {
            tx.invitation_close(
                later,
                write(fx, fx.owner, revision),
                InvitationState::Rejected,
            )
        })
        .await
        .expect("reject")
        .value;
    let error = durable
        .write(move |tx| {
            tx.invitation_close(
                later,
                write(fx, fx.owner, revision),
                InvitationState::Accepted,
            )
        })
        .await
        .expect_err("closed once");
    assert_eq!(error, Error::Conflict("invitation is not pending"));
    // After expires_at passes, the pending invitation is not loaded and
    // cannot be accepted; nothing wrote an "expired" state.
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let snapshot = durable
        .load_conversation(fx.conversation)
        .await
        .expect("load")
        .value;
    assert!(snapshot.invitations.is_empty());
    let error = durable
        .write(move |tx| {
            tx.invitation_close(
                invite,
                write(fx, fx.owner, revision),
                InvitationState::Accepted,
            )
        })
        .await
        .expect_err("expired");
    assert_eq!(error, Error::Conflict("invitation is not pending"));
    durable
        .write(move |tx| {
            tx.invitation_close(
                invite,
                write(fx, fx.owner, revision),
                InvitationState::Revoked,
            )
        })
        .await
        .expect("an expired invitation may still be revoked");
}

#[tokio::test]
async fn m8_the_load_refuses_a_conversation_beyond_its_bounds() {
    let durable = open(&db("m8"));
    let fx = fixture(&durable).await;
    durable
        .write(move |tx| {
            let mut revision = 0;
            for n in 0..=256u32 {
                let p = tx.principal(fx.tenant, &format!("member-{n}"))?;
                revision = tx.member_admit(write(fx, p, revision), Role::Member, 1)?;
            }
            Ok(())
        })
        .await
        .expect("257 members");
    let error = durable
        .load_conversation(fx.conversation)
        .await
        .expect_err("over bounds");
    assert_eq!(
        error,
        Error::Invalid("conversation exceeds the load bounds")
    );
    assert_eq!(durable.live_sizes().await.expect("sizes").conversations, 0);
}

// ---- worker and group commit ----

#[tokio::test]
async fn w1_a_failing_job_does_not_fail_the_others_in_its_group() {
    let path = db("w1");
    let durable = std::sync::Arc::new(open(&path));
    let fx = fixture(&durable).await;
    let (hold, release) = std::sync::mpsc::channel::<()>();
    // Block the worker so the next jobs queue up and drain as one group.
    let blocker = durable
        .try_write(move |_tx| {
            let _ = release.recv();
            Ok(())
        })
        .expect("blocker");
    let mut pending = Vec::new();
    for n in 0..10 {
        let id = format!("op-{n}").into_bytes();
        let job = durable
            .try_write(move |tx| {
                let handle = tx.accept(intent(fx, &id)).map(accepted)?;
                if n % 3 == 0 {
                    // Fails after its INSERT ran: only its savepoint rolls back.
                    return Err(Error::Invalid("job failed"));
                }
                Ok(handle)
            })
            .expect("queued");
        pending.push((n, job));
    }
    hold.send(()).expect("release");
    blocker.wait().await.expect("blocker");
    let mut committed = 0;
    for (n, job) in pending {
        match job.wait().await {
            Ok(done) => {
                assert!(n % 3 != 0);
                assert!(done.group > 1, "drained as a group: {}", done.group);
                committed += 1;
            }
            Err(error) => {
                assert_eq!(n % 3, 0);
                assert_eq!(error, Error::Invalid("job failed"));
            }
        }
    }
    assert_eq!(committed, 6);
    assert_eq!(count(&path, "durable_operations"), 6);
    assert_eq!(durable.counters().live_operations, 6);
    // Keys stayed dense across the rolled-back savepoints.
    let c = rusqlite::Connection::open(&path).expect("open");
    let max: i64 = c
        .query_row("SELECT max(op_k) FROM durable_operations", [], |r| r.get(0))
        .expect("max");
    assert_eq!(max, 6);
}

#[tokio::test]
async fn w2_a_group_stops_at_the_byte_cap_without_a_hold_timer() {
    let path = db("w2");
    let durable = std::sync::Arc::new(
        Durable::open(
            &path,
            Config {
                group_bytes: 1,
                ..metered()
            },
        )
        .expect("open"),
    );
    let fx = fixture(&durable).await;
    let (hold, release) = std::sync::mpsc::channel::<()>();
    let blocker = durable
        .try_write(move |_tx| {
            let _ = release.recv();
            Ok(())
        })
        .expect("blocker");
    let jobs: Vec<_> = (0..4)
        .map(|n| {
            let id = format!("op-{n}").into_bytes();
            durable
                .try_write(move |tx| tx.accept(intent(fx, &id)).map(|_| ()))
                .expect("queued")
        })
        .collect();
    hold.send(()).expect("release");
    blocker.wait().await.expect("blocker");
    for job in jobs {
        // Each job exceeds the 1-byte cap, so each commits its transaction.
        // The blocker (no bytes) may share the first transaction.
        assert!(job.wait().await.expect("job").group <= 2);
    }
}

#[tokio::test]
async fn w3_waiters_are_woken_by_the_commit_not_by_polling() {
    let durable = std::sync::Arc::new(open(&db("wake")));
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-1").await;
    let op = handle.op();
    let waiting = {
        let durable = durable.clone();
        tokio::spawn(async move { durable.wait_outcome(op).await })
    };
    let journal = {
        let durable = durable.clone();
        tokio::spawn(async move { durable.wait_journal(fx.owner, 0).await })
    };
    tokio::task::yield_now().await;
    let link = handle.link();
    durable
        .write(move |tx| {
            let r = [member(fx)];
            tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))?;
            tx.finish(handle, Outcome::Succeeded(None))
        })
        .await
        .expect("finish");
    let record = waiting.await.expect("join").expect("outcome");
    assert_eq!(record.state, OperationState::Succeeded);
    let entries = journal.await.expect("join").expect("journal");
    assert_eq!(entries.len(), 1);
    let error = durable
        .wait_outcome(OpKey::from_external("op_99").expect("key"))
        .await
        .expect_err("unknown");
    assert_eq!(error, Error::NotFound);
}

#[tokio::test]
async fn w4_a_full_queue_refuses_try_write_instead_of_waiting() {
    let durable = Durable::open(
        &db("busy"),
        Config {
            queue: 1,
            ..metered()
        },
    )
    .expect("open");
    let (hold, release) = std::sync::mpsc::channel::<()>();
    let first = durable
        .try_write(move |_tx| {
            let _ = release.recv();
            Ok(())
        })
        .expect("first");
    let mut refused = false;
    let mut queued = Vec::new();
    for _ in 0..1000 {
        match durable.try_write(|_tx| Ok(())) {
            Ok(job) => queued.push(job),
            Err(Error::Busy) => {
                refused = true;
                break;
            }
            Err(other) => panic!("{other:?}"),
        }
    }
    assert!(refused, "a bounded queue refuses once full");
    hold.send(()).expect("release");
    first.wait().await.expect("first completes");
    for job in queued {
        job.wait().await.expect("queued completes");
    }
}
