//! One counter-test for each writer rule: the rule refuses, and a refused
//! change leaves nothing behind.
mod common;
use common::*;
use connect_durable::*;

async fn journal_count(durable: &Durable) -> usize {
    durable
        .read(|r| r.journal_after("identity-1", 0, 1000).map(|e| e.len()))
        .await
        .expect("read")
        .value
}

// ---- operations ----

type MakeIntent = Box<dyn Fn(&OperationKey) -> AcceptIntent<'_> + Send>;

#[tokio::test]
async fn o1_to_o4_malformed_accept_is_refused() {
    let durable = open(&db("o1"));
    let cases: Vec<(&str, MakeIntent)> = vec![
        ("operation_id", Box::new(intent)),
        (
            "command_type",
            Box::new(|k| AcceptIntent {
                command_type: "Connection Replace",
                ..intent(k)
            }),
        ),
        (
            "digest",
            Box::new(|k| AcceptIntent {
                digest: "abc",
                ..intent(k)
            }),
        ),
        (
            "intent_json",
            Box::new(|k| AcceptIntent {
                intent_json: Some("{not json"),
                ..intent(k)
            }),
        ),
        (
            "conversation_id",
            Box::new(|k| AcceptIntent {
                conversation_id: Some(""),
                ..intent(k)
            }),
        ),
    ];
    for (what, make) in cases {
        let key = if what == "operation_id" {
            key("")
        } else {
            key("op-1")
        };
        let error = durable
            .write(move |tx| tx.accept(make(&key)).map(|_| ()))
            .await
            .expect_err(what);
        assert!(matches!(error, Error::Invalid(_)), "{what}: {error:?}");
    }
    let stored = durable
        .read(|r| r.operation(&key("op-1")))
        .await
        .expect("read")
        .value;
    assert_eq!(stored, None);
}

#[tokio::test]
async fn o5_same_operation_id_with_another_digest_conflicts() {
    let durable = open(&db("o5"));
    let _open = accept(&durable, "op-1").await;
    let key = key("op-1");
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                digest: OTHER_DIGEST,
                ..intent(&key)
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
    let durable = open(&db("o6"));
    let handle = accept(&durable, "op-1").await;
    durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some(r#"{"ok":true}"#))))
        .await
        .expect("finish");
    let key = key("op-1");
    let done = durable
        .write(move |tx| tx.accept(intent(&key)))
        .await
        .expect("replay");
    let Accept::Replay(record) = done.value else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Succeeded);
    assert_eq!(record.outcome_json.as_deref(), Some(r#"{"ok":true}"#));
    // The replay read the row; it wrote nothing (one INSERT that did nothing,
    // one SELECT).
    assert_eq!(done.cost.data_statements(), 2);
}

#[tokio::test]
async fn o6_replay_of_an_open_operation_returns_it_open() {
    let durable = open(&db("o6open"));
    let _handle = accept(&durable, "op-1").await;
    let key = key("op-1");
    let done = durable
        .write(move |tx| tx.accept(intent(&key)))
        .await
        .expect("replay");
    let Accept::Replay(record) = done.value else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Accepted);
}

#[tokio::test]
async fn o8_finish_of_an_attempt_that_is_no_longer_open_conflicts() {
    let path = db("o8");
    let durable = open(&path);
    let stale = accept(&durable, "op-1").await;
    durable.close();
    // Restart closes the attempt the handle names.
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
        .read(|r| r.operation(&key("op-1")))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(record.code.as_deref(), Some(INTERRUPTED));
}

#[tokio::test]
async fn o8_finish_from_a_newer_attempt_refuses_the_older_handle() {
    let path = db("o8b");
    let durable = open(&path);
    let first = accept(&durable, "op-1").await;
    durable.close();
    let durable = open(&path);
    recover(&durable).await;
    let second = accept(&durable, "op-1").await;
    assert_eq!(second.attempt(), 2);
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
    for (n, code) in [INTERRUPTED, EXPIRED, "Not A Token"].into_iter().enumerate() {
        let handle = accept(&durable, &format!("op-{n}")).await;
        let error = durable
            .write(move |tx| {
                tx.finish(
                    handle,
                    Outcome::Failed {
                        code,
                        outcome_json: None,
                    },
                )
            })
            .await
            .expect_err(code);
        assert!(matches!(error, Error::Invalid(_)), "{code}: {error:?}");
    }
}

#[tokio::test]
async fn o10_close_out_applies_only_to_its_state_and_read_revision() {
    let durable = open(&db("o10"));
    let handle = accept(&durable, "op-1").await;
    let record_id = handle.record_id();
    // Unknown closes only Committing; Interrupted and Expired only Accepted.
    for (from, close) in [
        (OperationState::Accepted, Close::Unknown),
        (OperationState::Committing, Close::Interrupted),
        (OperationState::Committing, Close::Expired),
        (OperationState::Succeeded, Close::Interrupted),
    ] {
        let error = durable
            .write(move |tx| tx.close_operation(record_id, from, 1, close))
            .await
            .expect_err("wrong pair");
        assert!(matches!(error, Error::Invalid(_)), "{from:?} {close:?}");
    }
    let error = durable
        .write(move |tx| {
            tx.close_operation(record_id, OperationState::Accepted, 7, Close::Interrupted)
        })
        .await
        .expect_err("stale revision");
    assert_eq!(
        error,
        Error::Conflict("operation changed since it was read")
    );
    // Committing raised the revision, so a close-out read before it conflicts.
    let handle = std::sync::Arc::new(handle);
    let h = handle.clone();
    durable
        .write(move |tx| {
            tx.begin_effect(
                &h,
                EffectIntent {
                    id: "fx-1",
                    provider: "sip-initial",
                    idempotency_key: "k-1",
                    provider_ref: None,
                },
            )
        })
        .await
        .expect("begin");
    let error = durable
        .write(move |tx| {
            tx.close_operation(record_id, OperationState::Accepted, 1, Close::Interrupted)
        })
        .await
        .expect_err("state changed");
    assert!(matches!(error, Error::Conflict(_)));
    let record = durable
        .read(|r| r.operation(&key("op-1")))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.state, OperationState::Committing);
    assert_eq!(record.revision, 2);
    let closed = durable
        .write(move |tx| {
            tx.close_operation(record_id, OperationState::Committing, 2, Close::Unknown)
        })
        .await
        .expect("close")
        .value;
    assert_eq!(closed.state, OperationState::Unknown);
}

#[tokio::test]
async fn o10_an_expired_accepted_operation_fails_expired_and_is_not_retried() {
    let path = db("o10e");
    let durable = open(&path);
    let k = key("op-1");
    durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                expires_at: Some(1_000),
                ..intent(&k)
            })
            .map(|_| ())
        })
        .await
        .expect("accept");
    durable.close();
    let durable = open(&path);
    let (closed, _) = recover(&durable).await;
    assert_eq!(closed[0].code.as_deref(), Some(EXPIRED));
    let k = key("op-1");
    let replay = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                expires_at: Some(1_000),
                ..intent(&k)
            })
        })
        .await
        .expect("retry")
        .value;
    assert!(matches!(replay, Accept::Replay(ref r) if r.state == OperationState::Failed));
}

#[tokio::test]
async fn o11_only_an_unknown_operation_is_reconciled() {
    let durable = open(&db("o11"));
    let handle = accept(&durable, "op-1").await;
    let record_id = handle.record_id();
    let error = durable
        .write(move |tx| tx.reconcile_operation(record_id, 1, Outcome::Succeeded(None)))
        .await
        .expect_err("not unknown");
    assert!(matches!(error, Error::Conflict(_)));
}

#[tokio::test]
async fn o4_malformed_outcome_is_refused_and_the_operation_stays_open() {
    let durable = open(&db("o4"));
    let handle = accept(&durable, "op-1").await;
    let error = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some("not json"))))
        .await
        .expect_err("bad outcome");
    assert_eq!(error, Error::Invalid("outcome_json"));
    let record = durable
        .read(|r| r.operation(&key("op-1")))
        .await
        .expect("read")
        .value;
    assert_eq!(record.map(|r| r.state), Some(OperationState::Accepted));
}

// ---- journal ----

#[tokio::test]
async fn j1_malformed_entries_are_refused() {
    let durable = open(&db("j1"));
    for (what, change) in [
        ("id", 0),
        ("kind", 1),
        ("body", 2),
        ("resource", 3),
        ("observed_at", 4),
        ("source", 5),
    ] {
        let error = durable
            .write(move |tx| {
                let mut e = entry("j-1", None);
                match change {
                    0 => e.id = "",
                    1 => e.kind = "Connection Replaced",
                    2 => e.body_json = Some("{"),
                    3 => e.resource.id = "",
                    4 => e.observed_at = Some(0),
                    _ => {
                        e.source = Some(Source {
                            kind: "connect-journal",
                            correlation_id: "",
                        })
                    }
                }
                tx.append(&[e])
            })
            .await
            .expect_err(what);
        assert!(matches!(error, Error::Invalid(_)), "{what}: {error:?}");
    }
    assert_eq!(journal_count(&durable).await, 0);
}

#[tokio::test]
async fn j2_recipient_membership_must_match_the_basis() {
    let durable = open(&db("j2"));
    let cases = [
        (
            "other participant",
            0,
            Error::Forbidden("recipient participant is not the active one"),
        ),
        (
            "epoch above membership",
            1,
            Error::Forbidden("recipient epoch is outside the membership"),
        ),
        (
            "epoch zero",
            2,
            Error::Forbidden("recipient epoch is outside the membership"),
        ),
        (
            "missing membership",
            3,
            Error::Invalid("entry must name the recipient's membership"),
        ),
        (
            "no membership but named",
            4,
            Error::Forbidden("recipient has no active membership"),
        ),
    ];
    for (what, change, expected) in cases {
        let error = durable
            .write(move |tx| {
                let mut e = entry("j-1", None);
                match change {
                    0 => e.recipient_participant_id = Some("p-2"),
                    1 => e.recipient_epoch = Some(3),
                    2 => e.recipient_epoch = Some(0),
                    3 => e.recipient_epoch = None,
                    _ => e.basis.membership = None,
                }
                tx.append(&[e])
            })
            .await
            .expect_err(what);
        assert_eq!(error, expected, "{what}");
    }
    // An earlier epoch of the same membership is kept, as the old append kept it.
    durable
        .write(|tx| {
            let mut e = entry("j-earlier", None);
            e.recipient_epoch = Some(1);
            tx.append(&[e])
        })
        .await
        .expect("earlier epoch");
    // A recipient without membership appends without naming one.
    durable
        .write(|tx| {
            let mut e = entry("j-outside", None);
            e.basis.membership = None;
            e.recipient_participant_id = None;
            e.recipient_epoch = None;
            tx.append(&[e])
        })
        .await
        .expect("no membership");
    assert_eq!(journal_count(&durable).await, 2);
}

#[tokio::test]
async fn j3_resource_revision_must_be_present_and_current() {
    let durable = open(&db("j3"));
    let error = durable
        .write(|tx| {
            let mut e = entry("j-1", None);
            e.resource_revision = 6;
            tx.append(&[e])
        })
        .await
        .expect_err("stale revision");
    assert_eq!(
        error,
        Error::Conflict("resource revision is not the current one")
    );
    let error = durable
        .write(|tx| {
            let mut e = entry("j-1", None);
            e.resource_revision = 0;
            e.basis.resource_revision = 0;
            tx.append(&[e])
        })
        .await
        .expect_err("missing revision");
    assert_eq!(error, Error::Invalid("resource revision is required"));
    assert_eq!(journal_count(&durable).await, 0);
}

#[tokio::test]
async fn j5_operation_entries_name_their_operation_and_carry_its_id() {
    let durable = open(&db("j5"));
    let error = durable
        .write(|tx| {
            let mut e = entry("j-1", None);
            e.kind = "operation_completed";
            tx.append(&[e])
        })
        .await
        .expect_err("unlinked operation entry");
    assert_eq!(
        error,
        Error::Invalid("operation entry must name its operation")
    );
    let handle = accept(&durable, "op-1").await;
    let link = handle.link();
    durable
        .write(move |tx| {
            let mut e = entry("j-2", Some(&link));
            e.kind = "operation_completed";
            tx.append(&[e])
        })
        .await
        .expect("linked entry");
    let stored = durable
        .read(|r| r.journal_after("identity-1", 0, 10))
        .await
        .expect("read")
        .value;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].operation_id.as_deref(), Some("op-1"));
    assert_eq!(stored[0].operation_record_id, Some(handle.record_id()));
    // J8: provenance derived as the old append derived it.
    assert_eq!(stored[0].source_kind, "operation-ledger");
    assert_eq!(stored[0].correlation_id, "op-1");
}

#[tokio::test]
async fn j9_duplicate_entry_id_conflicts_and_rolls_back_the_whole_transaction() {
    let durable = open(&db("j9"));
    durable
        .write(|tx| tx.append(&[entry("j-1", None)]))
        .await
        .expect("first");
    let error = durable
        .write(|tx| {
            tx.accept(intent(&key("op-1")))?;
            tx.append(&[entry("j-1", None)])
        })
        .await
        .expect_err("duplicate");
    assert_eq!(error, Error::Conflict("journal entry ID already exists"));
    assert_eq!(journal_count(&durable).await, 1);
    let record = durable
        .read(|r| r.operation(&key("op-1")))
        .await
        .expect("read")
        .value;
    assert_eq!(
        record, None,
        "the accept in the refused transaction rolled back"
    );
}

#[tokio::test]
async fn j6_one_bad_entry_refuses_the_batch_before_any_insert() {
    let durable = open(&db("j6"));
    let done = durable
        .write(|tx| {
            let mut bad = entry("j-2", None);
            bad.resource_revision = 1;
            let result = tx.append(&[entry("j-1", None), bad]);
            Ok(result)
        })
        .await
        .expect("transaction");
    assert!(done.value.is_err());
    assert_eq!(
        done.cost.data_statements(),
        0,
        "checks run before the INSERT"
    );
    assert_eq!(journal_count(&durable).await, 0);
}

#[tokio::test]
async fn j7_sequences_are_ordered_across_batches() {
    let durable = open(&db("j7"));
    let ids: Vec<String> = (0..40).map(|i| format!("j-{i}")).collect();
    let done = durable
        .write(move |tx| {
            let entries: Vec<_> = ids.iter().map(|id| entry(id, None)).collect();
            tx.append(&entries)
        })
        .await
        .expect("append");
    assert_eq!(done.value.len(), 40);
    assert!(done.value.windows(2).all(|w| w[0] < w[1]));
    // 40 rows in batches of 16: three INSERTs.
    assert_eq!(done.cost.data_statements(), 3);
}

// ---- external effects ----

fn effect(id: &str) -> EffectIntent<'_> {
    EffectIntent {
        id,
        provider: "sip-initial",
        idempotency_key: id,
        provider_ref: None,
    }
}

#[tokio::test]
async fn e1_malformed_effect_is_refused() {
    let durable = open(&db("e1"));
    let handle = std::sync::Arc::new(accept(&durable, "op-1").await);
    for what in ["id", "provider"] {
        let h = handle.clone();
        let error = durable
            .write(move |tx| {
                let mut e = effect("fx-1");
                if what == "id" {
                    e.id = ""
                } else {
                    e.provider = "SIP"
                }
                tx.begin_effect(&h, e)
            })
            .await
            .expect_err(what);
        assert!(matches!(error, Error::Invalid(_)), "{what}");
    }
}

#[tokio::test]
async fn e3_an_effect_key_is_never_submitted_twice() {
    let durable = open(&db("e3"));
    let handle = std::sync::Arc::new(accept(&durable, "op-1").await);
    let h = handle.clone();
    durable
        .write(move |tx| tx.begin_effect(&h, effect("fx-1")))
        .await
        .expect("begin");
    let h = handle.clone();
    let error = durable
        .write(move |tx| {
            tx.begin_effect(
                &h,
                EffectIntent {
                    id: "fx-2",
                    ..effect("fx-1")
                },
            )
        })
        .await
        .expect_err("same provider key");
    assert_eq!(
        error,
        Error::Conflict("external effect was already submitted")
    );
    // Also after it settled.
    durable
        .write(|tx| tx.settle_effect("fx-1", Settlement::Failed, None, None))
        .await
        .expect("settle");
    let h = handle.clone();
    let error = durable
        .write(move |tx| tx.begin_effect(&h, effect("fx-1")))
        .await
        .expect_err("resubmission");
    assert!(matches!(error, Error::Conflict(_)));
}

#[tokio::test]
async fn e4_settle_once() {
    let durable = open(&db("e4"));
    let handle = accept(&durable, "op-1").await;
    durable
        .write(move |tx| tx.begin_effect(&handle, effect("fx-1")))
        .await
        .expect("begin");
    durable
        .write(|tx| tx.settle_effect("fx-1", Settlement::Confirmed, Some("ref-1"), None))
        .await
        .expect("settle");
    for settlement in [Settlement::Confirmed, Settlement::Failed] {
        let error = durable
            .write(move |tx| tx.settle_effect("fx-1", settlement, None, None))
            .await
            .expect_err("second settle");
        assert_eq!(error, Error::Conflict("external effect is already settled"));
    }
    let stored = durable
        .read(|r| r.effect("fx-1"))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(stored.state, EffectState::Confirmed);
}

#[tokio::test]
async fn e6_known_provider_reference_is_never_replaced_even_if_the_error_is_ignored() {
    let path = db("e6");
    let durable = open(&path);
    let handle = accept(&durable, "op-1").await;
    durable
        .write(move |tx| {
            tx.begin_effect(
                &handle,
                EffectIntent {
                    provider_ref: Some("ref-1"),
                    ..effect("fx-1")
                },
            )
        })
        .await
        .expect("begin");
    // The caller swallows the refusal and returns Ok: the worker still rolls back.
    let error = durable
        .write(|tx| {
            let _ignored = tx.settle_effect("fx-1", Settlement::Confirmed, Some("ref-2"), None);
            Ok(())
        })
        .await
        .expect_err("poisoned");
    assert_eq!(
        error,
        Error::Conflict("provider reference is already known")
    );
    let stored = durable
        .read(|r| r.effect("fx-1"))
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
        .write(|tx| tx.settle_effect("fx-none", Settlement::Confirmed, None, None))
        .await
        .expect_err("unknown id");
    assert_eq!(error, Error::NotFound);
}

#[tokio::test]
async fn e8_close_out_never_touches_an_attempt_of_this_process() {
    let durable = open(&db("e8"));
    let handle = accept(&durable, "op-1").await;
    durable
        .write(move |tx| tx.begin_effect(&handle, effect("fx-1")))
        .await
        .expect("begin");
    let current = durable.owner_epoch().to_owned();
    let error = durable
        .write(move |tx| tx.close_effect_unknown("fx-1", &current))
        .await
        .expect_err("own epoch");
    assert!(matches!(error, Error::Invalid(_)));
    let error = durable
        .write(|tx| tx.close_effect_unknown("fx-1", "another-epoch"))
        .await
        .expect_err("epoch differs from the row");
    assert!(matches!(error, Error::Conflict(_)));
}

#[tokio::test]
async fn e2_begin_effect_marks_the_operation_committing() {
    let durable = open(&db("e2"));
    let handle = accept(&durable, "op-1").await;
    let done = durable
        .write(move |tx| tx.begin_effect(&handle, effect("fx-1")))
        .await
        .expect("begin");
    assert_eq!(done.cost.data_statements(), 2);
    let record = durable
        .read(|r| r.operation(&key("op-1")))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(record.state, OperationState::Committing);
}

// ---- call records ----

fn answered(call_id: &str, answered_at: i64) -> CallAnswered<'_> {
    CallAnswered {
        call_id,
        tenant_id: "tenant-1",
        conversation_id: "conversation-1",
        session_id: Some("session-1"),
        operation: None,
        direction: Direction::Inbound,
        from_uri: "sip:+15550100@example.test",
        to_uri: "sip:+15550199@example.test",
        answered_at,
    }
}

#[tokio::test]
async fn c1_malformed_call_is_refused() {
    let durable = open(&db("c1"));
    for what in ["call_id", "answered_at"] {
        let error = durable
            .write(move |tx| {
                let mut call = answered("call-1", 1_000);
                if what == "call_id" {
                    call.call_id = ""
                } else {
                    call.answered_at = 0
                }
                tx.call_answered(call)
            })
            .await
            .expect_err(what);
        assert!(matches!(error, Error::Invalid(_)), "{what}");
    }
}

#[tokio::test]
async fn c2_a_call_is_answered_once() {
    let durable = open(&db("c2"));
    durable
        .write(|tx| tx.call_answered(answered("call-1", 1_000)))
        .await
        .expect("answer");
    let error = durable
        .write(|tx| tx.call_answered(answered("call-1", 2_000)))
        .await
        .expect_err("second answer");
    assert_eq!(error, Error::Conflict("call was already answered"));
    let stored = durable
        .read(|r| r.call("call-1"))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(stored.answered_at, 1_000);
}

#[tokio::test]
async fn c3_a_call_ends_once_and_only_after_its_answer() {
    let durable = open(&db("c3"));
    let error = durable
        .write(|tx| tx.call_ended("call-1", 2_000, "hangup"))
        .await
        .expect_err("never answered");
    assert_eq!(error, Error::NotFound);
    durable
        .write(|tx| tx.call_answered(answered("call-1", 1_000)))
        .await
        .expect("answer");
    durable
        .write(|tx| tx.call_ended("call-1", 2_000, "hangup"))
        .await
        .expect("end");
    let error = durable
        .write(|tx| tx.call_ended("call-1", 3_000, "hangup"))
        .await
        .expect_err("second end");
    assert_eq!(error, Error::Conflict("call has already ended"));
}

#[tokio::test]
async fn c4_a_call_cannot_end_before_its_answer() {
    let durable = open(&db("c4"));
    durable
        .write(|tx| tx.call_answered(answered("call-1", 5_000)))
        .await
        .expect("answer");
    let error = durable
        .write(|tx| {
            let _ignored = tx.call_ended("call-1", 4_000, "hangup");
            Ok(())
        })
        .await
        .expect_err("poisoned");
    assert_eq!(error, Error::Invalid("call cannot end before its answer"));
    let stored = durable
        .read(|r| r.call("call-1"))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(stored.ended_at, None);
}

// ---- worker ----

#[tokio::test]
async fn waiters_are_woken_by_the_commit_not_by_polling() {
    let durable = std::sync::Arc::new(open(&db("wake")));
    let handle = accept(&durable, "op-1").await;
    let waiting = {
        let durable = durable.clone();
        tokio::spawn(async move { durable.wait_outcome(key("op-1")).await })
    };
    let journal = {
        let durable = durable.clone();
        tokio::spawn(async move { durable.wait_journal("identity-1".into(), 0).await })
    };
    tokio::task::yield_now().await;
    let link = handle.link();
    durable
        .write(move |tx| {
            tx.append(&[entry("j-done", Some(&link))])?;
            tx.finish(handle, Outcome::Succeeded(None))
        })
        .await
        .expect("finish");
    let record = waiting.await.expect("join").expect("outcome");
    assert_eq!(record.state, OperationState::Succeeded);
    let entries = journal.await.expect("join").expect("journal");
    assert_eq!(entries.len(), 1);
    let error = durable
        .wait_outcome(key("never"))
        .await
        .expect_err("unknown");
    assert_eq!(error, Error::NotFound);
}

#[tokio::test]
async fn a_full_queue_refuses_try_write_instead_of_waiting() {
    let path = db("busy");
    let durable = Durable::open(
        &path,
        Config {
            queue: 1,
            ..metered()
        },
    )
    .expect("open");
    let (hold, release) = std::sync::mpsc::channel::<()>();
    // The worker runs this job and blocks, so the queue then fills.
    let first = durable
        .try_write(move |_tx| {
            let _ = release.recv();
            Ok(())
        })
        .expect("first");
    let mut refused = false;
    for _ in 0..1000 {
        match durable.try_write(|_tx| Ok(())) {
            Ok(_) => continue,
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
}
