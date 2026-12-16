//! One counter-test for each writer rule: the rule refuses, and a refused
//! change leaves nothing behind.
mod common;
use common::*;
use connect_durable::*;

async fn journal_count(durable: &Durable, fx: Fixture) -> usize {
    durable
        .read(move |r| {
            r.journal_after(fx.owner, &[fx.conversation], 0, 1000)
                .map(|e| e.len())
        })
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
    let base = fixture_tip(&durable, fx).await;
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
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 1);
}

#[tokio::test]
async fn o2_terminal_reserve_is_required_for_native_and_null_otherwise() {
    let path = db("o2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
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
    assert_eq!(
        record.capacity().kind,
        None,
        "message.send writes no budget term"
    );
    durable.close();
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 1);
    let durable = open(&path);
    let restored = stored(&durable, fx, b"op-3")
        .await
        .expect("restored message");
    assert_eq!(restored, record);
    assert_eq!(restored.terminal_reserve, None);
}

/// The capacity table follows what each command's path writes in
/// connect-store, per `budget.rs`. This pins it: a change to any row is a
/// deliberate edit here.
#[test]
fn o2_capacity_kind_is_one_table_derived_from_what_each_command_writes() {
    use CapacityKind::*;
    let pinned: &[(Command, &[CapacityKind])] = &[
        (Command::ConnectionOffer, &[Native]),
        (Command::ConnectionReplace, &[Native]),
        (Command::ConnectionUpdate, &[Stream]),
        (Command::ConnectionEnd, &[Stream]),
        (Command::SessionInvite, &[]),
        (Command::SessionAccept, &[]),
        (Command::SessionReject, &[]),
        (Command::SessionCancel, &[]),
        (Command::SessionEnd, &[]),
        (Command::SessionHandoff, &[Operation]),
        (Command::SessionConsult, &[Operation]),
        (Command::SessionConsultReturn, &[Operation]),
        (Command::SessionUpdate, &[]),
        (Command::MessageSend, &[]),
        (Command::ConversationParticipantAdd, &[]),
        (Command::ConversationParticipantUpdate, &[]),
        (Command::ConversationParticipantRemove, &[]),
        (Command::ConversationHistoryShare, &[]),
        (Command::ConversationClose, &[]),
        (Command::ParticipantProvision, &[]),
        (Command::StreamData, &[Stream, DataWrite]),
        (Command::StreamDtmf, &[Stream, Dtmf]),
        (Command::StreamSubscribe, &[Stream]),
        (Command::StreamUnsubscribe, &[Stream]),
        (Command::CapabilityAdvertise, &[Stream]),
        (Command::StreamReconcile, &[Stream]),
        (Command::TelephoneOffer, &[Operation]),
        (Command::ReceivedDtmf, &[]),
    ];
    // Every command code appears exactly once, in the crate's table and in
    // the pinned copy, with the same terms.
    assert_eq!(CAPACITY.len(), Command::ALL.len());
    assert_eq!(pinned.len(), Command::ALL.len());
    for command in Command::ALL {
        let rows: Vec<_> = CAPACITY.iter().filter(|(c, _)| c == command).collect();
        assert_eq!(rows.len(), 1, "{command:?} appears once");
        let expected = pinned
            .iter()
            .find(|(c, _)| c == command)
            .map(|(_, t)| *t)
            .expect("pinned");
        let capacity = command.capacity();
        assert_eq!(capacity.terms, expected, "{command:?}");
        // The operation's own kind is its first term.
        assert_eq!(capacity.kind, expected.first().copied(), "{command:?}");
        assert_eq!(command.capacity_kind(), capacity.kind);
        // Per-target kinds never hold an operation row.
        assert!(
            !matches!(capacity.kind, Some(DataWrite | Dtmf)),
            "{command:?}"
        );
        assert_eq!(Command::from_code(command.code()), Ok(*command));
    }
    // Ruling: connection.replace is Native only. Its one operation row is
    // covered by the native reserve (finish and receipt); it is never also
    // counted as an Operation term.
    let replace = Command::ConnectionReplace.capacity();
    assert_eq!(replace.kind, Some(Native));
    assert_eq!(replace.terms, &[Native][..]);
    assert!(!replace.terms.contains(&Operation));
    // Native is not assumed for handoff or consult: they write only their
    // ledger-version-1 operation row.
    for command in [
        Command::SessionHandoff,
        Command::SessionConsult,
        Command::SessionConsultReturn,
    ] {
        assert_eq!(command.capacity_kind(), Some(Operation), "{command:?}");
    }
    let native: Vec<Command> = Command::ALL
        .iter()
        .copied()
        .filter(|c| c.capacity_kind() == Some(Native))
        .collect();
    assert_eq!(
        native,
        vec![Command::ConnectionOffer, Command::ConnectionReplace]
    );
    assert!(Command::from_code(0).is_err());
}

#[tokio::test]
async fn o3_keys_the_writer_never_assigned_are_refused() {
    let durable = open(&db("o3"));
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                session: Some(SessionKey::new(5)),
                ..intent(fx, b"op-1")
            })
            .map(|_| ())
        })
        .await
        .expect_err("unassigned session");
    assert_eq!(error, Error::Invalid("session key"));
    // A key in a block nobody reserved yet is refused the same way.
    let beyond = fx.blocks[1].end() + BLOCK_KEYS * 8;
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                session: Some(SessionKey::new(beyond)),
                ..intent(fx, b"op-2")
            })
            .map(|_| ())
        })
        .await
        .expect_err("unreserved block");
    assert_eq!(error, Error::Invalid("session key"));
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
    let base = fixture_tip(&durable, fx).await;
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
    // Replay comes entirely from the committed owner. Admission and
    // completion have separate immutable facts and no public audience.
    assert_eq!(done.cost.data_statements(), 0);
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(count(&path, "durable_operation_outcomes"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 2);
    assert_eq!(count(&path, "durable_journal_deliveries"), 0);
    durable.close();
    let recovered = open(&path);
    assert_eq!(stored(&recovered, fx, b"op-1").await.unwrap(), record);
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
async fn o8_a_kept_handle_survives_a_failed_finish_and_finishes_once() {
    let path = db("o8c");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let handle = std::sync::Arc::new(accept(&durable, fx, "op-1").await);
    // The finish's transaction aborts: nothing is written, the handle stays.
    let kept = handle.clone();
    let error = durable
        .write(move |tx| {
            tx.finish_kept(&kept, Outcome::Cancelled(None))?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await
        .expect_err("aborted");
    assert_eq!(error, Error::Storage);
    let op = handle.op();
    let open_row = durable
        .read(move |r| r.operation_by_key(op))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(open_row.state, OperationState::Accepted);
    // The retry with the same handle commits.
    let kept = handle.clone();
    let done = durable
        .write(move |tx| tx.finish_kept(&kept, Outcome::Cancelled(None)))
        .await
        .expect("retry finishes")
        .value;
    assert_eq!(done.state, OperationState::Cancelled);
    // Counter: the kept handle cannot finish a second time.
    let kept = handle.clone();
    let error = durable
        .write(move |tx| tx.finish_kept(&kept, Outcome::Succeeded(None)))
        .await
        .expect_err("already finished");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
}

/// The owning process's deadline is a legal live write: `finish` with
/// `Expired` stores Failed/expired. Only `Interrupted` stays reserved for
/// restart close-out.
#[tokio::test]
async fn o9_a_live_owner_finishes_expired_and_interrupted_stays_reserved() {
    let durable = open(&db("o9"));
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-expired").await;
    let record = durable
        .write(move |tx| {
            tx.finish(
                handle,
                Outcome::Failed {
                    code: FailureCode::Expired,
                    payload: None,
                },
            )
        })
        .await
        .expect("live expired finish")
        .value;
    assert_eq!(
        (record.state, record.code),
        (OperationState::Failed, Some(FailureCode::Expired))
    );
    assert_eq!(record.status(), Ok(Status::Expired));
    let back = stored(&durable, fx, b"op-expired").await.expect("row");
    assert_eq!(back.status(), Ok(Status::Expired));

    let handle = accept(&durable, fx, "op-interrupted").await;
    let error = durable
        .write(move |tx| {
            tx.finish(
                handle,
                Outcome::Failed {
                    code: FailureCode::Interrupted,
                    payload: None,
                },
            )
        })
        .await
        .expect_err("reserved");
    assert_eq!(
        error,
        Error::Invalid("failure code is reserved for close-out")
    );
    let back = stored(&durable, fx, b"op-interrupted").await.expect("row");
    assert_eq!(back.state, OperationState::Accepted, "stays open");
}

/// Counter-test: an `Expired` finish from a handle of another owner epoch
/// (the process before a restart, or another writer) is refused, and the
/// row keeps what the current owner wrote.
#[tokio::test]
async fn o9_an_expired_finish_from_a_stale_epoch_or_another_owner_is_refused() {
    let path = db("o9s");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let stale = accept(&durable, fx, "op-1").await;
    let expired = || Outcome::Failed {
        code: FailureCode::Expired,
        payload: None,
    };
    durable.close();
    // A new epoch, before close-out ran: the revision still matches.
    let durable = open(&path);
    let error = durable
        .write(move |tx| tx.finish(stale, expired()))
        .await
        .expect_err("stale epoch");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let row = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!((row.state, row.revision), (OperationState::Accepted, 1));

    // Another writer's handle (its own file, same key and revision).
    let other = open(&db("o9s-other"));
    let ofx = fixture(&other).await;
    let foreign = accept(&other, ofx, "op-1").await;
    assert_eq!((foreign.op(), foreign.revision()), (row.op, row.revision));
    let error = durable
        .write(move |tx| tx.finish(foreign, expired()))
        .await
        .expect_err("non-owner");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let row = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!((row.state, row.revision), (OperationState::Accepted, 1));
}

/// A deadline after the dial began: the row is Committing, the owner
/// finishes with `Expired`, and a restart leaves it Failed/expired, not
/// Unknown.
#[tokio::test]
async fn o9_a_deadline_after_the_dial_stays_expired_across_restart() {
    let path = db("o9d");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let mut handle = accept(&durable, fx, "op-1").await;
    let (effect, handle) = durable
        .write(move |tx| {
            let effect = tx.begin_effect(&mut handle, effect())?;
            Ok((effect, handle))
        })
        .await
        .expect("dial begins")
        .value;
    let row = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!(row.state, OperationState::Committing);
    durable
        .write(move |tx| {
            tx.finish(
                handle,
                Outcome::Failed {
                    code: FailureCode::Expired,
                    payload: None,
                },
            )
        })
        .await
        .expect("deadline finish while committing");
    durable.close();
    let durable = open(&path);
    let (closed, _) = recover(&durable).await;
    assert!(closed.is_empty(), "nothing to close: {closed:?}");
    let row = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!(
        (row.state, row.code),
        (OperationState::Failed, Some(FailureCode::Expired))
    );
    assert_eq!(row.status(), Ok(Status::Expired));
    let _ = effect;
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
            tx.begin_effect(&mut handle, effect())?;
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
                    _ => e.conversation = ConversationKey::new(7),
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
        .read(move |r| r.journal_after(fx.owner, &[fx.conversation], 0, 10))
        .await
        .expect("read")
        .value;
    assert_eq!(stored[0].seq, seq);
    assert_eq!(stored[0].correlation, vec![0xEE; 128]);
    assert_eq!(stored[0].event(), EventKey::seq(seq));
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
        .read(move |r| r.journal_after(fx.owner, &[fx.conversation], 0, 10))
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
        .read(move |r| r.journal_after(fx.owner, &[fx.conversation], 0, 10))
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
    let mut recipients = vec![member(fx)];
    for p in principals(&durable, fx, "viewer", 15).await {
        recipients.push(Recipient {
            recipient: p,
            epoch: None,
            membership: None,
        });
    }
    let done = durable
        .write(move |tx| tx.append(&event(fx, EventKind::ConnectionReplaced, None, &recipients)))
        .await
        .expect("append");
    assert_eq!(done.cost.data_statements(), 2);
    assert_eq!(count(&path, "durable_journal_events_p1"), 1);
    assert_eq!(count(&path, "durable_journal_deliveries_p1"), 16);
    assert_eq!(durable.counters().journal_deliveries, 16);
    assert_eq!(durable.counters().journal_events, 1);
}

// ---- external effects ----

fn effect() -> EffectIntent<'static> {
    EffectIntent {
        provider: Provider::SipInitial,
        provider_ref: None,
    }
}

async fn begun(durable: &Durable, fx: Fixture, op: &str) -> EffectKey {
    let mut handle = accept(durable, fx, op).await;
    durable
        .write(move |tx| tx.begin_effect(&mut handle, effect()))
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
        .write(move |tx| {
            tx.begin_effect(
                &mut handle,
                EffectIntent {
                    provider_ref: Some(""),
                    ..effect()
                },
            )
        })
        .await
        .expect_err("empty provider ref");
    assert_eq!(error, Error::Invalid("provider_ref"));
}

#[tokio::test]
async fn e2_begin_effect_writes_submitting_and_marks_the_operation_committing() {
    let path = db("e2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    let mut handle = accept(&durable, fx, "op-1").await;
    let done = durable
        .write(move |tx| tx.begin_effect(&mut handle, effect()))
        .await
        .expect("begin");
    assert_eq!(done.cost.data_statements(), 1);
    assert_eq!(count(&path, "durable_external_effects"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 2);
    let record = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!(record.state, OperationState::Committing);
    // Committed as Submitting before the write returned.
    let other = rusqlite::Connection::open(&path).expect("independent connection");
    let attempts: i64 = other
        .query_row(
            "SELECT count(*) FROM durable_journal_facts a
         JOIN durable_journal_facts o ON a.original_seq=o.seq
         WHERE a.subject_kind=16 AND o.subject_kind=16 AND o.subject_k=a.subject_k
           AND o.kind=2 AND o.subject_k=?1 AND a.kind=4",
            [record.op.get()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 1);
    let effect = done.value;
    let restored = durable.read(move |r| r.effect(effect)).await.unwrap();
    assert_eq!(restored.cost.data_statements(), 0);
    let receipt = restored.value.unwrap();
    assert_eq!(receipt.op, record.op);
    assert_eq!(receipt.effect, effect);
    assert_eq!(receipt.state, EffectState::Submitting);
}

/// The idempotency key is derived from the installation ID and effect_k:
/// distinct for every attempt by construction, with no unique index.
/// Counter-test: a handle of another owner epoch (the process before a
/// restart, or another writer) cannot begin an effect. The row is not
/// marked Committing, keeps its owner epoch, and no effect row is written.
#[tokio::test]
async fn e2_a_handle_of_another_epoch_cannot_mark_committing_or_take_the_row() {
    let path = db("e2s");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let mut stale = accept(&durable, fx, "op-1").await;
    let before = stored(&durable, fx, b"op-1").await.expect("row");
    durable.close();
    // A new epoch, before close-out ran: the revision still matches.
    let durable = open(&path);
    assert_ne!(durable.owner_epoch(), before.owner_epoch);
    let error = durable
        .write(move |tx| tx.begin_effect(&mut stale, effect()))
        .await
        .expect_err("stale epoch");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let after = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!(
        (after.state, after.revision, after.owner_epoch),
        (OperationState::Accepted, 1, before.owner_epoch)
    );
    assert_eq!(count(&path, "durable_external_effects"), 0);

    // Another writer's handle (its own file, same key and revision).
    let other = open(&db("e2s-other"));
    let ofx = fixture(&other).await;
    let mut foreign = accept(&other, ofx, "op-1").await;
    assert_eq!(
        (foreign.op(), foreign.revision()),
        (after.op, after.revision)
    );
    let error = durable
        .write(move |tx| tx.begin_effect(&mut foreign, effect()))
        .await
        .expect_err("non-owner");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let after = stored(&durable, fx, b"op-1").await.expect("row");
    assert_eq!(
        (after.state, after.revision, after.owner_epoch),
        (OperationState::Accepted, 1, before.owner_epoch)
    );
    assert_eq!(count(&path, "durable_external_effects"), 0);
}

#[tokio::test]
async fn e3_the_idempotency_key_is_derived_and_never_indexed() {
    let path = db("e3");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let first = begun(&durable, fx, "op-1").await;
    let second = begun(&durable, fx, "op-2").await;
    let read = durable
        .read(move |r| Ok((r.effect(first)?, r.effect(second)?)))
        .await
        .expect("read")
        .value;
    let (a, b) = (read.0.expect("first"), read.1.expect("second"));
    assert_ne!(a.idempotency_key, b.idempotency_key);
    assert_eq!(a.idempotency_key, durable.idempotency_key(first));
    assert_eq!(a.idempotency_key[..16], TEST_INSTALLATION);
    assert_eq!(a.idempotency_key[16..], first.get().to_be_bytes());
    durable.close();
    let c = rusqlite::Connection::open(&path).expect("open");
    let columns: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('durable_external_effects') WHERE name='idempotency_key'",
            [],
            |r| r.get(0),
        )
        .expect("columns");
    assert_eq!(columns, 0, "derived, not stored");
    let unique: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM pragma_index_list('durable_external_effects') WHERE \"unique\"=1",
            [],
            |r| r.get(0),
        )
        .expect("indexes");
    assert_eq!(unique, 0, "no UNIQUE(provider, idempotency_key)");
    // Another installation derives different keys for the same effect_k.
    assert_ne!(
        idempotency_key(&[0x22; 16], first),
        idempotency_key(&TEST_INSTALLATION, first)
    );
}

#[tokio::test]
async fn e4_settle_once() {
    let durable = open(&db("e4"));
    let fx = fixture(&durable).await;
    let fx_key = begun(&durable, fx, "op-1").await;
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
                    ..effect()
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
    let fx = fixture(&durable).await;
    let _real = begun(&durable, fx, "op-1").await;
    // A forged ID decodes to a key that is not live.
    // (About half of all 64-bit values decode to a positive key.)
    let forged: EffectKey = (0xffu64..)
        .find_map(|n| durable.ids().decode(&format!("fx_{n:016x}")).ok())
        .expect("well-formed");
    let error = durable
        .write(move |tx| tx.settle_effect(forged, Settlement::Confirmed, None))
        .await
        .expect_err("unknown id");
    assert_eq!(error, Error::NotFound);
}

#[tokio::test]
async fn e8_close_out_never_touches_an_attempt_of_this_process() {
    let durable = open(&db("e8"));
    let fx = fixture(&durable).await;
    let fx_key = begun(&durable, fx, "op-1").await;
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
        call: fx.new_call_key(),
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
                    _ => call.parent = Some(CallKey::new(5)),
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

// ---- provisioning and runtime keys ----

#[tokio::test]
async fn p1_provisioning_writes_keys_once_and_the_write_path_takes_integers() {
    let path = db("p1");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    // Provisioning a known name is refused; it never returns the old key.
    let error = durable
        .write(|tx| tx.provision_tenant("tenant-1"))
        .await
        .expect_err("duplicate tenant");
    assert_eq!(error, Error::Conflict("tenant is already provisioned"));
    let error = durable
        .write(move |tx| tx.provision_principal(fx.tenant, "identity-1"))
        .await
        .expect_err("duplicate principal");
    assert_eq!(error, Error::Conflict("principal is already provisioned"));
    // The call path takes the integer keys the binding carries: no read.
    let owner = PrincipalKey::new(TenantKey::new(fx.tenant.get()), fx.owner.get());
    let done = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                owner,
                ..intent(fx, b"op-1")
            })
            .map(accepted)
        })
        .await
        .expect("accept");
    assert_eq!(done.cost.data_statements(), 1);
    // The writer keeps no name map and no cache: only tenant counts are
    // live.
    assert_eq!(
        durable.live_sizes().await.expect("sizes"),
        LiveSizes { tenants: 1 }
    );
    // An unprovisioned principal key is refused without a read.
    let error = durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                owner: PrincipalKey::new(fx.tenant, 999),
                ..intent(fx, b"op-2")
            })
            .map(|_| ())
        })
        .await
        .expect_err("unprovisioned");
    assert_eq!(error, Error::Invalid("owner key"));
}

#[tokio::test]
async fn p2_a_rolled_back_provisioning_leaves_no_key_gap() {
    let durable = open(&db("p2"));
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| {
            tx.provision_principal(fx.tenant, "ghost")?;
            Err::<(), _>(Error::Invalid("caller gave up"))
        })
        .await
        .expect_err("rolled back");
    assert_eq!(error, Error::Invalid("caller gave up"));
    let next = durable
        .write(move |tx| tx.provision_principal(fx.tenant, "real"))
        .await
        .expect("next")
        .value;
    assert_eq!(next.get(), fx.owner.get() + 1, "keys stay dense");
}

/// Runtime keys: one INSERT per block of 2^20, a restart skips to a fresh
/// block, and a key outside every reserved block is refused.
#[tokio::test]
async fn b1_runtime_keys_come_from_reserved_blocks_and_a_restart_skips_ahead() {
    let path = db("b1");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let mut allocator = KeyAllocator::new(KeyKind::Conversation);
    assert_eq!(allocator.take(), None, "an empty allocator needs a block");
    let reserved = durable
        .write(|tx| tx.reserve_block(KeyKind::Conversation))
        .await
        .expect("reserve");
    assert_eq!(reserved.cost.data_statements(), 1);
    allocator.fill(reserved.value).expect("fill");
    assert_eq!(allocator.remaining(), BLOCK_KEYS);
    let first = allocator.take().expect("key");
    let second = allocator.take().expect("key");
    assert_eq!(second, first + 1);
    durable
        .write(move |tx| {
            tx.new_conversation(fx.tenant, ConversationKey::new(first))?;
            tx.new_conversation(fx.tenant, ConversationKey::new(second))
        })
        .await
        .expect("two conversations, no block write");
    // A reused key is refused by the primary key.
    let error = durable
        .write(move |tx| tx.new_conversation(fx.tenant, ConversationKey::new(first)))
        .await
        .expect_err("reused");
    assert_eq!(error, Error::Conflict("conversation key is already used"));
    // Beyond every reserved block: refused before any statement.
    let beyond = reserved.value.end() + BLOCK_KEYS;
    let done = durable
        .write(move |tx| Ok(tx.new_conversation(fx.tenant, ConversationKey::new(beyond))))
        .await
        .expect("job");
    assert_eq!(done.value, Err(Error::Invalid("conversation key")));
    assert_eq!(done.cost.data_statements(), 0);
    // Restart: the runtime reserves a fresh block before assigning, so the
    // keys handed out before the crash (committed or not) never repeat.
    durable.close();
    let durable = open(&path);
    let fresh = durable
        .write(|tx| tx.reserve_block(KeyKind::Conversation))
        .await
        .expect("reserve")
        .value;
    assert_eq!(fresh.block, reserved.value.block + 1);
    assert!(fresh.first() > second);
    // A rolled-back reservation returns its number.
    let error = durable
        .write(|tx| {
            tx.reserve_block(KeyKind::Session)?;
            Err::<(), _>(Error::Invalid("gave up"))
        })
        .await
        .expect_err("rolled back");
    assert_eq!(error, Error::Invalid("gave up"));
    let session = durable
        .write(|tx| tx.reserve_block(KeyKind::Session))
        .await
        .expect("reserve")
        .value;
    assert_eq!(session.block, fx.blocks[1].block + 1);
    assert_eq!(count(&path, "durable_key_blocks"), 6);
}

/// IDs are a keyed permutation: round-trip, not enumerable, keyspaces
/// separated, and forged or enumerated IDs decode to keys that are not
/// live.
#[tokio::test]
async fn b2_external_ids_are_a_keyed_permutation_and_forgeries_are_not_live() {
    let path = db("b2");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let ids = durable.ids().clone();
    let id = ids.encode(fx.conversation);
    assert!(id.starts_with("cv_") && id.len() == 3 + 16, "{id}");
    assert_eq!(ids.decode::<ConversationKey>(&id), Ok(fx.conversation));
    // The same integer encodes differently per keyspace, and neighbours are
    // unrelated.
    let as_session = ids.encode(SessionKey::new(fx.conversation.get()));
    assert_ne!(&as_session[3..], &id[3..]);
    let next = ids.encode(ConversationKey::new(fx.conversation.get() + 1));
    let differing = id[3..]
        .bytes()
        .zip(next[3..].bytes())
        .filter(|(a, b)| a != b)
        .count();
    assert!(differing >= 8, "{id} vs {next}");
    // Another secret, another permutation.
    let other = IdCodec::new(&[0x43; 32]).expect("codec");
    assert_ne!(other.encode(fx.conversation), id);
    assert!(
        IdCodec::new(&[0; 32]).is_err(),
        "an all-zero secret is refused"
    );
    // Malformed IDs.
    for bad in [
        "cv_",
        "cv_1",
        "se_0123456789abcdef",
        "cv_0123456789ABCDEF",
        &id[..18],
    ] {
        assert!(ids.decode::<ConversationKey>(bad).is_err(), "{bad}");
    }
    // Permutation: encode/decode round-trips over a sample of the domain.
    for raw in [1u64, 2, 3, 1 << 20, (1 << 40) + 7, u64::MAX, u64::MAX - 1] {
        let block = ids.permute(1, raw);
        assert_eq!(ids.unpermute(1, block), raw);
    }
    // Enumerate 200,000 sequential IDs (and the flipped-bit neighbours of the
    // real one): none decodes to a live conversation key.
    let live = fx.conversation.get();
    let lo = fx.blocks[0].first();
    let hi = fx.blocks[0].end();
    let mut in_block = 0;
    for n in 0..200_000u64 {
        let forged = format!("cv_{n:016x}");
        if let Ok(key) = ids.decode::<ConversationKey>(&forged) {
            assert_ne!(key.get(), live, "{forged}");
            if (lo..hi).contains(&key.get()) {
                in_block += 1;
            }
        }
    }
    assert_eq!(in_block, 0, "no forged ID lands in a reserved block");
    let block = u64::from_str_radix(&id[3..], 16).expect("hex");
    for bit in 0..64 {
        let forged = format!("cv_{:016x}", block ^ (1 << bit));
        if let Ok(key) = ids.decode::<ConversationKey>(&forged) {
            assert!(!(lo..hi).contains(&key.get()), "{forged}");
        }
    }
    // A forged ID resolves to nothing: no row, and the writer refuses it.
    let forged: ConversationKey = (0xaau64..)
        .find_map(|n| ids.decode(&format!("cv_{n:016x}")).ok())
        .expect("a well-formed forgery");
    let snapshot = durable.load_conversation(forged).await;
    assert!(
        matches!(snapshot, Err(Error::Invalid(_) | Error::NotFound)),
        "{snapshot:?}"
    );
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
    // Snapshot and stale checks consult the same Rust-owned revision.
    let snapshot = durable
        .load_conversation(fx.conversation)
        .await
        .expect("load");
    assert_eq!(snapshot.value.revision, 1);
    assert_eq!(
        snapshot.cost.data_statements(),
        0,
        "in-memory membership snapshot"
    );
    let error = durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 0), Role::Member))
        .await
        .expect_err("stale after a load");
    assert_eq!(error, Error::Stale { current: 1 });
    assert_eq!(
        durable.live_sizes().await.expect("sizes"),
        LiveSizes { tenants: 0 },
        "a snapshot adds no operation or delivery tenant"
    );
    let done = durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 1), Role::Moderator))
        .await
        .expect("current");
    assert_eq!(done.value, 2);
    assert_eq!(done.cost.data_statements(), 1, "one directory append");
    // A rolled-back write rolls the raised revision back with it.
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
    // An invalid admission poisons its job even if the caller swallows
    // the error. The in-memory revision must still be unchanged.
    let error = durable
        .write(move |tx| {
            let refused = tx.member_admit(write(fx, fx.owner, 3), Role::Member, 1);
            assert_eq!(
                refused,
                Err(Error::Conflict(
                    "member is active or the epoch is not newer"
                ))
            );
            Ok(())
        })
        .await
        .expect_err("poisoned");
    assert_eq!(
        error,
        Error::Conflict("member is active or the epoch is not newer")
    );
    let error = durable
        .write(move |tx| tx.member_role(write(fx, fx.owner, 4), Role::Member))
        .await
        .expect_err("still 3");
    assert_eq!(error, Error::Stale { current: 3 });
    // An unused conversation key inside a reserved block is NotFound.
    let unknown = MemberWrite {
        conversation: fx.new_conversation_key(),
        ..write(fx, fx.owner, 0)
    };
    let error = durable
        .write(move |tx| tx.member_role(unknown, Role::Member))
        .await
        .expect_err("no row");
    assert_eq!(error, Error::NotFound);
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
    let stranger = provisioned(&durable, "tenant-2", "identity-1").await;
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
    assert_eq!(error, Error::Invalid("invitation expiry or key"));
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
    let members = principals(&durable, fx, "member", 257).await;
    durable
        .write(move |tx| {
            let mut revision = 0;
            for p in members {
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
}

// ---- worker and group commit ----

#[tokio::test]
async fn w1_a_failing_job_does_not_fail_the_others_in_its_group() {
    let path = db("w1");
    let durable = std::sync::Arc::new(open(&path));
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    let (hold, blocker) = running_blocker(&durable);
    let mut pending = Vec::new();
    for n in 0..10 {
        let id = format!("op-{n}").into_bytes();
        let job = durable
            .try_write(move |tx| {
                let handle = tx.accept(intent(fx, &id)).map(accepted)?;
                if n % 3 == 0 {
                    // Only this job's provisional admission rolls back.
                    return Err(Error::Invalid("job failed"));
                }
                Ok(handle)
            })
            .expect("queued");
        pending.push((n, job));
    }
    hold.send(()).expect("release");
    assert_eq!(blocker.wait().await.expect("blocker").group, 1);
    let mut committed = 0;
    for (n, job) in pending {
        match job.wait().await {
            Ok(done) => {
                assert!(n % 3 != 0);
                // The other four jobs rolled back their savepoints.
                assert_eq!(done.group, 6, "all six survivors commit together");
                committed += 1;
            }
            Err(error) => {
                assert_eq!(n % 3, 0);
                assert_eq!(error, Error::Invalid("job failed"));
            }
        }
    }
    assert_eq!(committed, 6);
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 6);
    assert_eq!(durable.counters().live_operations, 6);
    // Keys stayed dense across the rolled-back savepoints.
    let c = rusqlite::Connection::open(&path).expect("open");
    let max: i64 = c
        .query_row(
            "SELECT max(subject_k) FROM durable_journal_facts WHERE subject_kind=16 AND kind=2",
            [],
            |r| r.get(0),
        )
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
    let (hold, blocker) = running_blocker(&durable);
    let jobs: Vec<_> = (0..4)
        .map(|n| {
            let id = format!("op-{n}").into_bytes();
            durable
                .try_write(move |tx| tx.accept(intent(fx, &id)).map(|_| ()))
                .expect("queued")
        })
        .collect();
    hold.send(()).expect("release");
    assert_eq!(blocker.wait().await.expect("blocker").group, 1);
    for job in jobs {
        // Each job exceeds the 1-byte cap, so each commits its transaction.
        assert_eq!(job.wait().await.expect("job").group, 1);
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
        tokio::spawn(async move {
            durable
                .wait_journal(fx.owner, vec![fx.conversation], 0)
                .await
        })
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
    let forged: OpKey = durable
        .ids()
        .decode("op_0000000000000099")
        .expect("well-formed");
    let error = durable.wait_outcome(forged).await.expect_err("unknown");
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
    let (hold, blocker) = running_blocker(&durable);
    let queued = durable.try_write(|_| Ok(())).expect("one queue slot");
    assert!(matches!(durable.try_write(|_| Ok(())), Err(Error::Busy)));
    hold.send(()).expect("release");
    assert_eq!(blocker.wait().await.expect("blocker").group, 1);
    assert_eq!(queued.wait().await.expect("queued completes").group, 1);
}

// ---- mutation follow-ups: group cap, lone failure, checkpoint cadence,
// cross-conversation waiters, per-tenant counts, owner epoch ----

/// Queue `n` jobs behind a running blocker and return each job's group
/// size. The blocker commits alone, so the queued jobs drain together.
async fn groups_of(n: usize, cap: usize) -> Vec<usize> {
    let durable = std::sync::Arc::new(
        Durable::open(
            &db(&format!("cap-{n}-{cap}")),
            Config {
                group_jobs: cap,
                queue: 2048,
                ..metered()
            },
        )
        .expect("open"),
    );
    let fx = fixture(&durable).await;
    let (hold, blocker) = running_blocker(&durable);
    let jobs: Vec<_> = (0..n)
        .map(|_| {
            durable
                .try_write(move |tx| {
                    tx.append(&event(
                        fx,
                        EventKind::ConnectionReplaced,
                        None,
                        &[member(fx)],
                    ))
                })
                .expect("queued")
        })
        .collect();
    hold.send(()).expect("release");
    assert_eq!(blocker.wait().await.expect("blocker").group, 1);
    let mut groups = Vec::new();
    for job in jobs {
        groups.push(job.wait().await.expect("job").group);
    }
    groups
}

#[tokio::test]
async fn w5_a_group_never_exceeds_the_job_cap_at_255_256_and_257() {
    let groups = groups_of(255, 256).await;
    assert!(groups.iter().all(|g| *g == 255), "one group of 255");
    let groups = groups_of(256, 256).await;
    assert!(groups.iter().all(|g| *g == 256), "one group of 256");
    let groups = groups_of(257, 256).await;
    assert_eq!(groups.iter().filter(|g| **g == 256).count(), 256);
    assert_eq!(groups.iter().filter(|g| **g == 1).count(), 1);
    assert_eq!(
        *groups.last().expect("last"),
        1,
        "the 257th waits for the next group"
    );
    // A small cap is a cap too.
    let groups = groups_of(7, 3).await;
    assert_eq!(groups, vec![3, 3, 3, 3, 3, 3, 1]);
}

#[tokio::test]
async fn w6_a_lone_job_that_fails_or_aborts_leaves_no_transaction_open() {
    let path = db("w6");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let append = move |tx: &mut Tx<'_>| {
        tx.append(&event(
            fx,
            EventKind::ConnectionReplaced,
            None,
            &[member(fx)],
        ))
    };
    // A lone job returns an error after writing.
    let error = durable
        .write(move |tx| {
            append(tx)?;
            Err::<(), _>(Error::Invalid("lone failure"))
        })
        .await
        .expect_err("fails");
    assert_eq!(error, Error::Invalid("lone failure"));
    assert_eq!(durable.write(append).await.expect("next").value, 1);
    // A lone job whose transaction SQLite aborted.
    let error = durable
        .write(move |tx| {
            append(tx)?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await
        .expect_err("aborted");
    assert_eq!(error, Error::Storage);
    let done = durable.write(append).await.expect("the next job commits");
    assert_eq!(done.value, 2, "the aborted fact left no trace");
    assert_eq!(count(&path, "durable_journal_events_p1"), 2);
    // A lone job that is poisoned and swallows its error.
    let error = durable
        .write(move |tx| {
            append(tx)?;
            let _ = tx.member_role(write(fx, fx.owner, 99), Role::Member);
            let _ = tx.member_admit(write(fx, fx.owner, 0), Role::Owner, 1);
            let _ = tx.member_admit(write(fx, fx.owner, 1), Role::Owner, 1);
            Ok(())
        })
        .await
        .expect_err("poisoned");
    assert_eq!(
        error,
        Error::Conflict("member is active or the epoch is not newer")
    );
    assert_eq!(durable.write(append).await.expect("next").value, 3);
    assert_eq!(durable.counters().journal_events, 3);
}

#[tokio::test]
async fn w7_checkpoints_are_requested_every_n_commits_and_bound_the_wal() {
    let run = |every: u32, name: &'static str| async move {
        let path = db(name);
        let durable = Durable::open(
            &path,
            Config {
                checkpoint_every: every,
                ..metered()
            },
        )
        .expect("open");
        let fx = fixture(&durable).await;
        let base = durable.checkpoint_requests();
        for _ in 0..300 {
            durable
                .write(move |tx| {
                    tx.append(&event(
                        fx,
                        EventKind::ConnectionReplaced,
                        None,
                        &[member(fx)],
                    ))
                })
                .await
                .expect("append");
        }
        let requests = durable.checkpoint_requests() - base;
        // Sample the physical allocation before any observation can
        // checkpoint the log. Missing metadata cannot count as zero.
        let wal = std::fs::metadata(format!("{}-wal", path.display()))
            .expect("the active writer has a WAL")
            .len();
        assert!(wal > 0);
        let side = rusqlite::Connection::open(&path).expect("side");
        // The background checkpointer may still own SQLite's checkpoint
        // lock. Its busy sentinel is not a measurement. Only retry that
        // sentinel, never a valid measurement outside the asserted bound.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let frames = loop {
            let sample: (i64, i64, i64) = side
                .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .expect("frames");
            if sample != (1, -1, -1) {
                assert!(
                    matches!(sample, (0, log, copied) if log > 0 && (0..=log).contains(&copied)),
                    "invalid WAL measurement: {sample:?}"
                );
                break sample;
            }
            assert!(std::time::Instant::now() < deadline, "no valid WAL sample");
            tokio::task::yield_now().await;
        };
        let restarts = durable.wal_restarts();
        println!(
            "w7 every={every} requests={requests} restarts={restarts} wal_bytes={wal} frames={frames:?}"
        );
        durable.close();
        (requests, (wal, frames.1, restarts))
    };
    let (requests, _) = run(7, "w7-every-7").await;
    // The fixture's own commits count too: 300 more commits cross 300/7
    // multiples, give or take the fixture's offset.
    assert!((42..=44).contains(&requests), "{requests}");
    let (requests, bounded) = run(10, "w7-every-10").await;
    assert!((30..=31).contains(&requests), "{requests}");
    let (requests, unbounded) = run(0, "w7-never").await;
    assert_eq!(requests, 0);
    assert_eq!(unbounded.2, 0);
    // Without checkpoints the WAL holds every commit's frames. With them the
    // WAL restarts even though the writer never pauses between commits, and
    // holds a fraction of that.
    assert!(bounded.2 > 0, "the WAL restarted: {bounded:?}");
    assert!(
        bounded.1 * 4 < unbounded.1 && bounded.0 * 4 < unbounded.0,
        "checkpointed WAL {bounded:?} against {unbounded:?}"
    );
}

#[tokio::test]
async fn w8_a_journal_waiter_ignores_facts_in_conversations_it_did_not_name() {
    let durable = std::sync::Arc::new(open(&db("w8")));
    let fx = fixture(&durable).await;
    let key = fx.new_conversation_key();
    let other = durable
        .write(move |tx| tx.new_conversation(fx.tenant, key))
        .await
        .expect("conversation")
        .value;
    let waiting = {
        let durable = durable.clone();
        tokio::spawn(async move {
            durable
                .wait_journal(fx.owner, vec![fx.conversation], 0)
                .await
        })
    };
    // Make sure the waiter is registered: a read runs after it.
    tokio::task::yield_now().await;
    durable.read(|_| Ok(())).await.expect("barrier");
    // A fact for the same recipient in another conversation.
    let elsewhere = durable
        .write(move |tx| {
            let r = [member(fx)];
            let mut e = event(fx, EventKind::ConnectionReplaced, None, &r);
            e.conversation = other;
            tx.append(&e)
        })
        .await
        .expect("elsewhere")
        .value;
    // Then one in the named conversation.
    let here = durable
        .write(move |tx| {
            tx.append(&event(
                fx,
                EventKind::ConnectionReplaced,
                None,
                &[member(fx)],
            ))
        })
        .await
        .expect("here")
        .value;
    let entries = tokio::time::timeout(std::time::Duration::from_secs(30), waiting)
        .await
        .expect("the waiter was kept, not dropped")
        .expect("join")
        .expect("journal");
    let seqs: Vec<i64> = entries.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![here], "woken by its own conversation only");
    assert!(elsewhere < here);
}

#[tokio::test]
async fn w9_per_tenant_counts_through_the_public_call() {
    let durable = open(&db("w9"));
    let fx = fixture(&durable).await;
    let stranger = provisioned(&durable, "tenant-2", "identity-2").await;
    assert_eq!(
        durable
            .tenant_counts(stranger.tenant())
            .await
            .expect("counts"),
        TenantCounts::default()
    );
    for n in 0..3 {
        let handle = accept(&durable, fx, &format!("op-{n}")).await;
        durable
            .write(move |tx| {
                let link = handle.link();
                let r = [member(fx)];
                tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))?;
                tx.finish(handle, Outcome::Succeeded(None))
            })
            .await
            .expect("pair");
    }
    let counts = durable.tenant_counts(fx.tenant).await.expect("counts");
    assert_eq!(
        counts,
        TenantCounts {
            operations: 3,
            deliveries: 3
        }
    );
    assert_eq!(
        durable
            .tenant_counts(stranger.tenant())
            .await
            .expect("counts"),
        TenantCounts::default(),
        "another tenant's counts are its own"
    );
    // A rolled-back accept is not counted.
    let error = durable
        .write(move |tx| {
            tx.accept(intent(fx, b"rolled"))?;
            Err::<(), _>(Error::Invalid("rolled back"))
        })
        .await
        .expect_err("rolled back");
    assert_eq!(error, Error::Invalid("rolled back"));
    assert_eq!(
        durable.tenant_counts(fx.tenant).await.expect("counts"),
        counts
    );
    // Purged operations leave the count; deliveries stay until their
    // period is dropped.
    durable.close_period().await.expect("close");
    durable.purge_operations(i64::MAX, 16).await.expect("purge");
    assert_eq!(
        durable.tenant_counts(fx.tenant).await.expect("counts"),
        TenantCounts {
            operations: 0,
            deliveries: 3
        }
    );
    durable.drop_period(1).await.expect("drop");
    assert_eq!(
        durable.tenant_counts(fx.tenant).await.expect("counts"),
        TenantCounts::default()
    );
}

#[test]
fn w10_owner_epoch_zero_is_refused_and_one_is_accepted() {
    let refused = Durable::open(
        &db("w10-zero"),
        Config {
            owner_epoch: 0,
            ..metered()
        },
    )
    .err();
    assert_eq!(refused, Some(Error::Invalid("owner epoch")));
    let durable = Durable::open(
        &db("w10-one"),
        Config {
            owner_epoch: 1,
            ..metered()
        },
    )
    .expect("epoch 1");
    assert_eq!(durable.owner_epoch(), 1);
}

/// A new conversation with `active` active members, `departed` departed
/// member records and `invited` pending invitations, written in one job.
async fn bounded_conversation(
    durable: &Durable,
    fx: Fixture,
    pool: &[PrincipalKey],
    active: usize,
    departed: usize,
    invited: usize,
) -> ConversationKey {
    let key = fx.new_conversation_key();
    let pool = pool.to_vec();
    durable
        .write(move |tx| {
            let conversation = tx.new_conversation(fx.tenant, key)?;
            let mut revision = 0;
            let w = |principal, base_revision| MemberWrite {
                conversation,
                principal,
                base_revision,
            };
            for p in &pool[..active + departed] {
                revision = tx.member_admit(w(*p, revision), Role::Member, 1)?;
            }
            for p in &pool[active..active + departed] {
                revision = tx.member_depart(w(*p, revision))?;
            }
            for p in pool.iter().take(invited) {
                let (_, next) =
                    tx.invitation_issue(w(*p, revision), Role::Observer, 4_000_000_000_000)?;
                revision = next;
            }
            Ok(conversation)
        })
        .await
        .expect("conversation")
        .value
}

/// The activation load's bounds are exact: 256 active members, 1,024 member
/// records and 256 pending invitations load; one more of each is refused.
#[tokio::test]
async fn m9_the_load_bounds_are_exact() {
    assert_eq!(
        (MAX_MEMBERS, MAX_MEMBER_RECORDS, MAX_PENDING_INVITATIONS),
        (256, 1024, 256)
    );
    let durable = open(&db("m9"));
    let fx = fixture(&durable).await;
    let pool = principals(&durable, fx, "member", 1025).await;
    let refused = Err(Error::Invalid("conversation exceeds the load bounds"));
    let load = |c| {
        let durable = &durable;
        async move { durable.load_conversation(c).await.map(|d| d.value) }
    };
    // Active members: 256 load, 257 do not.
    let c = bounded_conversation(&durable, fx, &pool, 256, 0, 0).await;
    let snapshot = load(c).await.expect("256 active members load");
    assert_eq!(snapshot.members.iter().filter(|m| m.active).count(), 256);
    let c = bounded_conversation(&durable, fx, &pool, 257, 0, 0).await;
    assert_eq!(load(c).await, refused, "257 active members");
    // Member records: 1,024 load (256 active + 768 departed), 1,025 do not
    // (with only 256 active, so the record bound alone refuses it).
    let c = bounded_conversation(&durable, fx, &pool, 256, 768, 0).await;
    let snapshot = load(c).await.expect("1,024 records load");
    assert_eq!(snapshot.members.len(), 1024);
    let c = bounded_conversation(&durable, fx, &pool, 256, 769, 0).await;
    assert_eq!(load(c).await, refused, "1,025 member records");
    // Pending invitations: 256 load, 257 do not.
    let c = bounded_conversation(&durable, fx, &pool, 1, 0, 256).await;
    let snapshot = load(c).await.expect("256 invitations load");
    assert_eq!(snapshot.invitations.len(), 256);
    let c = bounded_conversation(&durable, fx, &pool, 1, 0, 257).await;
    assert_eq!(
        load(c).await,
        Err(Error::Invalid("conversation exceeds the invitation bounds")),
        "257 pending invitations"
    );
}

/// G5 condition: the owner-epoch check is inside `finish_kept`, and
/// `finish` goes through it. A handle kept from an earlier process (older
/// epoch) cannot finish after a reopen; the row stays for close-out.
#[tokio::test]
async fn o8_an_old_epoch_kept_handle_cannot_finish() {
    let path = db("o8e");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let old = std::sync::Arc::new(accept(&durable, fx, "op-1").await);
    let owned = accept(&durable, fx, "op-2").await;
    let op = old.op();
    drop(durable);
    let reopened = open(&path);
    let kept = old.clone();
    let error = reopened
        .write(move |tx| tx.finish_kept(&kept, Outcome::Cancelled(None)))
        .await
        .expect_err("older epoch");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let error = reopened
        .write(move |tx| tx.finish(owned, Outcome::Succeeded(None)))
        .await
        .expect_err("finish goes through finish_kept");
    assert_eq!(
        error,
        Error::Conflict("operation attempt is no longer open")
    );
    let row = reopened
        .read(move |r| r.operation_by_key(op))
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(row.state, OperationState::Accepted, "left for close-out");
}

#[tokio::test]
async fn a_later_effect_cannot_bypass_the_committing_revision() {
    let path = db("continued-effect");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    let handle = accept(&durable, fx, "op-1").await;
    let (mut handle, first) = durable
        .write(move |tx| tx.begin_effect_kept(&handle, effect()))
        .await
        .expect("record first effect")
        .value;
    let done = durable
        .write(move |tx| {
            tx.settle_effect(first, Settlement::Confirmed, None)?;
            tx.finish_kept(&handle, Outcome::Succeeded(None))?;
            Ok(handle)
        })
        .await
        .expect("complete original")
        .value;
    handle = done;
    let stale = durable
        .write(move |tx| tx.begin_effect(&mut handle, effect()))
        .await;
    assert!(matches!(stale, Err(Error::Conflict(_))), "{stale:?}");
    assert_eq!(count(&path, "durable_external_effects"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 4);
    assert_eq!(
        stored(&durable, fx, b"op-1")
            .await
            .expect("original remains")
            .state,
        OperationState::Succeeded
    );
}

#[tokio::test]
async fn a_rolled_back_begin_does_not_advance_the_kept_handle() {
    use std::sync::Arc;
    let path = db("aborted-begin");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    let handle = Arc::new(accept(&durable, fx, "op-1").await);
    let failed = handle.clone();
    let aborted = durable
        .write(move |tx| {
            tx.begin_effect_kept(&failed, effect())?;
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(aborted, Err(Error::Storage)));
    assert_eq!(count(&path, "durable_journal_facts"), base + 1);
    assert_eq!(count(&path, "durable_external_effects"), 0);
    assert_eq!(
        stored(&durable, fx, b"op-1")
            .await
            .expect("accepted operation remains")
            .state,
        OperationState::Accepted
    );
    let (next, _) = durable
        .write(move |tx| tx.begin_effect_kept(&handle, effect()))
        .await
        .expect("retry original begin")
        .value;
    assert_eq!(next.revision(), 2);
    assert_eq!(count(&path, "durable_external_effects"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 2);
}

#[tokio::test]
async fn unresolved_private_effect_blocks_reissue_and_retirement() {
    let path = db("private-uncertain");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let first = accept(&durable, fx, "uncertain").await;
    let (attempt, key) = durable
        .write(move |tx| tx.begin_effect_kept(&first, effect()))
        .await
        .unwrap()
        .value;
    durable
        .write(move |tx| tx.lose_effect_outcome(key))
        .await
        .unwrap();
    let before = count(&path, "durable_journal_facts");
    assert!(durable
        .write(move |tx| tx.begin_effect_kept(&attempt, effect()))
        .await
        .is_err());
    assert_eq!(count(&path, "durable_journal_facts"), before);
    durable.close_period().await.unwrap();
    durable.close();
    let durable = open(&path);
    assert_eq!(
        durable
            .purge_operations(i64::MAX, 32)
            .await
            .unwrap()
            .removed,
        0
    );
    assert_eq!(
        durable
            .read(move |r| r.effect(key))
            .await
            .unwrap()
            .value
            .unwrap()
            .state,
        EffectState::Unknown
    );
    assert_eq!(count(&path, "durable_journal_facts"), before);
}

#[tokio::test]
async fn private_receipt_refuses_a_principal_bound_to_another_tenant() {
    let path = db("private-owner");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    let other = provisioned(&durable, "tenant-2", "principal-2").await;
    let crossed = PrincipalKey::new(other.tenant(), fx.owner.get());
    let rejected = durable
        .write(move |tx| {
            let mut request = intent(fx, b"crossed");
            request.owner = crossed;
            tx.accept(request)
        })
        .await;
    assert!(rejected.is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base);
    let _ = accept(&durable, fx, "crossed").await;
    assert_eq!(count(&path, "durable_journal_facts"), base + 1);
}
