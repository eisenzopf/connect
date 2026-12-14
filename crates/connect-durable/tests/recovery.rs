//! Crash and restart with a real process abort. The store does not decide at
//! open; the service reads the unfinished rows and applies the owner's
//! close-outs (`common::recover`), as it will with the runtime's function.
mod common;
use common::*;
use connect_durable::*;

const CRASH_DB: &str = "CONNECT_DURABLE_CRASH_DB";
const CRASH_MODE: &str = "CONNECT_DURABLE_CRASH_MODE";

/// Child half: accept, journal, optionally begin an external attempt, then
/// abort without finishing. A no-op unless the parent set the path.
#[test]
fn crash_child() {
    let Some(path) = std::env::var_os(CRASH_DB) else {
        return;
    };
    let send = std::env::var(CRASH_MODE).as_deref() == Ok("send");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let durable = open(std::path::Path::new(&path));
        let fx = fixture(&durable).await;
        let mut handle = accept(&durable, fx, "op-crash").await;
        durable
            .write(move |tx| {
                let link = handle.link();
                let r = [member(fx)];
                tx.append(&event(fx, EventKind::OperationAccepted, Some(&link), &r))?;
                if send {
                    tx.begin_effect(
                        &mut handle,
                        EffectIntent {
                            provider: Provider::SipInitial,
                            provider_ref: None,
                        },
                    )?;
                }
                Ok(())
            })
            .await
            .expect("write");
        std::process::abort();
    });
}

fn crash(path: &std::path::Path, mode: &str) {
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["crash_child", "--exact", "--nocapture", "--test-threads=1"])
        .env(CRASH_DB, path)
        .env(CRASH_MODE, mode)
        .status()
        .expect("spawn child");
    assert!(!status.success(), "the child aborted");
}

#[tokio::test]
async fn crash_while_committing_closes_unknown_and_never_resubmits() {
    let path = db("crash-send");
    crash(&path, "send");
    let durable = open(&path);
    let counters = durable.counters();
    assert_eq!(counters.live_operations, 1, "rebuilt at open");
    assert_eq!(counters.journal_events, 1);
    assert_eq!(counters.journal_deliveries, 1);
    let (ops, effects) = durable
        .read(|r| Ok((r.unfinished_operations()?, r.unfinished_effects()?)))
        .await
        .expect("read")
        .value;
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].state, OperationState::Committing);
    assert_eq!(ops[0].revision, 2);
    assert_ne!(ops[0].owner_epoch, durable.owner_epoch());
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].state, EffectState::Submitting);

    let (closed, unknown) = recover(&durable).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].state, OperationState::Unknown);
    assert_eq!(closed[0].status(), Ok(Status::Unknown));
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].state, EffectState::Unknown);
    let fx = fixture_again(&durable).await;
    let journal = durable
        .read(move |r| {
            // The child's conversation: the first key of the first block.
            r.journal_after(fx.owner, &[ConversationKey::new(BLOCK_KEYS)], 0, 10)
        })
        .await
        .expect("read")
        .value;
    assert_eq!(journal.len(), 1, "the committed append survived the crash");

    durable.close();
    let durable = open(&path);
    let (closed, unknown) = recover(&durable).await;
    assert!(closed.is_empty() && unknown.is_empty());

    // The client retries: an Unknown operation answers with its record.
    let fx = fixture_again(&durable).await;
    let replay = durable
        .write(move |tx| tx.accept(intent(fx, b"op-crash")))
        .await
        .expect("retry")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("an unknown operation is not started again")
    };
    assert_eq!(record.state, OperationState::Unknown);
    let effect = unknown_effect(&durable).await;
    durable
        .write(move |tx| tx.settle_effect(effect, Settlement::Confirmed, Some("call-9")))
        .await
        .expect("status answer");
    let settled = durable
        .write(move |tx| {
            tx.reconcile_operation(record.op, record.revision, Outcome::Succeeded(None))
        })
        .await
        .expect("reconcile")
        .value;
    assert_eq!(settled.state, OperationState::Succeeded);
}

async fn unknown_effect(durable: &Durable) -> EffectKey {
    durable
        .read(|r| r.unfinished_effects())
        .await
        .expect("read")
        .value[0]
        .effect
}

#[tokio::test]
async fn crash_before_any_send_fails_interrupted_and_the_retry_starts_again() {
    let path = db("crash-accept");
    crash(&path, "accept");
    let durable = open(&path);
    let (closed, unknown) = recover(&durable).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].state, OperationState::Failed);
    assert_eq!(closed[0].code, Some(FailureCode::Interrupted));
    // Recovery maps the stored pair back; a dropped code would not read
    // as Interrupted.
    assert_eq!(closed[0].status(), Ok(Status::Interrupted));
    let reread = durable
        .read({
            let op = closed[0].op;
            move |r| r.operation_by_key(op)
        })
        .await
        .expect("read")
        .value
        .expect("row");
    assert_eq!(reread.status(), Ok(Status::Interrupted));
    assert!(unknown.is_empty());

    let fx = fixture_again(&durable).await;
    let retry = accept(&durable, fx, "op-crash").await;
    assert_eq!(retry.op(), closed[0].op);
    durable
        .write(move |tx| tx.finish(retry, Outcome::Succeeded(Some(b"attempt-2"))))
        .await
        .expect("finish");
    let replay = durable
        .write(move |tx| tx.accept(intent(fx, b"op-crash")))
        .await
        .expect("replay")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Succeeded);
    assert_eq!(record.outcome.as_deref(), Some(&b"attempt-2"[..]));
}

#[tokio::test]
async fn replay_after_restart_returns_the_stored_outcome() {
    let path = db("replay");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-1").await;
    durable
        .write(move |tx| {
            tx.finish(
                handle,
                Outcome::Failed {
                    code: FailureCode::Refused,
                    payload: Some(b"refused"),
                },
            )
        })
        .await
        .expect("finish");
    durable.close();
    let durable = open(&path);
    let (closed, _) = recover(&durable).await;
    assert!(closed.is_empty(), "finished operations are left alone");
    let fx = fixture_again(&durable).await;
    let replay = durable
        .write(move |tx| tx.accept(intent(fx, b"op-1")))
        .await
        .expect("replay")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(record.code, Some(FailureCode::Refused));
    let waited = durable
        .wait_outcome(record.op)
        .await
        .expect("already final");
    assert_eq!(waited, record);
}

#[tokio::test]
async fn recovery_leaves_the_current_process_rows_alone() {
    let durable = open(&db("current"));
    let fx = fixture(&durable).await;
    let mut handle = accept(&durable, fx, "op-live").await;
    durable
        .write(move |tx| {
            tx.begin_effect(
                &mut handle,
                EffectIntent {
                    provider: Provider::SipInitial,
                    provider_ref: None,
                },
            )
        })
        .await
        .expect("begin");
    let (closed, unknown) = recover(&durable).await;
    assert!(closed.is_empty() && unknown.is_empty());
}

/// Counter-test: the only way to write an attempt is `begin_effect`, whose
/// intent has no state to choose (this exhaustive literal stops compiling if
/// one is added) and whose INSERT writes Submitting (1) literally.
#[test]
fn a_prepared_or_in_process_attempt_cannot_be_written() {
    let EffectIntent {
        provider: _,
        provider_ref: _,
    } = EffectIntent {
        provider: Provider::SipInitial,
        provider_ref: None,
    };
    let source = include_str!("../src/external_effects.rs");
    assert_eq!(
        source
            .matches("INSERT INTO durable_external_effects")
            .count(),
        1,
        "one insert path"
    );
    // The single conditional INSERT still writes state 1 literally.
    assert!(source.contains("INSERT INTO durable_external_effects(effect_k,op_k,provider,state,owner_epoch,provider_ref,created_at) SELECT ?1,?2,?3,1,?4,?5,?6 WHERE ?7 IS NULL OR {}"));
    for phase in ["Prepared", "prepared", "in-process", "in_process"] {
        let code: String = source
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect();
        assert!(
            !code.contains(phase),
            "external_effects code mentions {phase}"
        );
    }
}

/// An Accepted row past its deadline closes as Failed with code `expired`,
/// and reads back as Expired.
#[tokio::test]
async fn an_expired_operation_is_written_failed_expired_and_mapped_back() {
    let path = db("expired");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let id = b"op-expired".to_vec();
    durable
        .write(move |tx| {
            tx.accept(AcceptIntent {
                expires_at: Some(1_000),
                ..intent(fx, &id)
            })
            .map(accepted)
        })
        .await
        .expect("accept");
    durable.close();
    let durable = open(&path);
    let (closed, _) = recover(&durable).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].state, OperationState::Failed);
    assert_eq!(closed[0].code, Some(FailureCode::Expired));
    assert_eq!(closed[0].status(), Ok(Status::Expired));
    // An expired operation is not retryable: the retry replays it.
    let fx = fixture_again(&durable).await;
    let replay = durable
        .write(move |tx| tx.accept(intent(fx, b"op-expired")))
        .await
        .expect("retry")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("expired is final")
    };
    assert_eq!(record.status(), Ok(Status::Expired));
}

/// The mapping both ways, and its counter-tests: every status round-trips,
/// and a dropped or misplaced code is refused rather than read as another
/// status.
#[test]
fn status_codes_round_trip_and_a_dropped_code_fails() {
    let all = [
        Status::Accepted,
        Status::Committing,
        Status::Succeeded,
        Status::Failed(FailureCode::Refused),
        Status::Failed(FailureCode::Timeout),
        Status::Interrupted,
        Status::Expired,
        Status::Cancelled,
        Status::Unknown,
    ];
    for status in all {
        let (state, code) = status.stored();
        assert_eq!(Status::from_stored(state, code), Ok(status), "{status:?}");
    }
    assert_eq!(
        Status::Interrupted.stored(),
        (OperationState::Failed, Some(FailureCode::Interrupted))
    );
    assert_eq!(
        Status::Expired.stored(),
        (OperationState::Failed, Some(FailureCode::Expired))
    );
    assert_ne!(Status::Interrupted.stored(), Status::Expired.stored());
    // Dropped code.
    assert!(Status::from_stored(OperationState::Failed, None).is_err());
    // Misplaced code.
    for state in [
        OperationState::Accepted,
        OperationState::Committing,
        OperationState::Succeeded,
        OperationState::Cancelled,
        OperationState::Unknown,
    ] {
        assert!(Status::from_stored(state, Some(FailureCode::Interrupted)).is_err());
    }
    // There is a cancelled state and no cancel-requested column.
    assert_eq!(OperationState::Cancelled.code(), 5);
    let migration = include_str!("../migrations/001_durable.sql");
    assert!(!migration.contains("cancel_requested"));
}
