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
                            idempotency_key: b"invite-op-crash",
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
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].state, EffectState::Unknown);
    let fx = fixture_again(&durable).await;
    let journal = durable
        .read(move |r| r.journal_after(fx.owner, 0, 10))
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
                    idempotency_key: b"k-live",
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
        idempotency_key: _,
        provider_ref: _,
    } = EffectIntent {
        provider: Provider::SipInitial,
        idempotency_key: b"k",
        provider_ref: None,
    };
    let source = include_str!("../src/external_effects.rs");
    let inserts: Vec<&str> = source
        .match_indices("INSERT INTO durable_external_effects")
        .map(|(at, _)| &source[at..at + source[at..].find("\")").unwrap_or(0)])
        .collect();
    assert_eq!(inserts.len(), 1, "one insert path");
    assert!(
        inserts[0].ends_with("VALUES(?1,?2,?3,?4,1,?5,?6,?7)"),
        "{}",
        inserts[0]
    );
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
