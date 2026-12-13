//! Crash and restart with a real process abort. The store does not decide at
//! open; the service reads the unfinished rows and applies the owner's
//! close-outs (`common::recover`), as it will with the runtime's function.
mod common;
use common::*;
use connect_durable::*;

const CRASH_DB: &str = "CONNECT_DURABLE_CRASH_DB";
const CRASH_MODE: &str = "CONNECT_DURABLE_CRASH_MODE";

/// Child half: accept, optionally begin an external attempt, then abort
/// without finishing. A no-op unless the parent set the database path.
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
        let handle = accept(&durable, "op-crash").await;
        durable
            .write(move |tx| {
                let link = handle.link();
                tx.append(&[entry("j-accepted", Some(&link))])?;
                if send {
                    tx.begin_effect(
                        &handle,
                        EffectIntent {
                            id: "fx-crash",
                            provider: "sip-initial",
                            idempotency_key: "invite-op-crash",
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
    let (unfinished_ops, unfinished_effects) = durable
        .read(|r| Ok((r.unfinished_operations()?, r.unfinished_effects()?)))
        .await
        .expect("read")
        .value;
    // The plain rows recovery needs: state, revision, owner epoch, deadline.
    assert_eq!(unfinished_ops.len(), 1);
    assert_eq!(unfinished_ops[0].state, OperationState::Committing);
    assert_eq!(unfinished_ops[0].revision, 2);
    assert_ne!(unfinished_ops[0].owner_epoch, durable.owner_epoch());
    assert_eq!(unfinished_effects.len(), 1);
    assert_eq!(unfinished_effects[0].state, EffectState::Submitting);

    let (closed, unknown) = recover(&durable).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].state, OperationState::Unknown);
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].state, EffectState::Unknown);
    let journal = durable
        .read(|r| r.journal_after("identity-1", 0, 10))
        .await
        .expect("read")
        .value;
    assert_eq!(journal.len(), 1, "the committed append survived the crash");

    // A second restart decides nothing more.
    durable.close();
    let durable = open(&path);
    let (closed, unknown) = recover(&durable).await;
    assert!(closed.is_empty() && unknown.is_empty());

    // The client retries: an Unknown operation answers with its record.
    let k = key("op-crash");
    let replay = durable
        .write(move |tx| tx.accept(intent(&k)))
        .await
        .expect("retry")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("an unknown operation is not started again")
    };
    assert_eq!(record.state, OperationState::Unknown);
    // A provider status answer settles the attempt, then the operation.
    durable
        .write(|tx| tx.settle_effect("fx-crash", Settlement::Confirmed, Some("call-9"), None))
        .await
        .expect("status answer");
    let settled = durable
        .write(move |tx| {
            tx.reconcile_operation(record.record_id, record.revision, Outcome::Succeeded(None))
        })
        .await
        .expect("reconcile")
        .value;
    assert_eq!(settled.state, OperationState::Succeeded);
}

#[tokio::test]
async fn crash_before_any_send_fails_interrupted_and_the_retry_starts_again() {
    let path = db("crash-accept");
    crash(&path, "accept");
    let durable = open(&path);
    let (closed, unknown) = recover(&durable).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].state, OperationState::Failed);
    assert_eq!(closed[0].code.as_deref(), Some(INTERRUPTED));
    assert!(unknown.is_empty());

    // The client retries with the same operation ID: a new attempt.
    let retry = accept(&durable, "op-crash").await;
    assert_eq!(retry.attempt(), 2);
    assert_eq!(retry.record_id(), closed[0].record_id);
    durable
        .write(move |tx| tx.finish(retry, Outcome::Succeeded(Some(r#"{"attempt":2}"#))))
        .await
        .expect("finish");
    // Idempotent replay by operation ID returns the final outcome.
    let k = key("op-crash");
    let replay = durable
        .write(move |tx| tx.accept(intent(&k)))
        .await
        .expect("replay")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Succeeded);
    assert_eq!(record.attempt, 2);
    assert_eq!(record.outcome_json.as_deref(), Some(r#"{"attempt":2}"#));
}

#[tokio::test]
async fn replay_after_restart_returns_the_stored_outcome() {
    let path = db("replay");
    let durable = open(&path);
    let handle = accept(&durable, "op-1").await;
    durable
        .write(move |tx| {
            tx.finish(
                handle,
                Outcome::Failed {
                    code: "refused",
                    outcome_json: Some(r#"{"code":"refused"}"#),
                },
            )
        })
        .await
        .expect("finish");
    durable.close();
    let durable = open(&path);
    let (closed, _) = recover(&durable).await;
    assert!(closed.is_empty(), "finished operations are left alone");
    let k = key("op-1");
    let replay = durable
        .write(move |tx| tx.accept(intent(&k)))
        .await
        .expect("replay")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("expected replay")
    };
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(record.code.as_deref(), Some("refused"));
    let waited = durable
        .wait_outcome(record.key.clone())
        .await
        .expect("already final");
    assert_eq!(waited, record);
}

#[tokio::test]
async fn recovery_leaves_the_current_process_rows_alone() {
    let durable = open(&db("current"));
    let handle = accept(&durable, "op-live").await;
    durable
        .write(move |tx| {
            tx.begin_effect(
                &handle,
                EffectIntent {
                    id: "fx-live",
                    provider: "sip-initial",
                    idempotency_key: "k-live",
                    provider_ref: None,
                },
            )
        })
        .await
        .expect("begin");
    let (closed, unknown) = recover(&durable).await;
    assert!(closed.is_empty() && unknown.is_empty());
}

/// Ruling: the attempt is on disk as Submitting before `begin_effect`'s
/// write returns, seen by an independent connection.
#[tokio::test]
async fn begin_effect_commits_submitting_before_it_returns() {
    let path = db("begin-commit");
    let durable = open(&path);
    let handle = accept(&durable, "op-1").await;
    durable
        .write(move |tx| {
            tx.begin_effect(
                &handle,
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
    let other = rusqlite::Connection::open(&path).expect("independent connection");
    let state: String = other
        .query_row(
            "SELECT state FROM durable_external_effects WHERE id='fx-1'",
            [],
            |r| r.get(0),
        )
        .expect("committed row");
    assert_eq!(state, "submitting");
}

/// Counter-test: the only way to write an attempt is `begin_effect`, whose
/// intent has no state or reach to choose (this exhaustive literal stops
/// compiling if one is added) and whose INSERT writes `submitting` literally.
#[test]
fn a_prepared_or_in_process_attempt_cannot_be_written() {
    let EffectIntent {
        id: _,
        provider: _,
        idempotency_key: _,
        provider_ref: _,
    } = EffectIntent {
        id: "fx",
        provider: "sip-initial",
        idempotency_key: "k",
        provider_ref: None,
    };
    let source = include_str!("../src/external_effects.rs");
    let inserts: Vec<&str> = source
        .match_indices("INSERT INTO durable_external_effects")
        .map(|(at, _)| &source[at..at + source[at..].find("\")").unwrap_or(0)])
        .collect();
    assert_eq!(inserts.len(), 1, "one insert path");
    assert!(inserts[0].contains("'submitting'"), "{}", inserts[0]);
    for phase in ["prepared", "in-process", "in_process", "reach"] {
        assert!(!source.contains(phase), "external_effects mentions {phase}");
    }
}
