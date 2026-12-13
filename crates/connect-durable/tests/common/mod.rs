#![allow(dead_code)]
use connect_durable::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

pub const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
pub const OTHER_DIGEST: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

/// A fresh database path under the cargo target's test scratch directory.
pub fn db(name: &str) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("connect-durable");
    std::fs::create_dir_all(&dir).expect("scratch dir");
    let path = dir.join(format!(
        "{name}-{}-{}.sqlite",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    path
}

/// A metered config with an owner epoch unique to this open.
pub fn metered() -> Config {
    static EPOCH: AtomicU32 = AtomicU32::new(0);
    Config {
        meter: true,
        owner_epoch: format!(
            "epoch-{}-{}",
            std::process::id(),
            EPOCH.fetch_add(1, Ordering::Relaxed)
        ),
        ..Config::default()
    }
}

pub fn open(path: &std::path::Path) -> Durable {
    Durable::open(path, metered()).expect("open")
}

/// What the service does at start-up, with the owner's rules as the
/// runtime's recovery function applies them: an Accepted row of a dead
/// process closes Failed/interrupted (expired past its deadline), a
/// Committing row Unknown, a submitting attempt unknown.
pub async fn recover(durable: &Durable) -> (Vec<OperationRecord>, Vec<EffectRecord>) {
    let current = durable.owner_epoch().to_owned();
    durable
        .write(move |tx| {
            let (operations, effects) = {
                let reads = tx.reads();
                (reads.unfinished_operations()?, reads.unfinished_effects()?)
            };
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(1);
            let mut closed = Vec::new();
            for op in operations.iter().filter(|op| op.owner_epoch != current) {
                let close = match op.state {
                    OperationState::Accepted if op.expires_at.is_some_and(|at| at <= now) => {
                        Close::Expired
                    }
                    OperationState::Accepted => Close::Interrupted,
                    OperationState::Committing => Close::Unknown,
                    _ => continue,
                };
                closed.push(tx.close_operation(op.record_id, op.state, op.revision, close)?);
            }
            let mut unknown = Vec::new();
            for effect in effects
                .iter()
                .filter(|e| e.owner_epoch != current && e.state == EffectState::Submitting)
            {
                unknown.push(tx.close_effect_unknown(&effect.id, &effect.owner_epoch)?);
            }
            Ok((closed, unknown))
        })
        .await
        .expect("recover")
        .value
}

pub fn key(operation: &str) -> OperationKey {
    OperationKey::new("tenant-1", "identity-1", operation)
}

pub fn intent(key: &OperationKey) -> AcceptIntent<'_> {
    AcceptIntent {
        key,
        command_type: "connection.replace",
        digest: DIGEST,
        conversation_id: Some("conversation-1"),
        session_id: Some("session-1"),
        intent_json: Some(r#"{"connection_id":"c-1"}"#),
        expires_at: None,
    }
}

/// An entry consistent with its basis: participant p-1 at epoch 2 of 2,
/// resource revision 7.
pub fn entry<'a>(id: &'a str, operation: Option<&'a OperationLink>) -> JournalEntry<'a> {
    JournalEntry {
        id,
        recipient: "identity-1",
        conversation_id: "conversation-1",
        kind: "connection_replaced",
        resource: Resource {
            kind: "session",
            id: "session-1",
        },
        resource_revision: 7,
        recipient_participant_id: Some("p-1"),
        recipient_epoch: Some(2),
        operation,
        source: None,
        body_json: Some(r#"{"connection_id":"c-1"}"#),
        observed_at: None,
        basis: Basis {
            membership: Some(Membership {
                participant_id: "p-1",
                epoch: 2,
            }),
            resource_revision: 7,
        },
    }
}

pub fn accepted(answer: Accept) -> Accepted {
    match answer {
        Accept::New(accepted) => accepted,
        Accept::Replay(record) => panic!("expected a new operation, got {record:?}"),
    }
}

/// Accept `operation` in its own transaction and return the handle.
pub async fn accept(durable: &Durable, operation: &str) -> Accepted {
    let key = key(operation);
    durable
        .write(move |tx| tx.accept(intent(&key)).map(accepted))
        .await
        .expect("accept")
        .value
}
