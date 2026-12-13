#![allow(dead_code)]
use connect_durable::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

pub const DIGEST: [u8; 32] = [7; 32];
pub const OTHER_DIGEST: [u8; 32] = [9; 32];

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
    static EPOCH: AtomicU64 = AtomicU64::new(1);
    Config {
        meter: true,
        owner_epoch: (u64::from(std::process::id()) << 20) + EPOCH.fetch_add(1, Ordering::Relaxed),
        ..Config::default()
    }
}

pub fn open(path: &std::path::Path) -> Durable {
    Durable::open(path, metered()).expect("open")
}

/// The keys one test works with: a tenant, its principal, a conversation
/// and a session. The tenant and principal stay pinned.
#[derive(Clone, Copy, Debug)]
pub struct Fixture {
    pub tenant: TenantKey,
    pub owner: PrincipalKey,
    pub conversation: ConversationKey,
    pub session: SessionKey,
}

pub async fn fixture(durable: &Durable) -> Fixture {
    durable
        .write(|tx| {
            let tenant = tx.tenant("tenant-1")?;
            let owner = tx.principal(tenant, "identity-1")?;
            let conversation = tx.new_conversation(tenant)?;
            let session = tx.new_session(conversation)?;
            Ok(Fixture {
                tenant,
                owner,
                conversation,
                session,
            })
        })
        .await
        .expect("fixture")
        .value
}

/// The same tenant and principal, re-resolved after a reopen (a miss: one
/// read each), with a fresh conversation and session.
pub async fn fixture_again(durable: &Durable) -> Fixture {
    fixture(durable).await
}

pub fn intent(fx: Fixture, operation_id: &[u8]) -> AcceptIntent<'_> {
    AcceptIntent {
        owner: fx.owner,
        operation_id,
        command: Command::ConnectionReplace,
        digest: &DIGEST,
        session: Some(fx.session),
        terminal_reserve: Some(2),
        expires_at: None,
    }
}

pub fn accepted(answer: Accept) -> Accepted {
    match answer {
        Accept::New(accepted) => accepted,
        Accept::Replay(record) => panic!("expected a new operation, got {record:?}"),
    }
}

/// Accept `operation` in its own job and return the handle.
pub async fn accept(durable: &Durable, fx: Fixture, operation: &str) -> Accepted {
    let id = operation.as_bytes().to_vec();
    durable
        .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
        .await
        .expect("accept")
        .value
}

/// The owner as a member at epoch 2 of 2, for recipient checks.
pub fn member(fx: Fixture) -> Recipient {
    Recipient {
        recipient: fx.owner,
        epoch: Some(2),
        membership: Some(Membership { epoch: 2 }),
    }
}

/// An event consistent with its basis (resource revision 7).
pub fn event<'a>(
    fx: Fixture,
    kind: EventKind,
    operation: Option<&'a OperationLink>,
    recipients: &'a [Recipient],
) -> JournalEvent<'a> {
    JournalEvent {
        conversation: fx.conversation,
        kind,
        resource: Resource {
            kind: ResourceKind::Session,
            key: fx.session.get(),
        },
        resource_revision: 7,
        operation,
        source: None,
        body: Some(b"\x01\x02connection c-1"),
        observed_at: None,
        basis: Basis {
            resource_revision: 7,
        },
        recipients,
    }
}

/// What the service does at start-up, with the owner's rules as the
/// runtime's recovery function applies them.
pub async fn recover(durable: &Durable) -> (Vec<OperationRecord>, Vec<EffectRecord>) {
    let current = durable.owner_epoch();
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
                closed.push(tx.close_operation(op.op, op.state, op.revision, close)?);
            }
            let mut unknown = Vec::new();
            for effect in effects
                .iter()
                .filter(|e| e.owner_epoch != current && e.state == EffectState::Submitting)
            {
                unknown.push(tx.close_effect_unknown(effect.effect, effect.owner_epoch)?);
            }
            Ok((closed, unknown))
        })
        .await
        .expect("recover")
        .value
}

/// Row count through an independent connection: the ground truth the O(1)
/// counters are compared with.
pub fn count(path: &std::path::Path, table: &str) -> i64 {
    let c = rusqlite::Connection::open(path).expect("open");
    c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .expect("count")
}
