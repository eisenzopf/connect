#![allow(dead_code)]
use connect_durable::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};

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

/// Fixed test installation ID (never a real installation's).
pub const TEST_INSTALLATION: [u8; 16] = [0x11; 16];
/// Fixed test secret for the ID codec (never a real installation's).
pub const TEST_SECRET: [u8; 32] = [0x42; 32];

/// The test installation's config: unmetered, fixed test ID and secret.
pub fn plain() -> Config {
    Config {
        installation_id: TEST_INSTALLATION,
        id_secret: TEST_SECRET,
        ..Config::default()
    }
}

/// A metered config with an owner epoch unique to this open.
pub fn metered() -> Config {
    static EPOCH: AtomicU64 = AtomicU64::new(1);
    Config {
        meter: true,
        owner_epoch: (u64::from(std::process::id()) << 20) + EPOCH.fetch_add(1, Ordering::Relaxed),
        ..plain()
    }
}

pub fn open(path: &std::path::Path) -> Durable {
    Durable::open(path, metered()).expect("open")
}

/// Reconstruct a pre-invitation test fixture before removing earlier schema
/// versions. A v10 marker on a v11 layout must still be refused.
pub fn fixture_before_invitations(db: &rusqlite::Connection) {
    fixture_before_media_reservation(db);
    db.execute_batch(
        "DELETE FROM durable_schema WHERE version=11;
         DROP TABLE durable_session_invitees;
         ALTER TABLE durable_sessions DROP COLUMN invitation_revision;
         ALTER TABLE durable_sessions DROP COLUMN invitation_terminal_op_k;",
    )
    .expect("build v10 fixture");
}

pub fn fixture_before_directory(db: &rusqlite::Connection) {
    let ddl = include_str!("../../migrations/001_durable.sql");
    let (_, tail) = ddl.split_once("-- membership.rs.").unwrap();
    let (tables, _) = tail.split_once("-- operations.rs:").unwrap();
    db.execute_batch(&format!("-- membership.rs.{tables}"))
        .unwrap();
    db.execute_batch(include_str!("../../migrations/011_session_invitees.sql"))
        .unwrap();
    assert_eq!(
        db.execute("DELETE FROM durable_schema WHERE version=17", [])
            .unwrap(),
        1
    );
}

pub fn invitation_facts(path: &std::path::Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=20",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// Restore the two historical tables using their original definitions.
pub fn fixture_before_receipt_indexes(db: &rusqlite::Connection) {
    fixture_before_directory(db);
    let original = include_str!("../../migrations/013_session_journal.sql");
    for index in ["journal_subject", "journal_conversation", "journal_phases"] {
        db.execute_batch(&format!("DROP INDEX {index}")).unwrap();
        let start = original.find(&format!("CREATE INDEX {index} ")).unwrap();
        let (sql, _) = original[start..].split_once(';').unwrap();
        db.execute_batch(sql).unwrap();
    }
    assert_eq!(
        db.execute("DELETE FROM durable_schema WHERE version=16", [])
            .unwrap(),
        1
    );
}

pub fn fixture_before_ledger_retirement(db: &rusqlite::Connection) {
    fixture_before_receipt_indexes(db);
    let original = include_str!("../../migrations/001_durable.sql");
    for name in ["durable_operation_purges", "durable_tenant_purges"] {
        let start = original.find(&format!("CREATE TABLE {name} (")).unwrap();
        let (ddl, _) = original[start..].split_once(';').unwrap();
        db.execute_batch(ddl).expect("restore historical ledger");
    }
    assert_eq!(
        db.execute("DELETE FROM durable_schema WHERE version=15", [])
            .unwrap(),
        1
    );
}

pub fn fixture_before_installation_order(db: &rusqlite::Connection) {
    fixture_before_ledger_retirement(db);
    db.execute_batch(
        "DROP INDEX journal_position;
         DROP INDEX journal_prefix;
         ALTER TABLE durable_journal_facts DROP COLUMN ordinary_anchor;
         DELETE FROM durable_schema WHERE version=14;",
    )
    .expect("build v13 fixture");
}

pub fn assert_no_legacy_purges(path: &std::path::Path) {
    let db = rusqlite::Connection::open(path).unwrap();
    let tables: i64 = db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE name IN ('durable_operation_purges','durable_tenant_purges')",
        [],
        |r| r.get(0),
    ).unwrap();
    assert_eq!(tables, 0);
}

pub fn fixture_before_media_reservation(db: &rusqlite::Connection) {
    fixture_before_ledger_retirement(db);
    db.execute_batch(
        "DELETE FROM durable_schema WHERE version IN (13,14);
         DROP TABLE durable_journal_deliveries;
         DROP TABLE durable_journal_facts;
         DELETE FROM durable_schema WHERE version=12;
         ALTER TABLE durable_operations RENAME COLUMN media_reservation TO video_reservation;",
    )
    .expect("build v11 fixture");
}

/// Wait until the worker has drained the queue and is inside a lone
/// transaction. Only then can a test enqueue a deterministic next group.
/// A successful try_write by itself says nothing about which drain will
/// include the following job.
pub fn running_blocker(durable: &Durable) -> (std::sync::mpsc::Sender<()>, Pending<()>) {
    let (enter, entered) = std::sync::mpsc::channel();
    let (hold, release) = std::sync::mpsc::channel();
    let blocker = durable
        .try_write(move |_| {
            enter.send(()).expect("notify test");
            let _ = release.recv();
            Ok(())
        })
        .expect("queue blocker");
    entered.recv().expect("worker entered the blocker");
    (hold, blocker)
}

/// The keys one test works with: a tenant and its principal (provisioned
/// once per file), a fresh block per runtime keyspace (reserved at every
/// fixture, as a restart does), and a conversation and session from them.
#[derive(Clone, Copy, Debug)]
pub struct Fixture {
    pub tenant: TenantKey,
    pub owner: PrincipalKey,
    pub conversation: ConversationKey,
    pub session: SessionKey,
    pub blocks: [KeyBlock; 3],
}

/// Capture the actual cursor before a fresh installation's first operation.
/// Verify the complete private prefix so an unexpected extra append cannot hide
/// behind a dynamically measured baseline.
pub async fn fixture_tip(d: &Durable, fx: Fixture) -> i64 {
    let page = d.read(|r| r.session_recovery(0, 3)).await.unwrap().value;
    assert_eq!(page.len(), 2);
    for (entry, (seq, session)) in page.iter().zip([(1, None), (2, Some(fx.session.get()))]) {
        let fact = &entry.fact;
        assert_eq!(entry.seq, seq);
        assert_eq!(fact.subject_kind, session_journal::SUBJECT_DIRECTORY);
        assert_eq!(fact.tenant_k, fx.tenant.get());
        assert_eq!(fact.conversation_k, Some(fx.conversation.get()));
        assert_eq!(fact.session_k, session);
        assert_eq!(fact.actor_k, 0);
        assert!(fact.deliveries.is_empty());
    }
    page[1].seq
}

static NEXT_KEY: AtomicI64 = AtomicI64::new(1);

impl Fixture {
    /// A runtime key not used before, from this fixture's block.
    pub fn key(&self, kind: KeyKind) -> i64 {
        let block = self.blocks[kind.code() as usize - 1];
        block.first() + NEXT_KEY.fetch_add(1, Ordering::Relaxed)
    }
    pub fn new_conversation_key(&self) -> ConversationKey {
        ConversationKey::new(self.key(KeyKind::Conversation))
    }
    pub fn new_session_key(&self) -> SessionKey {
        SessionKey::new(self.key(KeyKind::Session))
    }
    pub fn new_call_key(&self) -> CallKey {
        CallKey::new(self.key(KeyKind::Call))
    }
}

/// Provision `tenant`/`principal` unless the file already has them
/// (provisioning reads; never on the call path).
pub async fn provisioned(durable: &Durable, tenant: &str, principal: &str) -> PrincipalKey {
    let (tenant, principal) = (tenant.to_owned(), principal.to_owned());
    durable
        .write(move |tx| {
            let found = tx.reads().tenant_by_id(&tenant)?;
            let t = match found {
                Some(t) => t,
                None => tx.provision_tenant(&tenant)?,
            };
            let found = tx.reads().principal_by_id(t, &principal)?;
            match found {
                Some(p) => Ok(p),
                None => tx.provision_principal(t, &principal),
            }
        })
        .await
        .expect("provision")
        .value
}

pub async fn fixture(durable: &Durable) -> Fixture {
    let owner = provisioned(durable, "tenant-1", "identity-1").await;
    durable
        .write(move |tx| {
            let blocks = [
                tx.reserve_block(KeyKind::Conversation)?,
                tx.reserve_block(KeyKind::Session)?,
                tx.reserve_block(KeyKind::Call)?,
            ];
            let tenant = owner.tenant();
            let conversation =
                tx.new_conversation(tenant, ConversationKey::new(blocks[0].first()))?;
            let session = tx.new_session(conversation, SessionKey::new(blocks[1].first()))?;
            Ok(Fixture {
                tenant,
                owner,
                conversation,
                session,
                blocks,
            })
        })
        .await
        .expect("fixture")
        .value
}

/// After a reopen: the same tenant and principal, fresh blocks, and a new
/// conversation and session.
pub async fn fixture_again(durable: &Durable) -> Fixture {
    fixture(durable).await
}

/// `n` more principals of the fixture's tenant, provisioned in one job.
pub async fn principals(
    durable: &Durable,
    fx: Fixture,
    prefix: &str,
    n: usize,
) -> Vec<PrincipalKey> {
    let prefix = prefix.to_owned();
    durable
        .write(move |tx| {
            (0..n)
                .map(|i| tx.provision_principal(fx.tenant, &format!("{prefix}-{i}")))
                .collect()
        })
        .await
        .expect("principals")
        .value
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
        journal: None,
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
        tenant: fx.tenant,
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
