//! Start-up recovery against a real `connect-durable` file: the process that
//! accepted the replaces is gone; the next one closes them and holds their
//! capacity again before admitting anything.
use super::*;
use crate::session_runtime::durable_binding::{DurableBinding, JournalWriter};
use crate::session_runtime::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableSink, ExternalAttempt, OperationKey,
};
use connect_session_runtime::capacity::{CapacityLedger, Units};
use std::sync::Arc;

pub(in crate::session_runtime) const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000001";

/// Native fixture with a single conversation. Use the registered movement
/// projection so recovery must write the addressed terminal in the ledger.
struct MovementJournal;
impl JournalWriter for MovementJournal {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[connect_store::RuntimeJournalEntry],
    ) -> durable::Result<()> {
        tx.append_transition_journal(entries)
    }
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        Ok(None)
    }
    fn conversation_in(
        &self,
        _tx: &mut durable::Tx<'_>,
        _key: i64,
    ) -> durable::Result<Option<String>> {
        Ok(Some("cnv".to_owned()))
    }
}

impl DurableBinding {
    /// Protocol fixture for a physical adapter that completed all three
    /// preparations. Every ticket must commit before the corresponding
    /// confirmation, exactly as on the installed native path.
    pub(in crate::session_runtime) fn confirm_native_setup_for_test(
        &self,
        runtime: &tokio::runtime::Handle,
        accepted: &AcceptedRef,
        target: &str,
        digest: &str,
    ) {
        self.native_setup_fixture(runtime, accepted, target, digest, false);
    }

    fn native_setup_fixture(
        &self,
        runtime: &tokio::runtime::Handle,
        accepted: &AcceptedRef,
        target: &str,
        digest: &str,
        withdraw: bool,
    ) {
        use durable::movement_ledger::{Setup, Step};
        let request = crate::session_runtime::durable_binding::digest_bytes(digest);
        runtime.block_on(async {
            for step in [Step::Prepare, Step::Allocate, Step::Start] {
                let setup = Setup {
                    step,
                    target: target.into(),
                    generation: 2,
                    endpoint: "old-endpoint".into(),
                    device: "new-device".into(),
                    binding: (step != Step::Prepare).then_some(1),
                    request,
                };
                let record_id = accepted.record_id.clone();
                let revision = accepted.accepted_revision;
                let ticket = self
                    .durable()
                    .write(move |tx| tx.begin_setup(&record_id, revision, setup))
                    .await
                    .unwrap()
                    .value;
                let record = accepted.record_id.clone();
                self.durable()
                    .write(move |tx| {
                        if step == Step::Start && withdraw {
                            tx.record_cancelled_start(ticket, &record, revision)
                        } else {
                            tx.confirm_setup(ticket)
                        }
                    })
                    .await
                    .unwrap();
            }
        });
    }
}

fn open(path: &std::path::Path, epoch: u64) -> Arc<durable::Durable> {
    Arc::new(
        durable::Durable::open(
            path,
            crate::session_runtime::durable_open::test_config(epoch),
        )
        .unwrap(),
    )
}

/// The journal writer of a real start: its append checks rooms, identities
/// and members through this Store's installed owner, not through SQL rows.
pub(in crate::session_runtime) fn open_bound(
    path: &std::path::Path,
    epoch: u64,
    world: &crate::session_runtime::durable_open::TestStore,
) -> Arc<durable::Durable> {
    let mut config = crate::session_runtime::durable_open::test_config(epoch);
    config.transition_journal = Some(
        world
            .store
            .session_capacity(connect_store::runtime_transition_journal())
            .unwrap(),
    );
    Arc::new(durable::Durable::open(path, config).unwrap())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn accept(sink: &DurableBinding, operation: &str, expires_at: Option<i64>) -> AcceptedRef {
    // The movement fixture has no live roster or media.
    let scope = durable::ReplacementAuthority {
        private_consultation: None,
        transport: Some(connect_durable::ReplacementTransport::Native),
        actor_participant_id: "participant-idn".into(),
        actor_epoch: 1,
        initiator_identity: "idn".into(),
        retained_identity: "retained".into(),
        source_connection_id: "conn-1".into(),
        retained_connection_id: "conn-2".into(),
        candidate_connection_id: None,
        video: None,
    };
    accept_in(sink, operation, expires_at, "cnv", 7, "idn", scope)
}

pub(in crate::session_runtime) fn accept_in(
    sink: &DurableBinding,
    operation: &str,
    expires_at: Option<i64>,
    conversation: &str,
    conversation_k: i64,
    owner: &str,
    authority: durable::ReplacementAuthority,
) -> AcceptedRef {
    let record = AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: owner.into(),
            operation: operation.into(),
            keys: crate::session_runtime::durable_open::TEST_KEYS,
        },
        command_type: "connection.replace",
        digest: DIGEST.into(),
        conversation: conversation.into(),
        conversation_k,
        session: "ses".into(),
        connection: Some("conn-1".to_owned()),
        expected_revision: Some(7),
        authority: Some(authority),
        terminal_reserve: 3,
        expires_at,
    };
    match sink.accept(&record).unwrap() {
        Accept::New(accepted) => accepted,
        other => panic!("{other:?}"),
    }
}

fn state(
    durable: &durable::Durable,
    runtime: &tokio::runtime::Runtime,
    op: &str,
) -> (durable::OperationState, Option<durable::FailureCode>) {
    let record = crate::session_runtime::durable_open::test_stored(durable, runtime, op);
    (record.state, record.code)
}

#[test]
fn a_restart_closes_unfinished_replaces_and_reholds_their_capacity_first() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    // The first process: one replace still preparing, one whose takeover was
    // sent, one past its deadline.
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            Arc::new(MovementJournal),
            runtime.handle().clone(),
        );
        accept(&sink, "op-preparing", None);
        let sent = accept(&sink, "op-sent", None);
        sink.confirm_native_setup_for_test(runtime.handle(), &sent, "successor", DIGEST);
        sink.begin_external(
            &sent,
            &ExternalAttempt {
                id: "op-sent:takeover:1".into(),
                provider: "device-takeover",
                idempotency_key: "op-sent:1".into(),
            },
        )
        .unwrap();
        accept(&sink, "op-late", Some(1));
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    // The next process recovers before it admits anything.
    let durable = open(&path, 2);
    let recovered = runtime
        .block_on(recover_unfinished(
            &durable,
            Arc::new(MovementJournal),
            now_ms(),
        ))
        .unwrap();
    assert_eq!(recovered.closed.len(), 3);
    assert_eq!(recovered.effects, 1);
    assert!(recovered.teardown.is_empty());
    assert_eq!(
        state(&durable, &runtime, "op-preparing"),
        (
            durable::OperationState::Failed,
            Some(durable::FailureCode::Interrupted)
        )
    );
    assert_eq!(
        state(&durable, &runtime, "op-sent"),
        (durable::OperationState::Unknown, None)
    );
    assert_eq!(
        state(&durable, &runtime, "op-late"),
        (
            durable::OperationState::Failed,
            Some(durable::FailureCode::Expired)
        )
    );
    // Only Unknown still owes a finish and is held again, with the reserve
    // its admission took. Interrupted and Expired are finished failures and
    // hold nothing; an interrupted retry is a new admission (D6/D7).
    let mut reheld: Vec<&str> = recovered
        .rehold
        .iter()
        .map(|r| r.original.as_str())
        .collect();
    reheld.sort_unstable();
    let scoped = replacement_id(1, 1, "op-sent").unwrap();
    assert_eq!(reheld, [scoped.as_str()]);
    let mut ledger: CapacityLedger<connect_session_runtime::OriginalId> = CapacityLedger::new();
    for entry in &recovered.rehold {
        ledger
            .rehold(entry.original.clone(), entry.tenant.clone(), entry.kind)
            .unwrap();
    }
    // Held under the row's own tenant key: no tenant lookup at recovery.
    let tenant = crate::session_runtime::replace::capacity_tenant(
        crate::session_runtime::durable_open::TEST_KEYS.tenant,
    )
    .unwrap();
    assert_ne!(
        ledger.held(connect_session_runtime::capacity::Scope::Tenant(&tenant)),
        Units::default()
    );
    // A second restart closes nothing more and re-holds the Unknown one.
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 3);
    let again = runtime
        .block_on(recover_unfinished(
            &durable,
            Arc::new(MovementJournal),
            now_ms(),
        ))
        .unwrap();
    assert!(again.closed.is_empty());
    assert_eq!(again.effects, 0);
    assert_eq!(again.rehold.len(), 1);
    assert_eq!(again.rehold[0].original, scoped);
}

#[test]
fn recovery_leaves_the_current_process_alone() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let durable = open(&dir.path().join("state.sqlite"), 4);
    crate::session_runtime::durable_open::test_provision(&durable, &runtime);
    let sink = DurableBinding::new(
        durable.clone(),
        Arc::new(MovementJournal),
        runtime.handle().clone(),
    );
    accept(&sink, "op-live", None);
    let recovered = runtime
        .block_on(recover_unfinished(
            &durable,
            Arc::new(MovementJournal),
            now_ms(),
        ))
        .unwrap();
    assert!(recovered.closed.is_empty());
    assert!(recovered.rehold.is_empty());
    assert_eq!(
        state(&durable, &runtime, "op-live"),
        (durable::OperationState::Accepted, None)
    );
}

/// Only used by the subprocess test. append_in stages a projection, and
/// the worker runs the fault after flushing the real journal INSERT.
struct ExitBeforeCommit(Arc<connect_store::Store>);
const EXIT_BEFORE_COMMIT: i32 = 83;
impl JournalWriter for ExitBeforeCommit {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[connect_store::RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.0.append_in(tx, entries)?;
        tx.fault_exit_after_move_insert(EXIT_BEFORE_COMMIT)
    }
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.0.unit()
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        self.0.conversation_in(tx, key)
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// Crash between the journal INSERT and COMMIT. Open a fresh process
/// and the real shared SQLite database so rollback cannot be simulated
/// by a helper returning an error or cleanly dropping the connection.
#[test]
fn process_exit_before_commit_recovers_exactly_one_journal_entry() {
    use crate::session_runtime::durable_open::TestStore;
    use crate::session_runtime::durable_sink::{Finish, JournalNote};
    use std::process::Command;
    const CHILD: &str = "CONNECT_TEST_EXIT_BEFORE_COMMIT";
    if let Some(dir) = std::env::var_os(CHILD) {
        let dir = std::path::PathBuf::from(dir);
        let path = dir.join("state.sqlite");
        let (owner, conversation, key): (String, String, String) =
            serde_json::from_slice(&std::fs::read(dir.join("fixture.json")).unwrap()).unwrap();
        let runtime = runtime();
        let store = Arc::new(connect_store::Store::open(&path, Default::default()).unwrap());
        store.load_runtime_memberships().unwrap();
        let conversation_k = store.conversation_key(&conversation).unwrap().unwrap();
        let durable = open(&path, 1);
        let world = TestStore {
            session_view: Default::default(),
            offer_directory: Default::default(),
            store: store.clone(),
            owner: owner.clone(),
            conversation: conversation.clone(),
            key,
            conversation_k,
        };
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
        let scope = world.replacement_authority("conn-1");
        let journal = Arc::new(ExitBeforeCommit(store));
        let sink = DurableBinding::new(durable, journal, runtime.handle().clone());
        let accepted = accept_in(
            &sink,
            "op-died",
            None,
            &conversation,
            conversation_k,
            &owner,
            scope,
        );
        let note = JournalNote {
            recipient: owner,
            kind: "operation_updated",
            body_json: "{}".into(),
            membership: None,
        };
        let result = sink.finish(&accepted, &Finish::Cancelled, &[note]);
        panic!("expected process exit inside the write transaction, got {result:?}");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let world = TestStore::create(&path);
    let start = world.cursor();
    let TestStore {
        session_view: _,
        offer_directory: _,
        store,
        owner,
        key,
        conversation,
        conversation_k,
    } = world;
    drop(store);
    std::fs::write(
        dir.path().join("fixture.json"),
        serde_json::to_vec(&(&owner, &conversation, &key)).unwrap(),
    )
    .unwrap();
    let name = concat!(
        module_path!(),
        "::process_exit_before_commit_recovers_exactly_one_journal_entry"
    )
    .split_once("::")
    .unwrap()
    .1;
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(EXIT_BEFORE_COMMIT));
    let runtime = runtime();
    let world = TestStore {
        session_view: Default::default(),
        offer_directory: Default::default(),
        store: Arc::new(connect_store::Store::open(&path, Default::default()).unwrap()),
        owner,
        key,
        conversation,
        conversation_k,
    };
    let durable = open(&path, 2);
    world.install_history(&durable, &runtime);
    assert_eq!(
        state(&durable, &runtime, "op-died"),
        (durable::OperationState::Accepted, None)
    );
    assert!(world.operation_events(&start).is_empty(), "no entry");
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0]["data"]["data"]["state"], "failed", "{entries:?}");
    assert_eq!(
        state(&durable, &runtime, "op-died"),
        (
            durable::OperationState::Failed,
            Some(durable::FailureCode::Interrupted)
        )
    );
    assert_eq!(entries[0]["data"]["data"]["operation_id"], "op-died");
    assert_eq!(
        entries[0]["data"]["data"]["record_id"],
        durable.ids().encode(recovered.closed[0].op)
    );
    world.release_view();
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 3);
    let world = world.reopen();
    world.install_history(&durable, &runtime);
    let again = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert!(again.closed.is_empty());
    assert_eq!(world.operation_events(&start).len(), 1, "delivered once");
}

/// A restart close-out journals its terminal entry to the owner, in the
/// conversation the accept stored, from the durable row alone, in the
/// close-out's own transaction.
#[test]
fn a_restart_close_out_is_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let start = world.cursor();
    {
        let durable = open(&path, 1);
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        accept_in(
            &sink,
            "op-cut-short",
            None,
            &world.conversation,
            world.conversation_k,
            &world.owner,
            world.replacement_authority("conn-1"),
        );
        drop(sink);
        world.release_view();
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let world = world.reopen();
    let durable = open(&path, 2);
    world.install_history(&durable, &runtime);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let op = &recovered.closed[0];
    let id = durable.ids().encode(op.op);
    assert_eq!(op.code, Some(durable::FailureCode::Interrupted));
    assert_eq!(entries[0]["event_id"], format!("rt-{id}-{}-0", op.revision));
    assert_eq!(entries[0]["conversation_id"], world.conversation);
    assert_eq!(entries[0]["kind"], "operation_updated");
    assert_eq!(entries[0]["revision"], op.revision);
    assert_eq!(entries[0]["operation_id"], "op-cut-short");
    assert_eq!(entries[0]["session_id"], "ses");
    assert_eq!(entries[0]["connection_id"], "conn-1");
    assert_eq!(
        entries[0]["data"],
        serde_json::json!({
            "kind": "operation",
            "data": {"operation_id": "op-cut-short", "record_id": id, "state": "failed"}
        })
    );
}

/// Both records must remain open if the second close-out cannot name its
/// recipient's conversation. Re-opening must not silently lose either fact.
#[test]
fn unresolved_journal_address_rolls_back_all_close_outs() {
    use crate::session_runtime::durable_open::TestStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = TestStore::create(&path);
    let start = world.cursor();
    let durable = open(&path, 1);
    world.provision_owner(&durable, &runtime);
    // Plant a crossed historical address below the service admission
    // check. The mounted service refuses such a fresh original outright.
    let conversation = world.conversation_k;
    let scope = durable::OperationSource {
        conversation_id: world.conversation.clone(),
        session_id: "ses".into(),
        connection_id: Some("conn-1".into()),
        expected_revision: Some(7),
        authority: Some(durable::OperationAuthority::Replacement(
            world.replacement_authority("conn-1"),
        )),
    };
    let keys = crate::session_runtime::durable_open::TEST_KEYS;
    for (operation, key) in [("first", conversation), ("lost", conversation + 1)] {
        let source = scope.clone();
        runtime
            .block_on(durable.write(move |tx| {
                let intent = durable::AcceptIntent {
                    owner: durable::PrincipalKey::new(
                        durable::TenantKey::new(keys.tenant),
                        keys.principal,
                    ),
                    operation_id: operation.as_bytes(),
                    command: durable::Command::ConnectionReplace,
                    digest: &[1; 32],
                    session: None,
                    terminal_reserve: Some(3),
                    expires_at: None,
                    journal: Some(key),
                };
                tx.accept_with_source(intent, Some(&source))
            }))
            .unwrap();
    }
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 2);
    world.install_history(&durable, &runtime);
    let result = runtime.block_on(recover_unfinished(&durable, world.store.clone(), now_ms()));
    assert_eq!(
        result.unwrap_err(),
        durable::Error::Invalid("unresolved journal conversation"),
        "cannot close an operation without its journal address"
    );
    for operation in ["first", "lost"] {
        assert_eq!(
            state(&durable, &runtime, operation),
            (durable::OperationState::Accepted, None)
        );
    }
    assert_eq!(world.operation_events(&start).len(), 0);
}

/// D4: a telephone replace whose dial began (Call-ID recorded) and never
/// finished closes Unknown at restart, is held again, and its call comes
/// back as a teardown by that Call-ID. A replace with only a device
/// takeover names no call. Nothing is planned to be sent again.
#[test]
fn a_restart_with_a_begun_dial_closes_unknown_and_tears_down_by_call_id() {
    restart_during_telephone_transfer(false);
}

#[test]
fn a_restart_after_the_telephone_cut_recovers_both_effects_without_redial() {
    restart_during_telephone_transfer(true);
}

fn restart_during_telephone_transfer(cut_issued: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let start = world.cursor();
    {
        let durable = open_bound(&path, 1, &world);
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        let scope = world.replacement_authority("conn-1");
        let mut telephone = scope.clone();
        telephone.transport = Some(durable::ReplacementTransport::Telephone);
        telephone.candidate_connection_id = None;
        let dialed = accept_in(
            &sink,
            "op-dialed",
            None,
            &world.conversation,
            world.conversation_k,
            &world.owner,
            telephone,
        );
        sink.begin_external(
            &dialed,
            &ExternalAttempt {
                id: "op-dialed:dial:call-9@pbx".into(),
                provider: "sip-invite",
                idempotency_key: "call-9@pbx".into(),
            },
        )
        .unwrap();
        if cut_issued {
            sink.begin_external(
                &dialed,
                &ExternalAttempt {
                    id: "op-dialed:cut:7:9:1".into(),
                    provider: "telephone-cut",
                    idempotency_key: "op-dialed:7:9:1".into(),
                },
            )
            .unwrap();
        }
        let native = accept_in(
            &sink,
            "op-native",
            None,
            &world.conversation,
            world.conversation_k,
            &world.owner,
            scope.clone(),
        );
        sink.confirm_native_setup_for_test(
            runtime.handle(),
            &native,
            scope.candidate_connection_id.as_deref().unwrap(),
            DIGEST,
        );
        sink.begin_external(
            &native,
            &ExternalAttempt {
                id: "op-native:takeover:1".into(),
                provider: "device-takeover",
                idempotency_key: "op-native:1".into(),
            },
        )
        .unwrap();
        drop(sink);
        world.release_view();
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let world = world.reopen();
    let durable = open_bound(&path, 2, &world);
    world.install_history(&durable, &runtime);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(
        state(&durable, &runtime, "op-dialed"),
        (durable::OperationState::Unknown, None)
    );
    assert_eq!(
        recovered.teardown,
        vec![Teardown {
            operation: "op-dialed".into(),
            call_id: "call-9@pbx".into(),
        }]
    );
    assert!(recovered
        .rehold
        .iter()
        .any(|r| r.original == replacement_id(1, 1, "op-dialed").unwrap()));
    assert_eq!(
        state(&durable, &runtime, "op-native"),
        (durable::OperationState::Unknown, None)
    );
    // The private SIP dial and the publication attempt are both unsettled.
    // They share an operation and must never schedule two call teardowns.
    let unfinished = |db: &durable::Durable| {
        runtime
            .block_on(db.read(|r| r.unfinished_effects()))
            .unwrap()
            .value
    };
    let effects = unfinished(&durable);
    assert_eq!(effects.len(), if cut_issued { 3 } else { 2 });
    assert!(effects
        .iter()
        .all(|e| e.state == durable::EffectState::Unknown));
    let dial = &effects[0];
    assert_eq!(dial.provider, durable::Provider::SipReplace);
    assert_eq!(dial.provider_ref.as_deref(), Some("call-9@pbx"));
    if cut_issued {
        assert_eq!(effects[1].op, dial.op);
        assert_eq!(effects[1].provider, durable::Provider::DeviceSignal);
        assert!(effects[1].provider_ref.is_none());
        assert_ne!(effects[1].effect, dial.effect);
    }
    assert_ne!(effects.last().unwrap().op, dial.op);
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 2, "{entries:?}");
    for id in ["op-native", "op-dialed"] {
        assert_eq!(
            entries
                .iter()
                .filter(
                    |item| item["operation_id"] == id && item["data"]["data"]["state"] == "unknown"
                )
                .count(),
            1
        );
    }
    world.release_view();
    // A second restart before reconciliation hands the same call back again
    // (the teardown is idempotent); it is never a dial.
    Arc::try_unwrap(durable).ok().unwrap().close();
    let world = world.reopen();
    let durable = open_bound(&path, 3, &world);
    world.install_history(&durable, &runtime);
    let again = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(unfinished(&durable), effects);
    assert_eq!(again.effects, 0);
    assert_eq!(again.teardown, recovered.teardown);
    assert_eq!(world.operation_events(&start).len(), 2);
}

#[test]
fn a_missing_recipient_mapping_refuses_recovery_before_admission() {
    use crate::session_runtime::durable_open::TestStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = TestStore::create(&path);
    let start = world.cursor();
    let durable = open(&path, 1);
    world.provision_owner(&durable, &runtime);
    let tenant_id = world
        .store
        .identity_durable_keys(&world.owner)
        .unwrap()
        .tenant_id;
    let (owner, other) = runtime
        .block_on(durable.read(move |reads| {
            let tenant = reads.tenant_by_id(&tenant_id)?.unwrap();
            // A mounted installation owns tenant provisioning. The fault
            // changes only the lookup's numeric tenant, never its issuer.
            let other = durable::TenantKey::new(tenant.get() + 1);
            Ok((durable::PrincipalKey::new(tenant, 1), other))
        }))
        .unwrap()
        .value;
    let conversation = world.conversation_k;
    let source = durable::OperationSource {
        conversation_id: world.conversation.clone(),
        session_id: "ses".to_owned(),
        connection_id: Some("conn-1".to_owned()),
        expected_revision: Some(7),
        authority: Some(durable::OperationAuthority::Replacement(
            world.replacement_authority("conn-1"),
        )),
    };
    let accept_for = |principal| {
        let source = source.clone();
        runtime.block_on(durable.write(move |tx| {
            let intent = durable::AcceptIntent {
                owner: principal,
                operation_id: b"orphan",
                command: durable::Command::ConnectionReplace,
                digest: &[1; 32],
                session: None,
                terminal_reserve: Some(3),
                expires_at: None,
                journal: Some(conversation),
            };
            match tx.accept_with_source(intent, Some(&source))? {
                durable::Accept::New(handle) => Ok(handle.op()),
                durable::Accept::Replay(_) => panic!("unexpected replay"),
            }
        }))
    };
    // The Rust provisioning directory rejects a crossed owner before SQL.
    // The next valid operation must be able to claim that same name.
    assert!(matches!(
        accept_for(durable::PrincipalKey::new(other, owner.get())),
        Err(durable::Error::Invalid("inconsistent replacement evidence"))
    ));
    let key = accept_for(owner).unwrap().value;
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 2);
    world.install_history(&durable, &runtime);
    // Lose the binding between the installation check and recovery. The
    // numeric key still exists in another tenant, so a bare lookup would
    // misdeliver even though the original passed the startup check.
    runtime
        .block_on(durable.write(move |tx| tx.fault_misbind_principal(owner, other)))
        .unwrap();
    let result = runtime.block_on(recover_unfinished(&durable, world.store.clone(), now_ms()));
    assert_eq!(
        result.unwrap_err(),
        durable::Error::Invalid("unresolved journal principal")
    );
    let record = runtime
        .block_on(durable.read(move |reads| reads.operation_by_key(key)))
        .unwrap()
        .value
        .unwrap();
    assert_eq!(record.state, durable::OperationState::Accepted);
    assert!(world.operation_events(&start).is_empty());
    // If the binding is already missing at startup, the shared owner
    // check must refuse the installation before any recovery job runs.
    world.release_view();
    Arc::try_unwrap(durable).ok().unwrap().close();
    let removed = rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "DELETE FROM durable_journal_facts
             WHERE subject_kind=?1 AND revision=3 AND tenant_k=?2 AND subject_k=?3",
            [
                durable::session_journal::SUBJECT_PROVISIONING,
                owner.tenant().get(),
                owner.get(),
            ],
        )
        .unwrap();
    assert_eq!(removed, 1, "the owner has exactly one journaled binding");
    assert!(matches!(
        durable::Durable::open(&path, crate::session_runtime::durable_open::test_config(3)),
        Err(durable::Error::Conflict("ambiguous Store operation owner"))
    ));
}

#[path = "replace_recovery_scope_tests.rs"]
mod owner_scope;

#[path = "replace_recovery_batch_tests.rs"]
mod batch;

#[test]
fn a_cancelled_start_recovers_one_target_lost_delivery_without_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let start = world.cursor();
    {
        let durable = open(&path, 1);
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        let accepted = accept_in(
            &sink,
            "op-cut-short",
            None,
            &world.conversation,
            world.conversation_k,
            &world.owner,
            world.replacement_authority("conn-1"),
        );
        sink.native_setup_fixture(runtime.handle(), &accepted, "conn-target", DIGEST, true);
        drop(sink);
        world.release_view();
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let world = world.reopen();
    let durable = open(&path, 2);
    world.install_history(&durable, &runtime);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let op = &recovered.closed[0];
    let id = durable.ids().encode(op.op);
    assert_eq!(op.code, Some(durable::FailureCode::Refused));
    assert_eq!(
        crate::session_runtime::replace_finish::problem(op),
        Some(connect_media::replace::FinishProblem::TargetLost)
    );
    assert_eq!(entries[0]["event_id"], format!("rt-{id}-{}-0", op.revision));
    assert_eq!(entries[0]["data"]["data"]["state"], "failed");
    assert!(runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap()
        .closed
        .is_empty());
    assert_eq!(world.operation_events(&start).len(), 1);
}
