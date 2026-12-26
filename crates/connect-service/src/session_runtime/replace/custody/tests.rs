//! A real journal, closed and opened again. No SIP stack and no phone.
use super::*;
use crate::session_runtime::{
    durable_open::{TestStore, TEST_KEYS},
    durable_sink::{ExternalAttempt, OperationKey},
    membership_journal::Catalog,
    replace::Units,
    replace_recovery::{
        recover_settled,
        tests::{accept_in, open_bound, DIGEST},
        Recovered,
    },
    replace_wiring::{self, ServiceReplacer},
    SessionRuntime,
};
use connect_durable::{Durable, ReplacementTransport};
use connect_protocol::transitions::{CustodyRelease, ReconcileOutcome};

const CALL: &str = "call-9@pbx";
/// Longer than any phone may ring, counted from the dial.
const LATER: i64 = 300;
/// The epoch of the runtime that dialled.
const FIRST: u64 = 1000;

struct World {
    dir: tempfile::TempDir,
    runtime: tokio::runtime::Runtime,
    store: Option<TestStore>,
    epoch: u64,
    /// This server is a restored copy that didn't take over.
    copy: bool,
}

/// One start of the server on the same journal.
struct Start {
    db: Arc<Durable>,
    owner: Arc<SessionRuntime>,
    replacer: Arc<ServiceReplacer>,
    recovered: Recovered,
}

impl World {
    /// The first runtime dials a phone for one move, sends a device signal for
    /// a second one, and stops before either is finished.
    fn crashed(cut: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let path = dir.path().join("state.sqlite");
        let store = TestStore::create(&path);
        let db = open_bound(&path, FIRST, &store);
        store.provision_owner(&db, &runtime);
        store.install_history(&db, &runtime);
        let sink = DurableBinding::new(db.clone(), store.store.clone(), runtime.handle().clone());
        let native = store.replacement_authority("conn-1");
        let mut telephone = native.clone();
        telephone.transport = Some(ReplacementTransport::Telephone);
        telephone.candidate_connection_id = None;
        let accept = |operation, scope| {
            accept_in(
                &sink,
                operation,
                None,
                &store.conversation,
                store.conversation_k,
                &store.owner,
                scope,
            )
        };
        let begin = |accepted: &_, provider, key: &str| {
            sink.begin_external(
                accepted,
                &ExternalAttempt {
                    id: format!("local:{key}"),
                    provider,
                    idempotency_key: key.into(),
                },
            )
            .unwrap();
        };
        let dialled = accept("move", telephone);
        begin(&dialled, "sip-invite", CALL);
        if cut {
            begin(&dialled, "telephone-cut", "local:7:9:1");
        }
        let target = native.candidate_connection_id.clone().unwrap();
        let other = accept("device", native);
        sink.confirm_native_setup_for_test(runtime.handle(), &other, &target, DIGEST);
        begin(&other, "device-takeover", "device:1");
        drop(sink);
        store.release_view();
        Arc::try_unwrap(db).ok().unwrap().close();
        Self {
            dir,
            runtime,
            store: Some(store),
            epoch: FIRST,
            copy: false,
        }
    }

    fn store(&self) -> &TestStore {
        self.store.as_ref().unwrap()
    }

    /// The journal and its verified decisions, before anything is recovered.
    /// This journal holds no Session opening, so the whole catalog can't load.
    fn open(&mut self) -> (Arc<Durable>, Snapshot) {
        self.epoch += 1;
        self.store = Some(self.store.take().unwrap().reopen());
        let db = open_bound(
            &self.dir.path().join("state.sqlite"),
            self.epoch,
            self.store(),
        );
        self.store().install_history(&db, &self.runtime);
        let ids = db.ids().clone();
        let decisions = self
            .runtime
            .block_on(db.read(move |read| {
                let mut decisions = Snapshot::default();
                let mut next = 0;
                loop {
                    let page = read.session_recovery(next, 128)?;
                    let Some(last) = page.last() else {
                        return Ok(decisions);
                    };
                    next = last.seq;
                    for entry in &page {
                        if entry.fact.subject_kind == decisions::SUBJECT {
                            decisions.restore(entry, read, &ids)?;
                        }
                    }
                }
            }))
            .unwrap()
            .value;
        (db, decisions)
    }

    fn recover(
        &self,
        db: &Arc<Durable>,
        decisions: Snapshot,
    ) -> connect_durable::Result<Recovered> {
        self.runtime.block_on(recover_settled(
            db,
            self.store().store.clone(),
            decisions,
            1,
        ))
    }

    fn start(&mut self) -> Start {
        let (db, decisions) = self.open();
        let recovered = self.recover(&db, decisions.clone()).unwrap();
        let mut catalog = Catalog::default();
        catalog.decisions = decisions;
        let capacity = replace_wiring::recovered_capacity(recovered.rehold.clone())
            .unwrap()
            .with_lost(recovered.lost.clone());
        let _inside = self.runtime.enter();
        let (owner, replacer) = replace_wiring::start_owner(
            crate::RuntimeModel::compiled(),
            self.store().store.clone(),
            db.clone(),
            capacity,
            Arc::new(catalog),
            Default::default(),
            Default::default(),
            Default::default(),
        );
        Start {
            db,
            owner,
            replacer,
            recovered,
        }
    }

    fn stop(&self, start: Start) {
        let Start {
            db,
            owner,
            replacer,
            ..
        } = start;
        assert!(self.runtime.block_on(
            owner.shutdown_until(tokio::time::Instant::now() + std::time::Duration::from_secs(5))
        ));
        drop((replacer, owner));
        self.store().release_view();
        Arc::try_unwrap(db).ok().unwrap().close();
    }

    fn caller(&self) -> Caller {
        let store = self.store();
        Caller {
            tenant: store
                .store
                .identity_durable_keys(&store.owner)
                .unwrap()
                .tenant_id,
            identity: store.owner.clone(),
            keys: Some(TEST_KEYS),
            credential: store.key.clone(),
            binding: None,
            may_replace: true,
            may_read_operation: true,
            may_cancel_operation: true,
            may_release: true,
            expires_at: None,
        }
    }

    fn key(&self, operation: &str) -> OperationKey {
        self.caller().key(operation).unwrap()
    }

    fn read(&self, start: &Start, operation: &str) -> OperationRecord {
        let key = self.key(operation);
        let seen = start.replacer.observe_operation(&key).unwrap().unwrap();
        let record = seen.scope.record.clone();
        start
            .replacer
            .observed_record(&seen, &key, &record, false)
            .unwrap()
    }

    fn release(
        &self,
        start: &Start,
        caller: &Caller,
        claim: &PeerOperationClaim,
        current: bool,
        after: i64,
    ) -> Result<OperationRecord> {
        let OperationAction::Reconcile {
            target_operation_id,
            ..
        } = &claim.action
        else {
            panic!("a release");
        };
        let target = self.read(start, target_operation_id);
        self.runtime.block_on(start.replacer.release_lost_at(
            caller,
            claim,
            target,
            Arc::new(move || current),
            self.copy,
            chrono::Utc::now().timestamp() + after,
        ))
    }
}

fn held(start: &Start) -> Units {
    let tenant = crate::session_runtime::replace::capacity_tenant(TEST_KEYS.tenant).unwrap();
    start.replacer.carriers.held(&tenant)
}

fn claim(
    operation: &str,
    target: &str,
    change: impl Fn(&mut CustodyRelease),
) -> PeerOperationClaim {
    let mut release = CustodyRelease {
        expected_revision: 4,
        attestation: "The trunk console shows no call".into(),
        without_ring_limit: true,
    };
    change(&mut release);
    PeerOperationClaim {
        action: OperationAction::Reconcile {
            operation_id: operation.into(),
            target_operation_id: target.into(),
            outcome: ReconcileOutcome::Unresolved,
            evidence_id: String::new(),
            release: Some(release),
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    }
}

fn is_recorded(world: &World, db: &Arc<Durable>, operation: &'static str) -> bool {
    !world
        .runtime
        .block_on(db.read(move |r| {
            r.session_mutation_absent(TEST_KEYS.tenant, TEST_KEYS.principal, operation)
        }))
        .unwrap()
        .value
}

#[test]
fn a_released_move_gives_its_units_back_once_and_stays_unknown_after_two_more_starts() {
    for cut in [false, true] {
        let mut world = World::crashed(cut);
        let start = world.start();
        let caller = world.caller();
        let lost = world.read(&start, "move");
        assert_eq!(lost.state, OperationState::Unknown);
        assert_eq!(lost.custody, Some(CallCustody::Held));
        let device = world.read(&start, "device");
        assert_eq!(
            (device.state, device.custody),
            (OperationState::Unknown, None)
        );
        assert_eq!(start.recovered.rehold.len(), 2);
        let both = held(&start);
        // Neither move keeps a provider release that would stop a Session end.
        world
            .store()
            .store
            .require_session_provider_releases(&world.store().conversation, "ses")
            .unwrap();

        let done = world
            .release(&start, &caller, &claim("end", "move", |_| {}), true, LATER)
            .unwrap();
        assert_eq!(done.command_type, "operation.reconcile");
        assert_eq!(done.state, OperationState::Completed);
        let result = done.result.clone().unwrap();
        assert_eq!(result["disposition"], "custody_released");
        assert_eq!(result["state_at_decision"], "unknown");
        assert!(result["evidence_id"].as_str().unwrap().starts_with("obs_"));
        assert!(!serde_json::to_string(&done).unwrap().contains("trunk"));

        let after = world.read(&start, "move");
        assert_eq!(after.custody, Some(CallCustody::Released));
        assert_eq!(
            OperationRecord {
                custody: None,
                ..after
            },
            OperationRecord {
                custody: None,
                ..lost.clone()
            }
        );
        let one = held(&start);
        // Both moves reserved the same, so exactly one share came back.
        assert_eq!(
            (one.journal * 2, one.receipts * 2),
            (both.journal, both.receipts)
        );

        // The same request again reads the same receipt.
        let again = start
            .replacer
            .recorded_decision(&caller, &claim("end", "move", |_| {}), &lost.record_id)
            .unwrap();
        assert_eq!(again, Some(done.clone()));
        let changed = claim("end", "move", |r| {
            r.attestation = "Someone else said so".into()
        });
        assert_eq!(
            start
                .replacer
                .recorded_decision(&caller, &changed, &lost.record_id)
                .unwrap_err()
                .code,
            "conflict"
        );
        let second = claim("end-again", "move", |_| {});
        assert_eq!(
            world
                .release(&start, &caller, &second, true, LATER)
                .unwrap_err()
                .code,
            "conflict"
        );
        assert!(!is_recorded(&world, &start.db, "end-again"));
        assert_eq!(held(&start), one);
        world.stop(start);

        for _ in 0..2 {
            let start = world.start();
            assert!(start.recovered.closed.is_empty());
            assert_eq!(start.recovered.rehold.len(), 1);
            assert_eq!(held(&start), one);
            assert_eq!(
                world.read(&start, "move").custody,
                Some(CallCustody::Released)
            );
            assert_eq!(world.read(&start, "move").state, OperationState::Unknown);
            assert_eq!(
                start
                    .replacer
                    .recorded_decision(&caller, &claim("end", "move", |_| {}), &lost.record_id)
                    .unwrap(),
                Some(done.clone())
            );
            assert_eq!(
                world
                    .release(&start, &caller, &second, true, LATER)
                    .unwrap_err()
                    .code,
                "conflict"
            );
            world.stop(start);
        }
    }
}

#[test]
fn a_refused_release_of_a_move_changes_nothing() {
    let mut world = World::crashed(false);
    let start = world.start();
    let caller = world.caller();
    let before = held(&start);
    let refused = |caller: &Caller, claim: &PeerOperationClaim, current, after| {
        world
            .release(&start, caller, claim, current, after)
            .unwrap_err()
            .code
    };
    let asked = claim("end", "move", |_| {});
    let without = Caller {
        may_release: false,
        ..caller.clone()
    };
    assert_eq!(refused(&without, &asked, true, LATER), "forbidden");
    // The credential was withdrawn while the decision was being written.
    assert_eq!(refused(&caller, &asked, false, LATER), "forbidden");
    // 180 s of ringing and twice SIP's transaction timeout.
    assert_eq!(refused(&caller, &asked, true, 0), "reconciliation-required");
    assert_eq!(
        refused(&caller, &asked, true, 200),
        "reconciliation-required"
    );
    for (change, code) in [
        (
            claim("end", "move", |r| r.expected_revision = 3),
            "conflict",
        ),
        (
            claim("end", "move", |r| r.without_ring_limit = false),
            "invalid-request",
        ),
        (
            claim("end", "move", |r| r.attestation = String::new()),
            "forbidden",
        ),
        // A lost device move never dialled a phone.
        (claim("end", "device", |_| {}), "reconciliation-required"),
    ] {
        assert_eq!(refused(&caller, &change, true, LATER), code);
    }
    assert_eq!(held(&start), before);
    assert_eq!(world.read(&start, "move").custody, Some(CallCustody::Held));
    assert!(!is_recorded(&world, &start.db, "end"));
    // None of them used up the decision's name.
    world.release(&start, &caller, &asked, true, LATER).unwrap();
    world.stop(start);
}

#[test]
fn a_restored_copy_releases_a_move_only_after_the_takeover() {
    let mut world = World::crashed(false);
    let start = world.start();
    let caller = world.caller();
    let asked = claim("end", "move", |_| {});
    let before = held(&start);
    world.copy = true;
    assert_eq!(
        world
            .release(&start, &caller, &asked, true, LATER)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(held(&start), before);
    assert_eq!(world.read(&start, "move").custody, Some(CallCustody::Held));
    world.copy = false;
    world.release(&start, &caller, &asked, true, LATER).unwrap();
    world.stop(start);
    // A later copy keeps what was decided.
    world.copy = true;
    let start = world.start();
    assert_eq!(
        world.read(&start, "move").custody,
        Some(CallCustody::Released)
    );
    world.stop(start);
}

/// An epoch starts from the wall clock, so a clock that was set back gives a
/// later runtime a smaller one.
#[test]
fn a_clock_set_back_between_starts_stops_neither_the_release_nor_the_start() {
    let mut world = World::crashed(false);
    world.epoch = FIRST / 2;
    let start = world.start();
    let caller = world.caller();
    let asked = claim("end", "move", |_| {});
    world.release(&start, &caller, &asked, true, LATER).unwrap();
    world.stop(start);
    world.epoch = FIRST / 4;
    let start = world.start();
    assert_eq!(
        world.read(&start, "move").custody,
        Some(CallCustody::Released)
    );
    world.stop(start);
}

#[test]
fn a_start_refuses_a_release_that_does_not_fit_its_dial() {
    let mut world = World::crashed(false);
    let start = world.start();
    world
        .release(
            &start,
            &world.caller(),
            &claim("end", "move", |_| {}),
            true,
            LATER,
        )
        .unwrap();
    world.stop(start);
    let (db, decisions) = world.open();
    let changes: &[fn(&mut Release)] = &[
        |r| r.dial.call_id = "another@pbx".into(),
        |r| r.dial.sent_at -= 1,
        |r| r.dial.runtime += 1,
        // The runtime that dialled cannot have decided, nor an unnamed one.
        |r| r.runtime = FIRST,
        |r| r.runtime = 0,
        |r| r.expected_revision = 3,
        |r| r.without_ring_limit = false,
        |r| r.attestation = String::new(),
    ];
    for change in changes {
        let mut altered = decisions.clone();
        altered.alter(change);
        assert!(world.recover(&db, altered).is_err());
    }
    let recovered = world.recover(&db, decisions).unwrap();
    assert_eq!(recovered.rehold.len(), 1);
    world.store().release_view();
    Arc::try_unwrap(db).ok().unwrap().close();
}
