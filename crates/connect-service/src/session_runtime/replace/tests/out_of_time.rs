//! A device move whose time runs out while its switch is under way.
use super::*;
use crate::session_runtime::{
    durable_binding::DurableBinding,
    durable_open::{test_config, test_stored, TestStore, TEST_KEYS},
};

/// A move whose switch was sent, and the moment its time is over.
async fn switching(operation: &str) -> (Rig, CutPlan, tokio::time::Instant) {
    const WITHIN: u64 = 2_000;
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit(operation, WITHIN))
        .unwrap();
    // Counted from after the submission, so the move's own deadline is not
    // later than this.
    let over = tokio::time::Instant::now() + Duration::from_millis(WITHIN + 50);
    prepared(&r, operation).await;
    let plan = ready_and_cut(&r, operation).await;
    (r, plan, over)
}

/// The time of a move runs out while its switch is under way, and then the
/// switch is answered as not made. The server knows that nothing was
/// switched, so it must not say "unknown". `ExpiredAfterTeardown` is what the
/// journal saves as failed, "expired"; the next test reads it there.
#[tokio::test]
async fn a_switch_answered_as_not_made_after_the_deadline_is_recorded_as_expired() {
    let (r, plan, over) = switching("out-of-time").await;
    let tenant = capacity_tenant(KEYS.tenant).unwrap();
    tokio::time::sleep_until(over).await;
    // The deadline alone decides nothing while the switch is under way.
    ordering::next_session_barrier(&r).await;
    assert_eq!(
        r.replacer.status(r.slot, &o("out-of-time")),
        ReplaceStatus::Committing
    );
    assert_eq!(
        (r.sink.writes().externals, r.sink.writes().finishes),
        (1, 0)
    );
    // What the barrier's own move, in another Session, holds by itself.
    let alone = rig();
    ordering::next_session_barrier(&alone).await;
    let other = alone.carriers.held(&tenant);
    alone.stop.cancel();
    assert_ne!(r.carriers.held(&tenant), other);

    r.replacer
        .complete_cut(r.slot, &plan.attempt, CutOutcome::Unpublished);
    eventually("expired", || finished(&r, "out-of-time").is_some()).await;
    let before = late_success::settled(&r, "out-of-time");
    assert_eq!(before.0.state, DurableState::Failed);
    assert_eq!(before.0.outcome, Some(Finish::ExpiredAfterTeardown));
    assert_eq!(
        before.0.outcome.as_ref().and_then(Finish::code),
        Some("expired")
    );
    let (_, written, cuts, routed) = &before;
    assert_eq!((*written, *cuts, *routed), ((1, 1), 1, false));
    assert_eq!(routes(&r, "audio"), pair("bob", "laptop"));
    assert!(active(&r, "laptop"));

    // Its reserved places are free again.
    eventually("places free", || r.carriers.held(&tenant) == other).await;
    // The same two devices may try again at once, and that move can succeed.
    r.replacer
        .submit(r.slot, &grant(), submit("again", 60_000))
        .unwrap();
    prepared(&r, "again").await;
    r.media.cuts.lock().unwrap().clear();
    let plan = ready_and_cut(&r, "again").await;
    publish_observation(&r, &plan.attempt);
    eventually("completed", || finished(&r, "again").is_some()).await;
    assert_eq!(
        finished(&r, "again").unwrap().state,
        DurableState::Completed
    );
    assert_eq!(routes(&r, "audio"), pair("bob", "phone"));
    r.stop.cancel();
}

/// A device move on a real journal, with the switch under way.
struct Saved {
    db: Arc<connect_durable::Durable>,
    store: TestStore,
    runtime: tokio::runtime::Runtime,
    /// A client's position before the move was asked for.
    start: String,
    carriers: Arc<ReplaceCarriers<DurableBinding, Media>>,
    replacer: Replacer<DurableBinding, Media>,
    slot: SlotRef,
    attempt: CutAttempt,
    over: tokio::time::Instant,
    _dir: tempfile::TempDir,
}

const MOVE: &str = "move";

impl Saved {
    fn switching() -> Self {
        const WITHIN: u64 = 2_000;
        const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000001";
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let path = dir.path().join("state.sqlite");
        let store = TestStore::create(&path);
        let db = Arc::new(connect_durable::Durable::open(&path, test_config(1)).unwrap());
        store.provision_owner(&db, &runtime);
        store.install_history(&db, &runtime);
        let start = store.cursor();
        let sink = Arc::new(DurableBinding::new(
            db.clone(),
            store.store.clone(),
            runtime.handle().clone(),
        ));
        let media = Arc::new(Media::default());
        let inside = runtime.enter();
        let carriers = ReplaceCarriers::new(
            sink.clone(),
            media.clone(),
            Arc::new(Fresh(AtomicBool::new(true))),
            Arc::new(FixedBudgets {
                journal: budget(1_000),
                receipts: budget(1_000),
            }),
            runtime.handle().clone(),
        );
        let owner = SessionRuntime::start(4, 64, carriers.clone(), CancellationToken::new());
        let replacer = Replacer::new(owner, carriers.clone());
        let conversation = store.conversation.as_str();
        let attach = |connection, participant| {
            replacer
                .owner()
                .project_attach(
                    grant().session,
                    c(connection),
                    p(participant),
                    1,
                    conversation,
                    1,
                )
                .unwrap()
        };
        let slot = attach("laptop", "alice");
        assert_eq!(attach("bob", "bob"), slot);
        replacer.owner().project_role(c("laptop"), "speaker");
        replacer.owner().project_role(c("bob"), "speaker");
        drop(inside);

        let authority = store.replacement_authority("conn-1");
        let target = authority.candidate_connection_id.clone().unwrap();
        let mut request = submit(MOVE, WITHIN);
        request.key.owner = store.owner.clone();
        request.key.keys = TEST_KEYS;
        request.digest = DIGEST.into();
        request.conversation = conversation.into();
        request.conversation_k = store.conversation_k;
        request.recipients = vec![store.owner.clone()];
        request.named.connection_id = Some("conn-1".into());
        request.authority = Some(authority);
        let mut who = grant();
        who.identity = store.owner.clone();
        who.participant_identity = store.owner.clone();
        who.target_identity = store.owner.clone();
        who.keys = TEST_KEYS;
        let key = request.key.clone();
        runtime.block_on(async {
            replacer.submit(slot, &who, request).unwrap();
            replacer.accepted(slot, &original()).await.unwrap();
        });
        let over = tokio::time::Instant::now() + Duration::from_millis(WITHIN + 50);
        let accepted = sink.stored(&key).unwrap().unwrap().accepted;
        // The new device's own setup is confirmed before any switch.
        sink.confirm_native_setup_for_test(runtime.handle(), &accepted, &target, DIGEST);
        let attempt = runtime.block_on(async {
            eventually("prepared", || {
                replacer.status(slot, &original()) == ReplaceStatus::Preparing
            })
            .await;
            for track in [audio(Direction::Receive), audio(Direction::Send)] {
                replacer.ready(slot, &original(), &c("phone"), &track);
            }
            eventually("switch", || !media.cuts.lock().unwrap().is_empty()).await;
            let cuts = media.cuts.lock().unwrap();
            cuts[0].attempt.clone()
        });
        Self {
            db,
            store,
            runtime,
            start,
            carriers,
            replacer,
            slot,
            attempt,
            over,
            _dir: dir,
        }
    }

    fn row(&self) -> connect_durable::OperationRecord {
        test_stored(&self.db, &self.runtime, MOVE)
    }

    fn held(&self) -> Units {
        self.carriers
            .held(&capacity_tenant(TEST_KEYS.tenant).unwrap())
    }

    /// The time runs out first, then the switch is answered.
    fn answer_late(&self, answer: CutOutcome) {
        use connect_durable::OperationState;
        self.runtime
            .block_on(async { tokio::time::sleep_until(self.over).await });
        assert_eq!(self.row().state, OperationState::Committing);
        assert!(self.store.operation_events(&self.start).is_empty());
        assert_ne!(self.held(), Default::default());
        self.replacer.complete_cut(self.slot, &self.attempt, answer);
        self.runtime.block_on(eventually("saved", || {
            matches!(
                self.replacer.status(self.slot, &original()),
                ReplaceStatus::Finished(_)
            )
        }));
        // The old device is still the one in the call. A new device whose
        // switch was not made is attached as before the move; after an
        // uncertain one it stays shut out. Either way it has no route.
        let refused = answer == CutOutcome::Unpublished;
        let states = self
            .replacer
            .owner()
            .read(self.slot, |s| {
                ["laptop", "phone"].map(|d| s.attachment(&c(d)).map(|a| a.state.clone()))
            })
            .unwrap();
        use connect_session_runtime::AttachmentState::Active;
        assert_eq!(states[0], Some(Active));
        assert_eq!(states[1] == Some(Active), refused);
        let phone = c("phone");
        assert!(!self
            .replacer
            .owner()
            .read(self.slot, |s| {
                s.edges().any(|e| e.source == phone || e.receiver == phone)
            })
            .unwrap());
    }

    /// What a client reads about the move's end: once, and this state.
    fn told(&self, state: &str) {
        let told = self.store.operation_events(&self.start);
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!(told[0]["operation_id"], MOVE);
        assert_eq!(told[0]["data"]["data"]["state"], state);
    }

    fn stop(self) {
        assert!(self.runtime.block_on(
            self.replacer
                .owner()
                .shutdown_until(tokio::time::Instant::now() + Duration::from_secs(5))
        ));
        self.store.release_view();
    }
}

fn original() -> OriginalId {
    crate::session_runtime::durable_sink::replacement_id(
        TEST_KEYS.tenant,
        TEST_KEYS.principal,
        MOVE,
    )
    .unwrap()
}

/// The same on a real journal: what is saved, and what a client reads.
#[test]
fn the_saved_record_of_a_move_out_of_time_says_failed_and_expired() {
    use connect_durable::{FailureCode, OperationState};
    let saved = Saved::switching();
    saved.answer_late(CutOutcome::Unpublished);
    let row = saved.row();
    assert_eq!(
        (row.state, row.code),
        (OperationState::Failed, Some(FailureCode::Expired))
    );
    saved.told("failed");
    saved.runtime.block_on(eventually("places free", || {
        saved.held() == Default::default()
    }));
    saved.stop();
}

/// And an uncertain switch is saved as unknown, although its time is over.
#[test]
fn the_saved_record_of_an_uncertain_switch_out_of_time_says_unknown() {
    let saved = Saved::switching();
    saved.answer_late(CutOutcome::Uncertain);
    assert_eq!(saved.row().state, connect_durable::OperationState::Unknown);
    saved.told("unknown");
    saved.stop();
}

/// The counterpart: nobody can tell whether the switch was made. Then the
/// record says Unknown, whether that answer comes before the deadline or
/// after it, and the deadline does not turn it into "expired".
#[tokio::test]
async fn an_uncertain_switch_stays_unknown_when_its_time_runs_out() {
    for late in [false, true] {
        let (r, plan, over) = switching("unsure").await;
        if late {
            tokio::time::sleep_until(over).await;
        }
        r.replacer
            .complete_cut(r.slot, &plan.attempt, CutOutcome::Uncertain);
        eventually("unknown", || finished(&r, "unsure").is_some()).await;
        let before = late_success::settled(&r, "unsure");
        assert_eq!(before.0.state, DurableState::Unknown);
        assert_eq!(before.0.outcome, Some(Finish::Unknown));
        let (_, written, cuts, routed) = &before;
        assert_eq!((*written, *cuts, *routed), ((1, 1), 1, false));

        tokio::time::sleep_until(over).await;
        ordering::next_session_barrier(&r).await;
        assert!(late_success::settled(&r, "unsure") == before);
        assert_eq!(routes(&r, "audio"), pair("bob", "laptop"));
        assert!(active(&r, "laptop"));
        r.stop.cancel();
    }
}
