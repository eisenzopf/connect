//! ALIGN-004 scenarios: a Conversation close with one issued or unissued
//! child, driven through `finish_children` on an installed host. Each fault
//! comes from a test-only hook (slot eviction in the Session runtime, a
//! one-shot commit fault in the durable writer, a Session host whose release
//! waits on the test) and none is reachable in a production build.
use super::*;
use crate::{session_runtime::durable_open::TestStore, Service};
use connect_session_runtime::ResolveFault;
use std::sync::Mutex as StdMutex;
use tokio::sync::oneshot;

/// A Session host whose release of the child counts every physical
/// dispatch and can be held until the test releases it.
#[derive(Default)]
struct Adapter {
    releases: AtomicUsize,
    gate: StdMutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

impl Adapter {
    /// Hold the next release. The first receiver fires once the release
    /// has started; the sender lets it finish.
    fn hold(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, started) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        *self.gate.lock().unwrap() = Some((entered, gate));
        (started, release)
    }

    fn released(&self) -> usize {
        self.releases.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl crate::SessionInitializer for Adapter {
    async fn initialize(&self, _: crate::SessionInitialization) -> connect_protocol::Result<()> {
        Ok(())
    }

    async fn release_session(
        &self,
        _conversation: &str,
        session: &str,
    ) -> connect_protocol::Result<()> {
        if session != "call" {
            return Ok(());
        }
        self.releases.fetch_add(1, Ordering::SeqCst);
        let held = self.gate.lock().unwrap().take();
        if let Some((entered, gate)) = held {
            let _ = entered.send(());
            gate.await.map_err(|_| {
                connect_protocol::Error::new("reconciliation-required", "fixture release dropped")
            })?;
        }
        Ok(())
    }

    fn cancel(&self) {}

    async fn drain(&self) -> connect_protocol::Result<()> {
        Ok(())
    }
}

/// One installed host with the room's "call" Session open and joined.
struct Room {
    _tmp: Option<tempfile::TempDir>,
    world: TestStore,
    service: Arc<Service>,
    adapter: Arc<Adapter>,
    dir: Arc<Directory>,
    revision: u64,
}

impl Room {
    async fn open(name: &str) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let world = TestStore::create(&tmp.path().join(name));
        let (service, adapter) = Self::boot(&world).await;
        let provision = world
            .store
            .runtime_session_directory(&world.conversation)
            .unwrap();
        let peer = provision
            .members
            .iter()
            .find(|m| m.member.identity_id != world.owner)
            .unwrap()
            .member
            .identity_id
            .clone();
        let mut open = req("open", None, invite(&[&peer]));
        open.conversation_id = world.conversation.clone();
        service
            .execute(
                world.key.clone(),
                connect_protocol::Operation::SessionControl { request: open },
            )
            .await
            .unwrap();
        let runtime = service.canonical_runtime.get().unwrap();
        let dir = runtime
            .membership_writer()
            .unwrap()
            .activate(runtime, provision)
            .await
            .unwrap();
        let revision = dir.revision();
        Self {
            _tmp: Some(tmp),
            world,
            service,
            adapter,
            dir,
            revision,
        }
    }

    async fn boot(world: &TestStore) -> (Arc<Service>, Arc<Adapter>) {
        let service = Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        let adapter = Arc::new(Adapter::default());
        service
            .install_session_initializer("align004", adapter.clone())
            .unwrap();
        service.activate_session_journal().await.unwrap();
        (service, adapter)
    }

    /// Stop this process, reopen the same files under a new owner epoch and
    /// recover. The close resumes only through a fresh Store authorization.
    async fn restart(self) -> Self {
        let Self {
            _tmp,
            world,
            service,
            dir,
            revision,
            ..
        } = self;
        let epoch = service
            .canonical_runtime
            .get()
            .unwrap()
            .durable
            .owner_epoch();
        service.drain_canonical_runtime().await.unwrap();
        drop(service);
        let world = world.reopen();
        let (service, adapter) = Self::boot(&world).await;
        assert_ne!(
            service
                .canonical_runtime
                .get()
                .unwrap()
                .durable
                .owner_epoch(),
            epoch,
            "a new process epoch"
        );
        Self {
            _tmp,
            world,
            service,
            adapter,
            dir,
            revision,
        }
    }

    fn writer(&self) -> &Writer {
        self.service
            .canonical_runtime
            .get()
            .unwrap()
            .membership_writer()
            .unwrap()
    }

    fn call(&self) -> SessionKey {
        SessionKey {
            tenant: self.dir.tenant.clone(),
            session: SessionId::new("call").unwrap(),
        }
    }

    /// The same caller the service builds from this credential, so a
    /// direct close and its Store-authorized retry are one original.
    fn close(&self) -> close_journal::Command {
        let caller = self.world.store.revalidate(&self.world.key).unwrap();
        let mut close = command(&self.dir);
        close.actor = Actor {
            identity: self.dir.owner_identity.clone(),
            admin: caller.permits("admin"),
            manage_sessions: caller.permits("session.manage"),
            place: None,
        };
        close.epoch = self.dir.member(&self.world.owner).unwrap().epoch;
        close.options.expected_revision = Some(self.revision);
        close
    }

    /// A fresh Store-authorized retry of the same close.
    async fn retry(&self) -> crate::Result<bool> {
        let cut = self.close();
        let outcome = self
            .service
            .execute(
                self.world.key.clone(),
                connect_protocol::Operation::Close {
                    conversation_id: self.world.conversation.clone(),
                    request_id: cut.operation,
                    options: cut.options,
                },
            )
            .await?;
        Ok(matches!(outcome, connect_protocol::Outcome::Conversation(view) if view.closed))
    }

    /// Every Session journal fact after the two identity assignments.
    async fn rows(&self) -> Vec<Entry> {
        let rows = self
            .writer()
            .journal
            .read(|r| r.session_recovery(0, 32))
            .await
            .unwrap()
            .value;
        TestStore::after_assignments(&rows).to_vec()
    }
}

fn settlements(rows: &[Entry]) -> usize {
    rows.iter()
        .filter(|r| matches!(r.fact.phase, Phase::Settlement { terminal: true, .. }))
        .count()
}

fn finals(rows: &[Entry]) -> usize {
    rows.iter()
        .filter(|r| matches!(r.fact.phase, Phase::Final { .. }))
        .count()
}

fn is_child_settlement(facts: &[connect_durable::session_journal::Fact]) -> bool {
    facts.iter().any(|f| {
        f.subject_kind == SUBJECT_SESSION
            && matches!(f.phase, Phase::Settlement { terminal: true, .. })
    })
}

fn is_close_final(facts: &[connect_durable::session_journal::Fact]) -> bool {
    facts.iter().any(|f| {
        f.subject_kind == SUBJECT_CONVERSATION_CLOSE && matches!(f.phase, Phase::Final { .. })
    })
}

/// Evict (or move) the child's slot at the `at`-th lookup of its key from
/// now on, once. Lookups before it see the slot unchanged.
fn fault_at(room: &Room, at: usize, fault: ResolveFault) -> Arc<AtomicUsize> {
    let call = room.call();
    let seen = Arc::new(AtomicUsize::new(0));
    let counted = seen.clone();
    room.writer().runtime.on_resolve_for_test(move |key| {
        if key != &call {
            return ResolveFault::Keep;
        }
        if counted.fetch_add(1, Ordering::SeqCst) == at {
            fault
        } else {
            ResolveFault::Keep
        }
    });
    seen
}

/// Scenario 1, unissued child. The slot is reserved by the close's cut,
/// then evicted before `finish_children` resolves it: the close is parked
/// (not dropped) and nothing is issued. Once the same Session object is
/// back in a new slot, a fresh authorized retry adopts it under the
/// original cut and finishes with one end and one Final.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_slot_evicted_before_resolve_parks_then_adopts_the_same_session() {
    let room = Room::open("evict-unissued.sqlite").await;
    let writer = room.writer();
    // Lookup 0 is the close reservation; lookup 1 is finish_children.
    let seen = fault_at(&room, 1, ResolveFault::Evict);
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Err(Refusal::Unavailable)
    ));
    assert_eq!(seen.load(Ordering::SeqCst), 2, "reservation, then resolve");
    let parked = room.rows().await;
    assert_eq!(parked.len(), 2, "only the open and the close admission");
    assert!(matches!(parked[1].fact.phase, Phase::Admission { .. }));
    assert!(dir_fenced(&room));
    // Parked, not dropped: the retry reaches the missing slot again and is
    // refused as unavailable, never reported as an in-flight Pending.
    assert!(room.retry().await.is_err());
    assert_eq!(room.rows().await, parked);
    assert_eq!(room.adapter.released(), 0, "nothing was dispatched");
    let restored = writer
        .runtime
        .restore_evicted_for_test(&room.call())
        .unwrap();
    assert_eq!(writer.runtime.resolve(&room.call()), Ok(restored));
    assert!(room.retry().await.unwrap(), "the adopted child ends");
    let closed = room.rows().await;
    assert_eq!(&closed[..2], &parked[..]);
    assert_eq!(verified_close_entries(writer, &closed).len(), 4);
    assert_eq!((settlements(&closed), finals(&closed)), (1, 1));
    assert_eq!(room.adapter.released(), 1);
    assert!(room.retry().await.unwrap());
    assert_eq!(room.rows().await, closed, "a replay appends nothing");
    room.service.drain_canonical_runtime().await.unwrap();
}

/// Every save of a close with an open call fails once, each in its own
/// run: the close itself, the end of the call, its result and the final
/// fact. The same close, sent again, finishes it and ends the call once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_is_finished_by_a_repeat_after_any_of_its_saves_failed() {
    for failing in 0..5 {
        let room = Room::open(&format!("save-{failing}.sqlite")).await;
        let path = room.world.store.path().to_path_buf();
        let stored = {
            let raw = rusqlite::Connection::open(&path).unwrap();
            raw.query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap() as usize
        };
        let raw = refuse_saves_after(&path, stored + failing);
        let first = room.writer().close_explicit(room.close()).await;
        assert!(first.is_err(), "save {failing}: {first:?}");
        assert_eq!(dir_fenced(&room), failing > 0, "save {failing}");
        raw.execute_batch("DROP TRIGGER refuse_save").unwrap();
        drop(raw);
        let repeat = room.retry().await;
        assert!(matches!(repeat, Ok(true)), "save {failing}: {repeat:?}");
        let rows = room.rows().await;
        assert_eq!(
            (settlements(&rows), finals(&rows)),
            (1, 1),
            "save {failing}"
        );
        assert_eq!(room.adapter.released(), 1, "save {failing}");
        room.service.drain_canonical_runtime().await.unwrap();
    }
}

fn dir_fenced(room: &Room) -> bool {
    room.dir.owner.lock().unwrap().is_fenced()
}

/// Scenario 1, issued child. The child end was dispatched and its
/// Settlement rolled back, so the close holds a resumed continuation.
/// Neither a later incarnation nor a missing slot proves release: the
/// close stays parked and never dispatches the end again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_resumed_child_in_a_new_or_missing_slot_stays_parked() {
    let room = Room::open("evict-resumed.sqlite").await;
    let writer = room.writer();
    writer.journal.fault_fail_next_commit(is_child_settlement);
    assert!(writer.close_explicit(room.close()).await.is_err());
    let issued = room.rows().await;
    assert_eq!(issued.len(), 4, "open, close admission, end issue pair");
    assert!(matches!(issued[3].fact.phase, Phase::Attempt { .. }));
    assert_eq!(room.adapter.released(), 1);
    // A later incarnation of the same Session.
    fault_at(&room, 0, ResolveFault::Rematerialize);
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Ok(Close::Pending)
    ));
    // The same Session missing from the runtime.
    fault_at(&room, 0, ResolveFault::Evict);
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Err(Refusal::Unavailable)
    ));
    // Still parked: the next retry reaches the missing slot again.
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Err(Refusal::Unavailable)
    ));
    assert_eq!(room.rows().await, issued, "no Settlement, no Final");
    assert_eq!(room.adapter.released(), 1, "never dispatched again");
}

/// Scenario 1, committed child. The close is parked on a child whose own
/// end then commits. The runtime retires an ended slot in the completion
/// that commits it, so the key is missing from then on. Whether the parked
/// child had been issued or not, the close joins that release from the
/// journal and finishes once, without dispatching the end again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_committed_child_joins_from_the_journal() {
    for (name, issued) in [("issued", true), ("unissued", false)] {
        let room = Room::open(&format!("committed-{name}.sqlite")).await;
        let writer = room.writer();
        let mut first = room.close();
        if issued {
            writer.journal.fault_fail_next_commit(is_child_settlement);
        } else {
            // The caller's pin is lost after the close's own admission and
            // before the child's issue commit (check 4).
            let checks = AtomicUsize::new(0);
            first.current = Arc::new(move || checks.fetch_add(1, Ordering::SeqCst) < 3);
        }
        assert!(writer.close_explicit(first).await.is_err());
        assert_eq!(
            room.rows().await.len(),
            if issued { 4 } else { 2 },
            "{name}"
        );
        // The child's own end commits while the close stays parked.
        let (ticket, child, request, resumed) = {
            let closes = writer.host.closes.read().unwrap();
            closes[room.dir.conversation.as_str()]
                .parked_child_for_test()
                .expect("the child is parked")
        };
        assert_eq!(resumed, issued, "{name}");
        let cut = room.close();
        let proof = Admission {
            actor: cut.actor.clone(),
            directory: cut.directory.clone(),
            closing: Some(ticket),
            record_retention: Some(cut.retention.clone()),
            session_k: child.generation.try_into().unwrap(),
            occurred_ms: chrono::Utc::now().timestamp_millis(),
            deadline: cut.deadline,
            initial: false,
            original_request: None,
            follows: None,
            silences: None,
            intervals: None,
            gateway_digest: None,
            pending: None,
            codec: None,
        };
        let Ok(Outcome::Applied { seq, .. }) = writer
            .execute_ordered(proof, request, || true, |_, _, _| {})
            .await
        else {
            panic!("{name}: the child's own end commits")
        };
        let settled = room.rows().await;
        assert_eq!((settlements(&settled), finals(&settled)), (1, 0), "{name}");
        assert_eq!(settled.last().unwrap().seq, seq, "{name}");
        assert!(
            writer.runtime.resolve(&room.call()).is_err(),
            "{name}: the ended slot retired with its commit"
        );
        if issued {
            assert!(
                matches!(
                    writer.close_explicit(room.close()).await,
                    Ok(Close::Closed { .. })
                ),
                "{name}"
            );
        } else {
            // Unissued work resumes only under a fresh Store authorization.
            assert!(room.retry().await.unwrap(), "{name}");
        }
        let closed = room.rows().await;
        assert_eq!(&closed[..settled.len()], &settled[..], "{name}");
        assert_eq!(verified_close_entries(writer, &closed).len(), 4, "{name}");
        assert_eq!((settlements(&closed), finals(&closed)), (1, 1), "{name}");
        assert_eq!(room.adapter.released(), 1, "{name}: no re-dispatch");
    }
}

/// Scenario 2. One commit of the child's Settlement fails with a proven
/// rollback: the close parks the issued child, and the retry commits only
/// the Settlement and the Final, without dispatching the end again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_one_settlement_commit_fault_parks_then_finishes_once() {
    let room = Room::open("fault-settlement.sqlite").await;
    let writer = room.writer();
    writer.journal.fault_fail_next_commit(is_child_settlement);
    assert!(writer.close_explicit(room.close()).await.is_err());
    let issued = room.rows().await;
    assert_eq!(issued.len(), 4);
    assert_eq!(settlements(&issued), 0);
    assert_eq!(room.adapter.released(), 1);
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Ok(Close::Closed { .. })
    ));
    let closed = room.rows().await;
    assert_eq!(&closed[..4], &issued[..]);
    assert_eq!(verified_close_entries(writer, &closed).len(), 4);
    assert_eq!((settlements(&closed), finals(&closed)), (1, 1));
    assert_eq!(room.adapter.released(), 1, "no re-dispatch");
    assert!(room.retry().await.unwrap());
    assert_eq!(room.rows().await, closed);
    room.service.drain_canonical_runtime().await.unwrap();
}

/// Scenario 2, parent side. One commit of the close's Final fails with a
/// proven rollback after the child settled: the joined close parks and the
/// retry appends exactly one Final.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_one_close_final_commit_fault_parks_then_finishes_once() {
    let room = Room::open("fault-final.sqlite").await;
    let writer = room.writer();
    writer.journal.fault_fail_next_commit(is_close_final);
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Err(Refusal::Unavailable)
    ));
    let joined = room.rows().await;
    assert_eq!(joined.len(), 5);
    assert_eq!((settlements(&joined), finals(&joined)), (1, 0));
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Ok(Close::Closed { .. })
    ));
    let closed = room.rows().await;
    assert_eq!(&closed[..5], &joined[..]);
    assert_eq!(verified_close_entries(writer, &closed).len(), 4);
    assert_eq!((settlements(&closed), finals(&closed)), (1, 1));
    assert_eq!(room.adapter.released(), 1, "no re-dispatch");
    room.service.drain_canonical_runtime().await.unwrap();
}

/// Scenario 3. The child's physical release waits on the test. Meanwhile
/// the caller's pin is revoked and a concurrent retry arrives: no
/// Settlement lands and the end is not dispatched again. After release a
/// single Settlement lands and the close then finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_late_release_settles_once_only_after_release() {
    let room = Room::open("late-release.sqlite").await;
    let writer = room.writer().clone();
    let (started, release) = room.adapter.hold();
    let pinned = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut held = room.close();
    let pin = pinned.clone();
    held.current = Arc::new(move || pin.load(Ordering::SeqCst));
    let first = tokio::spawn({
        let writer = writer.clone();
        async move { writer.close_explicit(held).await }
    });
    started.await.unwrap();
    // Cancel the caller's authority while the release is outstanding.
    pinned.store(false, Ordering::SeqCst);
    let issued = room.rows().await;
    assert_eq!(issued.len(), 4, "the issue pair, no Settlement");
    assert_eq!(settlements(&issued), 0);
    // The issued child holds receipt admission until physical release.
    // A retry queues for that cut. Only the retry's deadline may elapse:
    // neither the deadline nor the revoked pin proves a child release.
    assert!(room.dir.receipts.try_write().is_err());
    let mut retry = room.close();
    retry.deadline = tick(writer.clock) + 150;
    let result = writer.close_explicit(retry).await;
    assert!(matches!(result, Err(Refusal::Deadline)), "{result:?}");
    assert!(!first.is_finished());
    assert_eq!(room.rows().await, issued);
    assert_eq!(room.adapter.released(), 1);
    release.send(()).unwrap();
    // The revoked caller cannot append the Final; its joined close parks.
    assert!(matches!(first.await.unwrap(), Err(Refusal::Forbidden)));
    let settled = room.rows().await;
    assert_eq!(&settled[..4], &issued[..]);
    assert_eq!((settlements(&settled), finals(&settled)), (1, 0));
    assert!(matches!(
        writer.close_explicit(room.close()).await,
        Ok(Close::Closed { .. })
    ));
    let closed = room.rows().await;
    assert_eq!(&closed[..5], &settled[..]);
    assert_eq!(verified_close_entries(&writer, &closed).len(), 4);
    assert_eq!((settlements(&closed), finals(&closed)), (1, 1));
    assert_eq!(room.adapter.released(), 1, "one physical release");
    room.service.drain_canonical_runtime().await.unwrap();
}

/// Scenario 4. Stop the process right after the child's end attempt
/// commits. The first restart's resolver settles the issued end and a
/// fresh retry completes the close once; the second restart replays the
/// same terminal close without appending or dispatching anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_close_interrupted_after_issue_completes_once_across_two_restarts() {
    let room = Room::open("two-restarts.sqlite").await;
    let writer = room.writer();
    let stop = room.service.canonical_runtime.get().unwrap().stop.clone();
    let mut interrupted = room.close();
    let checks = AtomicUsize::new(0);
    // Check 4 is the child's issue commit: approve it, then stop.
    interrupted.current = Arc::new(move || {
        if checks.fetch_add(1, Ordering::SeqCst) == 4 {
            stop.cancel();
        }
        true
    });
    assert!(writer.close_explicit(interrupted).await.is_err());
    let issued = room.rows().await;
    assert_eq!(issued.len(), 4, "open, close admission, end issue pair");
    assert!(matches!(issued[3].fact.phase, Phase::Attempt { .. }));
    assert_eq!(room.adapter.released(), 0, "stopped before dispatch");
    let room = room.restart().await;
    let recovered = room.rows().await;
    assert_eq!(&recovered[..4], &issued[..]);
    assert_eq!(
        (settlements(&recovered), finals(&recovered)),
        (1, 0),
        "the resolver settles the issued end once at recovery"
    );
    assert!(room.retry().await.unwrap());
    let closed = room.rows().await;
    assert_eq!(&closed[..recovered.len()], &recovered[..]);
    assert_eq!((settlements(&closed), finals(&closed)), (1, 1));
    assert_eq!(
        room.adapter.released(),
        0,
        "the resolver dispatches nothing"
    );
    let room = room.restart().await;
    assert_eq!(room.rows().await, closed);
    assert!(room.retry().await.unwrap(), "the second boot replays");
    assert_eq!(room.rows().await, closed, "the replay appends nothing");
    assert_eq!(room.adapter.released(), 0);
    room.service.drain_canonical_runtime().await.unwrap();
}

/// A resumed child whose own live slot awaits no commit contradicts the
/// owner: no live path reaches it, so the test forges the continuation. The
/// close reports the named conflict every time, stays parked and neither
/// joins, issues nor finishes anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn align004_resumed_child_that_awaits_no_commit_fails_closed() {
    let room = Room::open("out-of-state.sqlite").await;
    let writer = room.writer();
    let mut first = room.close();
    let checks = AtomicUsize::new(0);
    first.current = Arc::new(move || checks.fetch_add(1, Ordering::SeqCst) < 3);
    assert!(writer.close_explicit(first).await.is_err());
    let parked = room.rows().await;
    assert_eq!(parked.len(), 2, "the child was never issued");
    writer
        .host
        .closes
        .write()
        .unwrap()
        .get_mut(room.dir.conversation.as_str())
        .unwrap()
        .claim_issued_for_test();
    for _ in 0..2 {
        assert!(matches!(
            writer.close_explicit(room.close()).await,
            Err(close_journal::CHILD_OUT_OF_STATE)
        ));
    }
    assert_eq!(room.rows().await, parked);
    assert_eq!(room.adapter.released(), 0);
    assert!(writer.runtime.resolve(&room.call()).is_ok(), "still live");
}
