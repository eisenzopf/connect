//! A hint never holds capacity before eligibility or beyond its original expiry.
use super::*;
use crate::sdk::worker::{events::PendingSlot, native_retirement_tests::install};
use std::task::{Context, Wake, Waker};

#[derive(Default)]
struct Flag(AtomicBool);
impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Default)]
struct Fixture {
    cache: std::sync::Mutex<NativeCache>,
    media: media::Inbox,
    driver: Driver,
    abandoned: Notify,
}

impl Fixture {
    fn hint(&mut self, connection: &str, handle: u16) -> SelectorReceipt {
        let route = install(
            &mut self.cache.lock().unwrap(),
            &self.media,
            connection,
            handle,
        );
        let key = OperationKey {
            operation_id: "subscription".parse().unwrap(),
            command: "stream.subscribe".into(),
            scope: OperationScope {
                conversation_id: Some(route.conversation_id),
                session_id: Some(route.session_id),
                connection_id: Some(route.connection_id),
            },
        };
        issued(&self.cache, &key).unwrap();
        let receipt = remember(
            &self.cache,
            &key,
            &json!({
                "operation_id":"subscription","command_type":"stream.subscribe",
                "record_id":"opr_parent","state":"completed"
            }),
        )
        .unwrap()
        .unwrap();
        let hint = Envelope::from_value(json!({
            "v":2,"type":"operation.updated","id":"hint","ts":chrono::Utc::now(),
            "cid":key.scope.conversation_id,"sid":key.scope.session_id,
            "connid":connection,"operation_id":"automatic",
            "payload":{"operation_id":"automatic","record_id":"opr_auto",
                "command_type":"stream.reconcile","expected_revision":1,
                "state":"completed","revision":1,"subscription_record_id":"opr_parent",
                "stream_revision":2,"journal_hint":true,"resources_changed":false}
        }))
        .unwrap();
        assert!(self.driver.hint(&self.cache, &hint).unwrap());
        assert!(self
            .driver
            .hints
            .contains_key(&connection.parse::<ConnectionId>().unwrap()));
        receipt
    }
    fn admit(&mut self, slots: &Arc<Semaphore>) {
        self.driver.admit_hint(&self.cache, slots).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn parent_release_before_first_poll_never_extends_the_job() {
    let mut f = Fixture::default();
    let slots = Arc::new(Semaphore::new(1));
    let original = Instant::now() + Duration::from_secs(30);
    let parent = f.hint("first", 7);
    f.admit(&slots);
    assert_eq!(f.driver.deadline(), Some(original));
    assert_eq!(slots.available_permits(), 1);
    tokio::time::advance(Duration::from_secs(29)).await;
    parent.publish(&f.cache).unwrap();
    let now = Instant::now();
    f.driver.wait(&slots, &f.abandoned).await;
    assert_eq!(Instant::now(), now);
    f.admit(&slots);
    assert_eq!(f.driver.jobs.len(), 1);
    assert_eq!(slots.available_permits(), 0);
    assert_eq!(f.driver.jobs[0].deadline, original);
    assert_eq!(
        f.driver.jobs[0].announced.as_ref().unwrap().record_id,
        "opr_auto"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    f.driver.expire_jobs(&f.cache, Instant::now());
    assert_eq!(slots.available_permits(), 1);
    assert!(f.driver.deadline().is_none());
    let cache = f.cache.lock().unwrap();
    let state = cache
        .values()
        .next()
        .unwrap()
        .reconciliation
        .as_ref()
        .unwrap();
    assert_eq!(state.phase, NativeReconciliationPhase::Unresolved);
    assert_eq!(state.error, Some(ErrorKind::Deadline));
}

#[tokio::test(start_paused = true)]
async fn abandoned_grant_wakes_a_slot_blocked_hint_before_or_after_registration() {
    for first_poll in [false, true] {
        let mut f = Fixture::default();
        f.hint("first", 7).publish(&f.cache).unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let held = slots.acquire().await.unwrap();
        let mut caller = Box::pin(async {
            let pending = PendingSlot::new(&f.abandoned);
            let _slot = slots.clone().acquire_owned().await.unwrap();
            pending.published();
        });
        assert!(caller
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        drop(held);
        assert_eq!(slots.available_permits(), 0);
        f.driver.admit_hint(&f.cache, &slots).unwrap();
        assert!(f.driver.jobs.is_empty());
        let flag = Arc::new(Flag::default());
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut waiting = Box::pin(f.driver.wait(&slots, &f.abandoned));
        if first_poll {
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
        }
        drop(caller);
        if first_poll {
            assert!(flag.0.load(Ordering::Acquire));
        }
        assert!(waiting.as_mut().poll(&mut cx).is_ready());
        drop(waiting);
        assert_eq!(slots.available_permits(), 1);
        f.admit(&slots);
        assert_eq!(f.driver.jobs.len(), 1);
        assert_eq!(slots.available_permits(), 0);
        drop(f);
        assert_eq!(slots.available_permits(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn sustained_foreground_contention_until_expiry_never_promotes() {
    let mut f = Fixture::default();
    f.hint("first", 7).publish(&f.cache).unwrap();
    let slots = Arc::new(Semaphore::new(1));
    let foreground = slots.acquire().await.unwrap();
    let original = Instant::now() + Duration::from_secs(30);
    for _ in 0..3 {
        f.admit(&slots);
        assert_eq!(f.driver.deadline(), Some(original));
        assert!(f.driver.jobs.is_empty());
        tokio::time::advance(Duration::from_secs(7)).await;
    }
    f.driver.wait(&slots, &f.abandoned).await;
    assert!(Instant::now() >= original);
    drop(foreground);
    f.admit(&slots);
    assert_eq!(slots.available_permits(), 1);
    assert!(f.driver.deadline().is_none());
    assert!(f
        .cache
        .lock()
        .unwrap()
        .values()
        .all(|e| e.reconciliation.is_none()));
}

#[tokio::test(start_paused = true)]
async fn retirement_wakes_wait_without_late_promotion() {
    let mut f = Fixture::default();
    f.hint("first", 7).publish(&f.cache).unwrap();
    let slots = Arc::new(Semaphore::new(1));
    let foreground = slots.acquire().await.unwrap();
    f.admit(&slots);
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    let mut waiting = Box::pin(f.driver.wait(&slots, &f.abandoned));
    assert!(waiting
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    {
        let mut cache = f.cache.lock().unwrap();
        let (id, entry) = cache.iter_mut().next().unwrap();
        retire_entry(&f.media, id, entry).unwrap();
    }
    assert!(flag.0.load(Ordering::Acquire));
    drop(waiting);
    drop(foreground);
    f.admit(&slots);
    assert!(f.driver.deadline().is_none());
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_second_connection_keeps_a_due_turn_without_a_timer_poll() {
    let mut f = Fixture::default();
    f.hint("first", 7).publish(&f.cache).unwrap();
    f.hint("second", 8).publish(&f.cache).unwrap();
    let slots = Arc::new(Semaphore::new(2));
    f.admit(&slots);
    assert_eq!(f.driver.jobs.len(), 1);
    assert_eq!(slots.available_permits(), 1);
    // An in-flight first job must not strand the next eligible connection.
    let now = Instant::now();
    f.driver.jobs[0].read = false;
    f.driver.wait(&slots, &f.abandoned).await;
    assert_eq!(Instant::now(), now);
    f.admit(&slots);
    assert_eq!(f.driver.jobs.len(), 2);
    assert_ne!(f.driver.jobs[0].key.scope, f.driver.jobs[1].key.scope);
    assert_eq!(slots.available_permits(), 0);
    drop(f);
    assert_eq!(slots.available_permits(), 2);
}

/// Every read of an unsettled child has a cause: the server's notice or the
/// parent's own completion. An hour without one issues no read at all.
#[tokio::test(start_paused = true)]
async fn an_unsettled_job_reads_again_only_for_a_notice_or_its_parent() {
    let notice = |operation: &str, reply: Option<&str>| {
        let mut value = json!({"v":2,"type":"operation.updated","id":"notice",
            "ts":chrono::Utc::now(),"operation_id":operation,
            "payload":{"operation_id":operation,"state":"completed","revision":2}});
        if let Some(reply) = reply {
            value["in_reply_to"] = json!(reply);
        }
        Envelope::from_value(value).unwrap()
    };
    let mut f = Fixture::default();
    f.hint("first", 7).publish(&f.cache).unwrap();
    let slots = Arc::new(Semaphore::new(1));
    f.admit(&slots);
    let end = Instant::now() + Duration::from_secs(3600);
    f.driver.jobs[0].deadline = end;
    f.driver.jobs[0].read = false;
    f.driver.notice(&notice("another", None));
    f.driver.notice(&notice("automatic", Some("request")));
    assert!(!f.driver.jobs[0].read);
    f.driver.wait(&slots, &f.abandoned).await;
    assert_eq!(Instant::now(), end, "a timer asked for a read");
    assert!(!f.driver.jobs[0].read);

    f.driver.jobs[0].deadline = end + Duration::from_secs(3600);
    f.driver.notice(&notice("automatic", None));
    assert!(f.driver.jobs[0].read);
    f.driver.wait(&slots, &f.abandoned).await;
    assert_eq!(Instant::now(), end);

    // The parent completes between the read that missed it and the wait.
    f.driver.jobs[0].read = false;
    {
        let mut cache = f.cache.lock().unwrap();
        let entry = cache.values_mut().next().unwrap();
        f.driver.jobs[0].parent = Some(Box::pin(entry.routing_waiters.arm()));
        entry.routing_waiters.changed();
    }
    f.driver.wait(&slots, &f.abandoned).await;
    assert_eq!(Instant::now(), end);
    assert!(f.driver.jobs[0].read && f.driver.jobs[0].parent.is_none());
}
