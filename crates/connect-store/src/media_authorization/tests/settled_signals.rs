//! One change costs the worker a bounded number of turns, and reading the
//! signals of a replaced subscription loses no change.
use super::*;
use crate::runtime_membership::{Generation, Withdrawals};
use event_listener::Listener;
use std::{
    future::Future,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

type Act = Box<dyn FnOnce() + Send>;

/// Acts once, at the moment at which the worker reads an old subscription.
struct WhenRead {
    armed: bool,
    act: Arc<Mutex<Option<Act>>>,
}
impl Future for WhenRead {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        if std::mem::replace(&mut self.armed, true) {
            let act = self.act.lock().unwrap().take();
            act.into_iter().for_each(|act| act());
        }
        Poll::Pending
    }
}

/// Stays current through every phase, as an accepted connection does.
struct Phased {
    phase: Arc<Event>,
    life: Generation,
    when_read: Arc<Mutex<Option<Act>>>,
    armed: Arc<AtomicUsize>,
}
impl SnapshotFacts for Phased {
    fn current(&self) -> bool {
        self.life.current()
    }
    fn watch(&self, watch: &mut Watch) {
        self.armed.fetch_add(1, Ordering::Relaxed);
        watch.listen(WhenRead {
            armed: false,
            act: self.when_read.clone(),
        });
        watch.listen(self.phase.listen());
        watch.generation(&self.life);
    }
}

struct Call {
    f: Fixture,
    phase: Arc<Event>,
    life: Generation,
    when_read: Arc<Mutex<Option<Act>>>,
    armed: Arc<AtomicUsize>,
    routes: Vec<Handle<Phased>>,
    watcher: OwnedWatcher,
}
impl Call {
    /// Several routes that follow the same phase, with an idle worker.
    fn new(routes: usize) -> Self {
        let f = Fixture::new();
        let (phase, life) = (Arc::new(Event::new()), Generation::default());
        let when_read = Arc::new(Mutex::new(None));
        let armed = Arc::new(AtomicUsize::new(0));
        let until = Instant::now() + Duration::from_secs(10);
        let routes: Vec<_> = (0..routes)
            .map(|_| {
                let (manager, scope) = (f.manager.clone(), f.scope.clone());
                let (phase, life) = (phase.clone(), life.clone());
                let (when_read, armed) = (when_read.clone(), armed.clone());
                f.registry
                    .register(move || {
                        let facts = Phased {
                            phase: phase.clone(),
                            life: life.clone(),
                            when_read: when_read.clone(),
                            armed: armed.clone(),
                        };
                        let read = manager.try_acquire(std::slice::from_ref(&scope))?;
                        Prepared::new(Arc::new(facts), read, until)
                    })
                    .unwrap()
            })
            .collect();
        let watcher = f.start();
        super::until(|| routes.iter().all(|route| route.admit().is_ok()));
        let call = Self {
            f,
            phase,
            life,
            when_read,
            armed,
            routes,
            watcher,
        };
        call.settle();
        call
    }
    fn turns(&self) -> usize {
        self.f.registry.original_idle_waits.load(Ordering::Relaxed)
    }
    /// The turns until the worker rests. Fails if it never does.
    fn settle(&self) -> usize {
        let before = self.turns();
        for _ in 0..40 {
            let turn = self.f.registry.wait_started.listen();
            if turn.wait_timeout(Duration::from_millis(50)).is_none() {
                return self.turns() - before;
            }
        }
        panic!(
            "one change kept the worker turning, {} times",
            self.turns() - before
        );
    }
}

#[test]
fn one_signal_costs_a_few_turns_and_the_worker_rests_again() {
    for routes in [1, 2, 5] {
        let mut call = Call::new(routes);
        for _ in 0..3 {
            call.phase.notify(usize::MAX);
            let turns = call.settle();
            assert!(turns <= 4, "{routes} routes: {turns} turns for one signal");
        }
        assert!(call.routes.iter().all(|route| route.admit().is_ok()));
        call.watcher.shutdown().unwrap();
    }
}

#[test]
fn a_change_after_a_settled_signal_still_wakes_the_worker_at_once() {
    let mut call = Call::new(2);
    call.phase.notify(usize::MAX);
    call.settle();
    let withdrawn = call.routes[1].changes();
    let epoch = call.routes[1].admit().unwrap().packet_epoch();
    Withdrawals::default().invalidate(&call.life);
    assert!(withdrawn.wait_timeout(Duration::from_secs(1)).is_some());
    assert!(!epoch.current());
    assert!(call.routes.iter().all(|route| route.admit().is_err()));
    call.watcher.shutdown().unwrap();
}

/// Neither order of reading and subscribing may lose a change: one that is
/// recorded (a life that ends) and one that is only signalled (a phase).
#[test]
fn a_change_while_the_old_subscriptions_are_read_is_not_lost() {
    let mut call = Call::new(1);
    let (phase, life) = (call.phase.clone(), call.life.clone());

    *call.when_read.lock().unwrap() = Some(Box::new(move || drop(phase.notify(usize::MAX))));
    let before = call.armed.load(Ordering::Relaxed);
    call.phase.notify(usize::MAX);
    super::until(|| call.when_read.lock().unwrap().is_none());
    call.settle();
    let armed = call.armed.load(Ordering::Relaxed) - before;
    assert_eq!(armed, 2, "the second phase was not looked at");

    let withdrawn = call.routes[0].changes();
    *call.when_read.lock().unwrap() =
        Some(Box::new(move || Withdrawals::default().invalidate(&life)));
    call.phase.notify(usize::MAX);
    assert!(withdrawn.wait_timeout(Duration::from_secs(1)).is_some());
    super::until(|| call.routes[0].admit().is_err());
    call.settle();
    call.watcher.shutdown().unwrap();
}
