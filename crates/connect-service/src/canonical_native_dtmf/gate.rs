//! Tests hold one real source lock, or the time between preparation and the
//! first write, of the next tone. Nothing here decides a tone's outcome.
use rvoip_core::staged_streams::DtmfSourceLockForTest;
use rvoip_uctp::v2::native_dtmf::NativeDtmfObservation;
use std::sync::{Arc, Condvar, Mutex, OnceLock};

/// Where the next tone's deliveries meet the test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToneStop {
    /// Hold this source lock once both deliveries are about to prepare.
    /// `None` is the flow's signal lock.
    Preparing(Option<DtmfSourceLockForTest>),
    /// Hold this source lock once both deliveries have prepared.
    Writing(Option<DtmfSourceLockForTest>),
    /// Hold no lock, but let no prepared delivery continue.
    Prepared,
}

/// A tone for exactly two people waits here until [`ToneGate::release`].
pub struct ToneGate {
    stop: ToneStop,
    started: OnceLock<()>,
    /// The lock is taken only when neither delivery needs it to get here.
    both: tokio::sync::Barrier,
    met: tokio::sync::Semaphore,
    open: tokio_util::sync::CancellationToken,
    released: Arc<(Mutex<bool>, Condvar)>,
}
impl ToneGate {
    pub(crate) fn new(stop: ToneStop) -> Arc<Self> {
        Arc::new(Self {
            stop,
            started: OnceLock::new(),
            both: tokio::sync::Barrier::new(2),
            met: tokio::sync::Semaphore::new(0),
            open: tokio_util::sync::CancellationToken::new(),
            released: Default::default(),
        })
    }
    /// Resolves once this many deliveries were refused or stopped.
    pub async fn met(&self, deliveries: u32) {
        self.met
            .acquire_many(deliveries)
            .await
            .expect("never closed")
            .forget();
    }
    pub fn release(&self) {
        *self.released.0.lock().unwrap() = true;
        self.released.1.notify_all();
        self.open.cancel();
    }
    fn hold(&self, observed: &NativeDtmfObservation, lock: Option<DtmfSourceLockForTest>) {
        self.started.get_or_init(|| {
            let (observed, released) = (observed.clone(), self.released.clone());
            let (held, ready) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                observed.with_source_lock_for_test(lock, || {
                    held.send(()).unwrap();
                    let done = released.0.lock().unwrap();
                    drop(released.1.wait_while(done, |done| !*done).unwrap());
                });
            });
            ready.recv().unwrap();
        });
    }
    pub(super) async fn preparing(&self, observed: &NativeDtmfObservation) {
        if let ToneStop::Preparing(lock) = self.stop {
            self.both.wait().await;
            self.hold(observed, lock);
        }
    }
    pub(super) fn refused(&self) {
        if matches!(self.stop, ToneStop::Preparing(_)) {
            self.met.add_permits(1);
        }
    }
    pub(super) async fn prepared(&self, observed: &NativeDtmfObservation) {
        match self.stop {
            ToneStop::Preparing(_) => {}
            ToneStop::Writing(lock) => {
                self.both.wait().await;
                self.hold(observed, lock);
                self.met.add_permits(1);
            }
            ToneStop::Prepared => {
                self.met.add_permits(1);
                self.open.cancelled().await;
            }
        }
    }
}
