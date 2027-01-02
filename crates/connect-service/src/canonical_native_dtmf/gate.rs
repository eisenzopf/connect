//! Stop a real tone at a delivery boundary. Tests can cross live registrations
//! before dispatch or interrupt a completed write before its outcome is saved.
use super::Listener;
use crate::canonical_sip_signal::SipLeg;
use rvoip_core::{
    ids::SessionId, orchestrator::Orchestrator, staged_streams::DtmfSourceLockForTest,
};
use rvoip_uctp::v2::native_dtmf::NativeDtmfObservation;
use std::sync::{Arc, Condvar, Mutex, OnceLock};

/// Where the next tone's deliveries meet the test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToneStop {
    /// Hold no lock, but let no tone read its recipients yet.
    Reading,
    /// Hold this source lock once both deliveries are about to prepare.
    /// `None` is the flow's signal lock.
    Preparing(Option<DtmfSourceLockForTest>),
    /// Hold this source lock once both deliveries have prepared.
    Writing(Option<DtmfSourceLockForTest>),
    /// Hold Core's record of the call's people when a tone is about to seal
    /// its source and audience.
    Capturing,
    /// Hold no lock, but let no prepared delivery continue.
    Prepared,
    /// A successful SIP write has dropped its leases but has not yet settled.
    GatewaySettling,
}

/// Stop deliveries until [`ToneGate::release`]. Lock tests require two recipients.
pub struct ToneGate {
    stop: ToneStop,
    started: OnceLock<()>,
    interrupted: OnceLock<()>,
    crossing: OnceLock<()>,
    phone: Mutex<Option<SipLeg>>,
    device: Mutex<Option<Arc<Listener>>>,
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
            interrupted: OnceLock::new(),
            crossing: OnceLock::new(),
            phone: Mutex::default(),
            device: Mutex::default(),
            both: tokio::sync::Barrier::new(2),
            met: tokio::sync::Semaphore::new(0),
            open: tokio_util::sync::CancellationToken::new(),
            released: Default::default(),
        })
    }
    /// Arm just one phone and one native recipient for a cross-call test.
    pub fn arm_crossing(&self) {
        assert_eq!(self.stop, ToneStop::Prepared);
        self.crossing.set(()).expect("already armed");
    }
    // Capture only the physical bindings. The signed request, frozen target,
    // prepared Core route and receipt remain those of the issuing server.
    pub(super) fn stage_phone(&self, leg: &SipLeg) {
        if self.crossing.get().is_some() && !self.open.is_cancelled() {
            assert!(self.phone.lock().unwrap().replace(leg.clone()).is_none());
        }
    }
    pub(super) fn stage_device(&self, listener: &Arc<Listener>) {
        if self.crossing.get().is_some() && !self.open.is_cancelled() {
            assert!(self
                .device
                .lock()
                .unwrap()
                .replace(listener.clone())
                .is_none());
        }
    }
    pub(super) fn take_phone(&self) -> Option<SipLeg> {
        self.phone.lock().unwrap().take()
    }
    pub(super) fn take_device(&self) -> Option<Arc<Listener>> {
        self.device.lock().unwrap().take()
    }
    /// Cross two real installed dialogs while both calls are stopped at Prepared.
    pub fn cross_phones(&self, other: &Self) {
        let a = self.take_phone().expect("first phone");
        let b = other.take_phone().expect("second phone");
        assert!(matches!(
            (&a, &b),
            (SipLeg::Installed(_), SipLeg::Installed(_))
        ));
        assert!(!a.cancelled() && !b.cancelled());
        let (first, second) = (a.origin().unwrap(), b.origin().unwrap());
        assert!(first.sip_call_id() != second.sip_call_id());
        assert!(!a.matches(&second) && !b.matches(&first));
        other.stage_phone(&a);
        self.stage_phone(&b);
    }
    /// Exercise the same refusal on native physical registrations.
    pub fn cross_devices(&self, other: &Self) {
        let a = self.take_device().expect("first device");
        let b = other.take_device().expect("second device");
        assert!(a.registration.current() && b.registration.current());
        assert!(a.id != b.id && !Arc::ptr_eq(&a.registration, &b.registration));
        other.stage_device(&a);
        self.stage_device(&b);
    }
    /// Resolves once this many deliveries were refused or stopped.
    pub async fn met(&self, deliveries: u32) {
        self.met
            .acquire_many(deliveries)
            .await
            .expect("never closed")
            .forget();
    }
    /// Simulate loss of the gateway worker before its captured outcome is saved.
    pub fn interrupt(&self) {
        assert_eq!(self.stop, ToneStop::GatewaySettling);
        self.interrupted.set(()).expect("already interrupted");
        self.release();
    }
    pub(super) async fn gateway_interrupted(&self) -> bool {
        if self.stop != ToneStop::GatewaySettling {
            return false;
        }
        self.met.add_permits(1);
        self.open.cancelled().await;
        self.interrupted.get().is_some()
    }
    pub fn release(&self) {
        *self.released.0.lock().unwrap() = true;
        self.released.1.notify_all();
        self.open.cancel();
    }
    fn hold(&self, observed: &NativeDtmfObservation, lock: Option<DtmfSourceLockForTest>) {
        let observed = observed.clone();
        self.hold_with(move |held| observed.with_source_lock_for_test(lock, held));
    }
    /// Hold what `lock` holds while it runs its argument, once, until released.
    fn hold_with(&self, lock: impl FnOnce(&mut dyn FnMut()) + Send + 'static) {
        self.started.get_or_init(|| {
            let released = self.released.clone();
            let (held, ready) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                lock(&mut || {
                    held.send(()).unwrap();
                    let done = released.0.lock().unwrap();
                    drop(released.1.wait_while(done, |done| !*done).unwrap());
                });
            });
            ready.recv().unwrap();
        });
    }
    pub(super) async fn reading(&self) {
        if self.stop == ToneStop::Reading {
            self.met.add_permits(1);
            self.open.cancelled().await;
        }
    }
    pub(super) fn capturing(&self, core: &Arc<Orchestrator>, session: &SessionId) {
        if self.stop == ToneStop::Capturing {
            let (core, session) = (core.clone(), session.clone());
            self.hold_with(move |held| {
                core.with_participant_model_state_exclusion_for_test(&session, held)
                    .unwrap();
            });
        }
    }
    pub(super) fn capture_refused(&self) {
        if self.stop == ToneStop::Capturing {
            self.met.add_permits(1);
        }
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
            ToneStop::Reading
            | ToneStop::Capturing
            | ToneStop::Preparing(_)
            | ToneStop::GatewaySettling => {}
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
