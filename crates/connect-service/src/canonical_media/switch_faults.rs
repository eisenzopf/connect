//! Faults inside or just after one real media switch, and in the server's own
//! end of a Session, for tests of what a caller is told afterwards. Compiled
//! only with test-support.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// What happens to the next consultation, return or handoff switch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwitchFault {
    /// The engine asks for current permission and is refused.
    Refused,
    /// The engine's own call panics before it has changed anything.
    Panics,
    /// The switch happens, and the task that has its answer dies.
    AnswerLost,
    /// A consultation switches and is recorded, but the live Session never
    /// hears that Core did it.
    SessionUntold,
}

#[derive(Default)]
pub struct SwitchFaults {
    next: Mutex<Option<SwitchFault>>,
    consultations: Mutex<Option<tokio::sync::mpsc::Sender<(String, &'static str)>>>,

    unsaved: AtomicBool,
    /// How many outcomes are still saved before the others are held.
    let_through: AtomicUsize,
    /// How many more outcomes can be saved, if that is limited.
    savable: Mutex<Option<usize>>,
    refused: AtomicBool,
    unsaved_ends: AtomicUsize,
    slow_cleanup: Mutex<Option<std::time::Duration>>,
    cleaning: AtomicBool,
    notices: Mutex<Vec<std::sync::Weak<dyn std::any::Any + Send + Sync>>>,
    cut_hold: Mutex<Option<Arc<CutHold>>>,
    give_back: Mutex<Option<Arc<GiveBackHold>>>,
    while_sealing: Mutex<Vec<Sealing>>,
    /// Sound of the person who stays, sent just before the latest switch.
    on_the_way: Mutex<Option<Arc<dyn rvoip_core::staged_streams::PacketEpoch>>>,
    revoke_while_sealing: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// One stream of a move, and whether its next packet would be let in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Arriving {
    pub medium: Medium,
    /// Sent by the new device, or else by the person who stays.
    pub from_new_device: bool,
    pub admitted: bool,
}

/// What happened to arriving packets in the owner turn that sealed one move,
/// before that turn published its routes.
#[derive(Clone, Debug, Default)]
pub struct Sealing {
    pub packets: Vec<Arriving>,
    /// The same streams in the same turn, after the armed revocation.
    pub after_revocation: Option<Vec<Arriving>>,
}

/// One device move that is held where a try to switch was refused.
///
/// Either its tries come late, each after its packet was found fresh and before
/// anything is proved or locked, until Core refuses one only because the packet
/// had grown too old. Or its first try waits until the test holds a lock that
/// the switch needs, and is refused for that lock.
#[derive(Default)]
pub struct CutHold {
    busy: bool,
    at_cut: tokio::sync::Notify,
    cut: tokio::sync::Notify,
    refused: tokio::sync::Notify,
    go: tokio::sync::Notify,
    found: AtomicBool,
}
impl CutHold {
    /// The move is about to switch for the first time and waits.
    pub async fn at_cut(&self) {
        self.at_cut.notified().await;
    }
    pub fn try_the_cut(&self) {
        self.cut.notify_one();
    }
    /// The try was refused for a held lock. The move holds nothing and stays
    /// here until it is released.
    pub async fn found_busy(&self) {
        self.refused.notified().await;
    }
    /// The packet was found too old. The move holds nothing and stays here,
    /// before it waits for the next packet, until it is released.
    pub async fn found_too_old(&self) {
        self.refused.notified().await;
    }
    pub fn release(&self) {
        self.go.notify_one();
    }
}
/// The server has shut the private device off and is about to give the call
/// back. It waits here and has asked nothing of the engine yet. This holds no
/// lock and no permit, so nothing else that reached the caller would be held up.
#[derive(Default)]
pub struct GiveBackHold {
    reached: tokio::sync::Notify,
    go: tokio::sync::Notify,
}
impl GiveBackHold {
    pub async fn reached(&self) {
        self.reached.notified().await;
    }
    pub fn release(&self) {
        self.go.notify_one();
    }
}
impl SwitchFaults {
    /// The next time the server gives a call back by itself, it waits first.
    pub fn hold_next_give_back(&self) -> Arc<GiveBackHold> {
        let hold = Arc::new(GiveBackHold::default());
        *self.give_back.lock().unwrap() = Some(hold.clone());
        hold
    }
    pub(crate) async fn before_give_back(&self) {
        let hold = self.give_back.lock().unwrap().take();
        if let Some(hold) = hold {
            hold.reached.notify_one();
            hold.go.notified().await;
        }
    }
    /// Subscribe before issuing a command. A slow observer can miss a
    /// decision, but it must never hold up delivery of the actual effect.
    pub fn watch_consultations(&self) -> tokio::sync::mpsc::Receiver<(String, &'static str)> {
        let (sender, receiver) = tokio::sync::mpsc::channel(64);
        *self.consultations.lock().unwrap() = Some(sender);
        receiver
    }

    pub(crate) fn consultation_decided(&self, original: &str, row: &'static str) {
        if let Some(sender) = self.consultations.lock().unwrap().as_ref() {
            let _ = sender.try_send((original.to_owned(), row));
        }
    }

    pub fn arm(&self, fault: SwitchFault) {
        assert!(self.next.lock().unwrap().replace(fault).is_none());
    }
    /// True once the armed fault has happened.
    pub fn happened(&self) -> bool {
        self.next.lock().unwrap().is_none()
    }
    /// While true, no outcome of a switch can be saved. Other writes can.
    pub fn hold_outcomes(&self, held: bool) {
        self.unsaved.store(held, Ordering::SeqCst);
    }
    /// The next outcome is saved. Those after it are held until released.
    pub fn hold_after_next(&self) {
        self.let_through.store(1, Ordering::SeqCst);
        self.hold_outcomes(true);
    }
    /// The Store saves this many more outcomes of switches and then refuses
    /// every other one for good.
    pub fn refuse_outcomes_after(&self, saved: usize) {
        *self.savable.lock().unwrap() = Some(saved);
    }
    /// True once an outcome was refused for good.
    pub fn refused_an_outcome(&self) -> bool {
        self.refused.load(Ordering::SeqCst)
    }
    /// The next `count` records of an end by the server itself are refused.
    pub fn refuse_own_ends(&self, count: usize) {
        self.unsaved_ends.store(count, Ordering::SeqCst);
    }
    /// How many refusals of `refuse_own_ends` have not happened yet.
    pub fn refusals_left(&self) -> usize {
        self.unsaved_ends.load(Ordering::SeqCst)
    }
    pub(crate) fn watch_notices(
        &self,
        registration: std::sync::Weak<dyn std::any::Any + Send + Sync>,
    ) {
        self.notices.lock().unwrap().push(registration);
    }
    /// How many devices that were being moved are still registered for notices
    /// of where a picture begins.
    pub fn registered_for_notices(&self) -> usize {
        let notices = self.notices.lock().unwrap();
        notices.iter().filter(|n| n.strong_count() > 0).count()
    }
    /// Every device move so far that reached its seal.
    pub fn sealed(&self) -> Vec<Sealing> {
        self.while_sealing.lock().unwrap().clone()
    }
    /// Whether the mixer would still take a packet that the person who stays
    /// sent before the latest move switched. `None` when nothing was sent under
    /// an earlier move.
    pub fn sound_sent_before_the_switch_is_valid(&self) -> Option<bool> {
        let epoch = self.on_the_way.lock().unwrap().clone();
        epoch.map(|epoch| epoch.current())
    }
    pub(crate) fn waits_for_the_mixer(
        &self,
        epoch: Option<Arc<dyn rvoip_core::staged_streams::PacketEpoch>>,
    ) {
        *self.on_the_way.lock().unwrap() = epoch;
    }
    /// `revoke` takes the login of the person who stays while the next move is
    /// being sealed. That turn goes on once their packets are refused, or after
    /// five seconds.
    pub fn revoke_while_sealing(&self, revoke: impl FnOnce() + Send + 'static) {
        *self.revoke_while_sealing.lock().unwrap() = Some(Box::new(revoke));
    }
    /// Inside the owner turn, so nothing here may need the Session.
    pub(crate) fn sealing(&self, ask: impl Fn() -> Vec<Arriving>) {
        let mut sealing = Sealing {
            packets: ask(),
            after_revocation: None,
        };
        let revoke = self.revoke_while_sealing.lock().unwrap().take();
        if let Some(revoke) = revoke {
            // It may wait for this very Session after its first effect.
            std::thread::spawn(revoke);
            let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut packets = ask();
            while packets.iter().any(|p| p.admitted && !p.from_new_device)
                && std::time::Instant::now() < until
            {
                std::thread::sleep(std::time::Duration::from_millis(1));
                packets = ask();
            }
            sealing.after_revocation = Some(packets);
        }
        self.while_sealing.lock().unwrap().push(sealing);
    }
    /// The media of the next Session that the server ends takes this long.
    pub fn slow_next_cleanup(&self, time: std::time::Duration) {
        *self.slow_cleanup.lock().unwrap() = Some(time);
    }
    /// Whether the cleanup of `slow_next_cleanup` has not begun yet.
    pub fn cleanup_waits(&self) -> bool {
        self.slow_cleanup.lock().unwrap().is_some()
    }
    /// Whether that cleanup is under way.
    pub fn cleanup_runs(&self) -> bool {
        self.cleaning.load(Ordering::SeqCst)
    }
    /// The next device move finds its packet too old at the switch.
    pub fn delay_next_cut(&self) -> Arc<CutHold> {
        let hold = Arc::new(CutHold::default());
        *self.cut_hold.lock().unwrap() = Some(hold.clone());
        hold
    }
    /// The next device move waits before its first try to switch, and again
    /// after a try that a held lock refused.
    pub fn hold_next_busy_cut(&self) -> Arc<CutHold> {
        let hold = Arc::new(CutHold {
            busy: true,
            ..Default::default()
        });
        *self.cut_hold.lock().unwrap() = Some(hold.clone());
        hold
    }
    fn held(&self, busy: bool) -> Option<Arc<CutHold>> {
        let hold = self.cut_hold.lock().unwrap().clone();
        hold.filter(|hold| hold.busy == busy && !hold.found.load(Ordering::SeqCst))
    }
    pub(crate) async fn before_cut(&self) {
        if self.held(false).is_some() {
            // A packet may be 200 ms old at the switch.
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }
        if let Some(hold) = self.held(true) {
            hold.at_cut.notify_one();
            hold.cut.notified().await;
        }
    }
    pub(crate) async fn found_too_old(&self) {
        self.refused(false).await;
    }
    pub(crate) async fn found_busy(&self) {
        self.refused(true).await;
    }
    async fn refused(&self, busy: bool) {
        if let Some(hold) = self.held(busy) {
            hold.found.store(true, Ordering::SeqCst);
            hold.refused.notify_one();
            hold.go.notified().await;
        }
    }
    pub(crate) async fn clean_up(&self) {
        let time = self.slow_cleanup.lock().unwrap().take();
        if let Some(time) = time {
            self.cleaning.store(true, Ordering::SeqCst);
            tokio::time::sleep(time).await;
            self.cleaning.store(false, Ordering::SeqCst);
        }
    }
    pub(crate) fn save_own_end(&self) -> connect_protocol::Result<()> {
        let refused = self
            .unsaved_ends
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        refused.map_or(Ok(()), |_| Err(connect_protocol::Error::storage()))
    }
    fn take(&self, wanted: impl Fn(SwitchFault) -> bool) -> Option<SwitchFault> {
        let mut next = self.next.lock().unwrap();
        next.is_some_and(wanted).then(|| next.take()).flatten()
    }
    /// Called by the engine, before its first effect.
    pub(crate) fn inside(&self) -> ControlResult<()> {
        // The guard is gone before the panic, so the next test step can arm.
        match self.take(|fault| matches!(fault, SwitchFault::Refused | SwitchFault::Panics)) {
            Some(SwitchFault::Panics) => panic!("armed panic inside the engine"),
            Some(_) => Err(StreamControlError::Authority),
            None => Ok(()),
        }
    }
    pub(crate) fn answered(&self) {
        if self
            .take(|fault| fault == SwitchFault::AnswerLost)
            .is_some()
        {
            panic!("armed loss of the engine's answer");
        }
    }
    pub(crate) fn untold(&self) -> bool {
        self.take(|fault| fault == SwitchFault::SessionUntold)
            .is_some()
    }
    pub(crate) fn save(&self) -> connect_protocol::Result<()> {
        let through = |n: usize| n.checked_sub(1);
        if self.unsaved.load(Ordering::SeqCst)
            && self
                .let_through
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, through)
                .is_err()
        {
            return Err(connect_protocol::Error::storage());
        }
        if let Some(left) = self.savable.lock().unwrap().as_mut() {
            let Some(fewer) = left.checked_sub(1) else {
                self.refused.store(true, Ordering::SeqCst);
                return Err(connect_protocol::Error::new("conflict", "armed refusal"));
            };
            *left = fewer;
        }
        Ok(())
    }
}
