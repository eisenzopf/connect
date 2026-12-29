//! Bounded delivery of the installed RTP floor on the original physical WSS peer.
use rvoip_core::stream_lifecycle::ReadyMediaBinding;
use rvoip_uctp::v2::auth_dispatch::{
    AuthorityLease, DispatchError, ReceiverVideoDelivery, ReceiverVideoReleaseOrigin,
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, Mutex, Notify, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

mod notice;
use notice::{Action, Input, Notice};

const CAPACITY: usize = 16;
const RETRY_OFFSETS_MS: [u64; 6] = [0, 100, 300, 700, 1500, 3100];
pub(super) const DELIVERY_LIFETIME: Duration = Duration::from_secs(5);

/// The negotiated application profile belongs to the physical WSS. Key and credential
/// incarnations change independently and still fence every individual publication.
#[derive(Default)]
pub(crate) struct NegotiatedReceipt(std::sync::OnceLock<(bool, bool)>);
/// connect/receiver-overlap/2 fixed local drain limit (profiles.json limits.drain_ms).
pub(crate) const RECEIVER_OVERLAP_DRAIN: Duration = Duration::from_millis(500);
impl NegotiatedReceipt {
    /// `overlap` is the echoed receiver-overlap/2 selection. The peer protocol
    /// already refused any echo other than the exact selected intersection.
    pub(crate) fn admit(
        &self,
        kind: &str,
        requested: bool,
        overlap: bool,
        supported: bool,
    ) -> Result<(), DispatchError> {
        if let Some((selected, selected_overlap)) = self.0.get() {
            return if (requested && !*selected) || (overlap && !*selected_overlap) {
                Err(DispatchError::Authority)
            } else {
                Ok(())
            };
        }
        if kind != "auth.response" || (requested && !supported) || (overlap && !requested) {
            return Err(DispatchError::Authority);
        }
        self.0
            .set((requested, overlap))
            .map_err(|_| DispatchError::Authority)
    }
    pub(crate) fn selected(&self) -> bool {
        self.0.get().is_some_and(|selected| selected.0)
    }
    pub(crate) fn overlap_selected(&self) -> bool {
        self.0
            .get()
            .is_some_and(|selected| selected.0 && selected.1)
    }
}

pub(crate) struct Queue {
    ack_reader: Arc<Notify>,
    sender: mpsc::Sender<Box<Publication>>,
    slots: Arc<Semaphore>,
    reader: Mutex<Reader<Publication>>,
}

struct Reader<T> {
    ack_reader: Arc<Notify>,
    incoming: mpsc::Receiver<Box<T>>,
    pending: Vec<Box<T>>,
}

/// One notice under the written OPS-010 exception. See "The one timed repeat"
/// in contracts/connect-operations.md.
trait Repeat {
    type Delivery;
    fn due(&self) -> Instant;
    /// Consume a verified receipt or the one expiry of this publication.
    fn retired(&mut self, now: Instant) -> Result<bool, DispatchError>;
    fn next_attempt(&mut self) -> Result<Self::Delivery, DispatchError>;
    fn schedule_next(&mut self, now: Instant) -> bool;
}

struct Slot {
    _physical: OwnedSemaphorePermit,
    _scope: Option<Box<dyn Send + Sync>>,
}
pub(crate) struct Reservation {
    ack_reader: Arc<Notify>,
    slot: Mutex<Option<(mpsc::OwnedPermit<Box<Publication>>, Arc<Slot>)>>,
}

/// A signed receipt can reach the reader after its delivery lease ends.
/// Keep the exact same live authority check for both paths. Only the
/// dispatcher's verified receipt can supply a historical timestamp.
pub(crate) struct PublicationAuthority {
    delivery: AuthorityLease,
    current: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl PublicationAuthority {
    pub(crate) fn checking<T: Send + Sync + 'static>(
        guard: T,
        deadline: Instant,
        current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        let current = Arc::new(current);
        let check = current.clone();
        Self {
            delivery: AuthorityLease::checking(guard, deadline, move || check()),
            current,
        }
    }

    fn permits_receipt(&self, verified_at: Instant) -> bool {
        self.delivery
            .deadline()
            .is_some_and(|end| verified_at < end)
            && (self.current)()
    }
}

struct Publication {
    slot: Arc<Slot>,
    origin: Arc<ReceiverVideoReleaseOrigin>,
    binding: ReadyMediaBinding,
    release: Value,
    installed: PublicationAuthority,
    first: Option<ReceiverVideoDelivery>,
    notice: Notice<ReceiverVideoReleaseOrigin>,
    attempt: usize,
}

impl Repeat for Publication {
    type Delivery = ReceiverVideoDelivery;

    fn retired(&mut self, now: Instant) -> Result<bool, DispatchError> {
        let received = self.origin.receipt().and_then(|r| r.acknowledged_at());
        Ok(self
            .notice
            .terminal(&self.origin, now, received, &self.installed, || {
                // rvoip verified handoff.received on the signed physical peer,
                // matching the original operation, notice, track digest and receiver.
                self.release["stream_generation"].as_u64() == Some(self.binding.generation)
                    && self.release["connection_generation"].as_u64()
                        == Some(self.binding.connection_generation)
            })?
            .is_some())
    }

    fn due(&self) -> Instant {
        self.notice.due(self.attempt)
    }

    fn next_attempt(&mut self) -> Result<ReceiverVideoDelivery, DispatchError> {
        let now = Instant::now();
        if self.retired(now)? || self.attempt >= RETRY_OFFSETS_MS.len() {
            return Err(DispatchError::Authority);
        }
        let authorized = self.installed.delivery.current();
        if self.first.is_none() {
            if self
                .notice
                .decide(&self.origin, Input::Retry, now, authorized)?
                != Action::Repeat
            {
                return Err(DispatchError::Authority);
            }
        } else if !authorized {
            return Err(DispatchError::Authority);
        }
        let delivery = match self.first.take() {
            Some(first) => Ok(first),
            // Fresh signed envelope ID, same original scope, floor and installed authority.
            None => self.origin.delivery(
                &self.binding,
                self.release.clone(),
                self.installed.delivery.retained(),
            ),
        }?;
        Ok(delivery.retaining_publication_slot(self.slot.clone()))
    }

    fn schedule_next(&mut self, now: Instant) -> bool {
        self.notice
            .advance(&mut self.attempt, now, self.origin.receipt().is_some())
    }
}

fn next_retry(
    published: Instant,
    previous: usize,
    now: Instant,
    deadline: Instant,
) -> Option<usize> {
    // A stalled writer gets one current notice. Missed timer ticks never
    // cause a burst or extend the original publication deadline.
    (previous + 1..RETRY_OFFSETS_MS.len()).find(|&attempt| {
        let due = published + Duration::from_millis(RETRY_OFFSETS_MS[attempt]);
        due > now && due < deadline
    })
}

impl Reservation {
    pub(crate) fn publish(
        &self,
        origin: Arc<ReceiverVideoReleaseOrigin>,
        binding: ReadyMediaBinding,
        release: Value,
        installed: PublicationAuthority,
        published: Instant,
    ) -> Result<(), DispatchError> {
        let first = origin.delivery(&binding, release.clone(), installed.delivery.retained())?;
        let (permit, slot) = self
            .slot
            .try_lock()
            .map_err(|_| DispatchError::Closed)?
            .take()
            .ok_or(DispatchError::Closed)?;
        let deadline = origin
            .deadline()
            .min(installed.delivery.deadline().unwrap_or(origin.deadline()));
        if let Some(receipt) = origin.receipt() {
            receipt.bind_ack_reader(self.ack_reader.clone())?;
        }
        permit.send(Box::new(Publication {
            slot,
            notice: Notice::published(&origin, published, deadline),
            origin,
            binding,
            release,
            installed,
            first: Some(first),
            attempt: 0,
        }));
        Ok(())
    }
}

impl Default for Queue {
    fn default() -> Self {
        let (sender, incoming) = mpsc::channel(CAPACITY);
        let ack_reader = Arc::new(Notify::new());
        Self {
            ack_reader: ack_reader.clone(),
            sender,
            slots: Arc::new(Semaphore::new(CAPACITY)),
            reader: Mutex::new(Reader {
                ack_reader,
                incoming,
                pending: Vec::new(),
            }),
        }
    }
}

impl Queue {
    #[cfg(test)]
    pub(crate) fn reserve(&self) -> Result<Reservation, DispatchError> {
        self.reserve_scoped(None)
    }
    pub(crate) fn reserve_scoped(
        &self,
        scope: Option<Box<dyn Send + Sync>>,
    ) -> Result<Reservation, DispatchError> {
        // This slot covers the whole retained publication, including retries
        // after the initial queue item was consumed.
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| DispatchError::Capacity)?;
        self.sender
            .clone()
            .try_reserve_owned()
            .map(|permit| Reservation {
                ack_reader: self.ack_reader.clone(),
                slot: Mutex::new(Some((
                    permit,
                    Arc::new(Slot {
                        _physical: slot,
                        _scope: scope,
                    }),
                ))),
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => DispatchError::Capacity,
                mpsc::error::TrySendError::Closed(_) => DispatchError::Closed,
            })
    }

    pub(crate) async fn next(
        &self,
        physical: &CancellationToken,
        stop: &CancellationToken,
    ) -> Result<ReceiverVideoDelivery, DispatchError> {
        self.reader.lock().await.next(physical, stop).await
    }
}

impl<T: Repeat> Reader<T> {
    async fn next(
        &mut self,
        physical: &CancellationToken,
        stop: &CancellationToken,
    ) -> Result<T::Delivery, DispatchError> {
        loop {
            if physical.is_cancelled() || stop.is_cancelled() {
                return Err(DispatchError::Closed);
            }
            while let Ok(publication) = self.incoming.try_recv() {
                self.pending.push(publication);
            }
            // A confirmed notice sends nothing more and frees its slot.
            let observed = Instant::now();
            // Retire on authority loss as well. No refused event can dispatch.
            self.pending
                .retain_mut(|entry| matches!(entry.retired(observed), Ok(false)));
            let earliest = self
                .pending
                .iter()
                .enumerate()
                .min_by_key(|(_, entry)| entry.due())
                .map(|(index, entry)| (index, entry.due()));
            let now = Instant::now();
            if let Some((index, due)) = earliest {
                if due <= now {
                    let mut publication = self.pending.swap_remove(index);
                    if let Ok(delivery) = publication.next_attempt() {
                        if publication.schedule_next(now) {
                            self.pending.push(publication);
                        }
                        return Ok(delivery);
                    }
                    continue;
                }
            }
            tokio::select! { biased;
                _ = physical.cancelled() => return Err(DispatchError::Closed),
                _ = stop.cancelled() => return Err(DispatchError::Closed),
                // notify_one retains a permit across the scan-to-wait gap.
                // Coalesced wakes are enough because we examine every pending origin.
                _ = self.ack_reader.notified() => {},
                entry = self.incoming.recv() => self.pending.push(entry.ok_or(DispatchError::Closed)?),
                _ = async {
                    match earliest {
                        Some((_, due)) => tokio::time::sleep_until(due).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{next_retry, Queue, Reader, Repeat, CAPACITY, DELIVERY_LIFETIME, RETRY_OFFSETS_MS};
    use rvoip_uctp::v2::auth_dispatch::DispatchError;
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn refresh_and_step_up_preserve_the_profile_of_the_authenticated_physical_peer() {
        let negotiated = super::NegotiatedReceipt::default();
        assert!(negotiated.admit("auth.refresh", true, false, true).is_err());
        negotiated
            .admit("auth.response", true, false, true)
            .unwrap();
        negotiated
            .admit("auth.refresh", false, false, true)
            .unwrap();
        negotiated
            .admit("auth.response", false, false, true)
            .unwrap();
        assert!(negotiated.selected());
        assert!(!negotiated.overlap_selected());
        // A later refresh cannot add receiver overlap the peer did not select.
        assert!(negotiated.admit("auth.refresh", true, true, true).is_err());

        let stock = super::NegotiatedReceipt::default();
        stock.admit("auth.response", false, false, true).unwrap();
        assert!(stock.admit("auth.response", true, false, true).is_err());
        assert!(!stock.selected());
        assert!(super::NegotiatedReceipt::default()
            .admit("auth.response", true, false, false)
            .is_err());
        // Overlap is only selected together with the publication receipt.
        assert!(super::NegotiatedReceipt::default()
            .admit("auth.response", false, true, true)
            .is_err());
        let overlap = super::NegotiatedReceipt::default();
        overlap.admit("auth.response", true, true, true).unwrap();
        assert!(overlap.overlap_selected());
        overlap.admit("auth.refresh", true, true, true).unwrap();
    }

    #[test]
    fn saturation_refuses_preparation_and_dropping_one_reservation_releases_capacity() {
        let physical = Queue::default();
        let mut pending: Vec<_> = (0..CAPACITY).map(|_| physical.reserve().unwrap()).collect();
        assert!(matches!(physical.reserve(), Err(DispatchError::Capacity)));
        assert!(Queue::default().reserve().is_ok());
        drop(pending.pop());
        assert!(physical.reserve().is_ok());
    }

    #[test]
    fn freeing_the_writer_queue_slot_does_not_free_the_retained_publication_slot() {
        let queue = Queue::default();
        let other: Vec<_> = (1..CAPACITY).map(|_| queue.reserve().unwrap()).collect();
        let (writer_slot, retained) = queue.reserve().unwrap().slot.into_inner().unwrap();
        drop(writer_slot);
        assert!(matches!(queue.reserve(), Err(DispatchError::Capacity)));
        drop(retained);
        assert!(queue.reserve().is_ok());
        assert_eq!(other.len(), CAPACITY - 1);
    }

    #[test]
    fn retries_keep_the_original_deadline_and_skip_elapsed_slots() {
        let published = Instant::now();
        let deadline = published + DELIVERY_LIFETIME;
        let at = |ms| published + Duration::from_millis(ms);
        let mut previous = 0;
        let mut actual = vec![published];
        while let Some(next) = next_retry(published, previous, *actual.last().unwrap(), deadline) {
            actual.push(at(RETRY_OFFSETS_MS[next]));
            previous = next;
        }
        assert_eq!(actual, [0, 100, 300, 700, 1500, 3100].map(at));
        assert_eq!(next_retry(published, 0, at(700), deadline), Some(4));
        assert_eq!(next_retry(published, 4, at(1501), at(3100)), None);
        assert_eq!(next_retry(published, 0, at(3101), deadline), None);
        assert_eq!(next_retry(published, 0, deadline, deadline), None);
    }

    struct Notice {
        notice: super::Notice<OnceLock<Instant>>,
        authority: super::PublicationAuthority,
        attempt: usize,
        confirmed: Arc<OnceLock<Instant>>,
        outcome: Arc<OnceLock<super::Action>>,
        retired: Arc<tokio::sync::Notify>,
        _slot: Arc<()>,
    }
    impl Repeat for Notice {
        type Delivery = usize;
        fn due(&self) -> Instant {
            self.notice.due(self.attempt)
        }
        fn retired(&mut self, now: Instant) -> Result<bool, DispatchError> {
            let Some(action) = self.notice.terminal(
                &self.confirmed,
                now,
                self.confirmed.get().copied(),
                &self.authority,
                || true,
            )?
            else {
                return Ok(false);
            };
            self.outcome.set(action).unwrap();
            self.retired.notify_one();
            Ok(true)
        }
        fn next_attempt(&mut self) -> Result<usize, DispatchError> {
            if self.attempt > 0 {
                assert_eq!(
                    self.notice.decide(
                        &self.confirmed,
                        super::Input::Retry,
                        Instant::now(),
                        true
                    )?,
                    super::Action::Repeat
                );
            }
            Ok(self.attempt)
        }
        fn schedule_next(&mut self, now: Instant) -> bool {
            self.notice.advance(&mut self.attempt, now, true)
        }
    }

    /// The written OPS-010 exception: the repeats end at the browser's
    /// receipt, and never pass six without one.
    #[tokio::test(start_paused = true)]
    async fn repeats_stop_at_the_browsers_receipt_and_are_bounded_without_one() {
        for confirm_after in [Some(1), Some(3), Some(6), None] {
            let (sender, incoming) = tokio::sync::mpsc::channel(1);
            let mut reader = Reader {
                ack_reader: Default::default(),
                incoming,
                pending: Vec::new(),
            };
            let confirmed = Arc::new(OnceLock::new());
            let outcome = Arc::new(OnceLock::new());
            let slot = Arc::new(());
            let published = Instant::now();
            sender
                .send(Box::new(Notice {
                    notice: super::Notice::published(
                        &confirmed,
                        published,
                        published + DELIVERY_LIFETIME,
                    ),
                    authority: super::PublicationAuthority::checking(
                        (),
                        published + DELIVERY_LIFETIME,
                        || true,
                    ),
                    attempt: 0,
                    confirmed: confirmed.clone(),
                    outcome: outcome.clone(),
                    retired: Default::default(),
                    _slot: slot.clone(),
                }))
                .await
                .unwrap();
            let (physical, stop) = (CancellationToken::new(), CancellationToken::new());
            let mut sent = Vec::new();
            // One hour without another cause sends nothing more.
            while let Ok(delivery) =
                tokio::time::timeout(Duration::from_secs(3600), reader.next(&physical, &stop)).await
            {
                sent.push(delivery.unwrap());
                if confirm_after == Some(sent.len()) {
                    confirmed.set(Instant::now()).unwrap();
                }
            }
            let terminal = if confirm_after.is_some() {
                super::Action::Acknowledged
            } else {
                super::Action::Expired
            };
            assert_eq!(outcome.get(), Some(&terminal));
            let expected = confirm_after.unwrap_or(RETRY_OFFSETS_MS.len());
            assert_eq!(sent, (0..expected).collect::<Vec<_>>());
            assert_eq!(
                Arc::strong_count(&slot),
                1,
                "the settled notice frees its slot"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn verified_receipt_wakes_a_parked_reader_after_the_sixth_send() {
        let (sender, incoming) = tokio::sync::mpsc::channel(1);
        let wake = Arc::new(tokio::sync::Notify::new());
        let retired = Arc::new(tokio::sync::Notify::new());
        let mut reader = Reader {
            ack_reader: wake.clone(),
            incoming,
            pending: vec![],
        };
        let confirmed = Arc::new(OnceLock::new());
        let outcome = Arc::new(OnceLock::new());
        let slot = Arc::new(());
        let published = Instant::now();
        sender
            .send(Box::new(Notice {
                notice: super::Notice::published(
                    &confirmed,
                    published,
                    published + DELIVERY_LIFETIME,
                ),
                authority: super::PublicationAuthority::checking(
                    (),
                    published + DELIVERY_LIFETIME,
                    || true,
                ),
                attempt: 0,
                confirmed: confirmed.clone(),
                outcome: outcome.clone(),
                retired: retired.clone(),
                _slot: slot.clone(),
            }))
            .await
            .unwrap();
        let (physical, stop) = (CancellationToken::new(), CancellationToken::new());
        for attempt in 0..RETRY_OFFSETS_MS.len() {
            assert_eq!(reader.next(&physical, &stop).await.unwrap(), attempt);
        }
        // Poll the reader first so it parks on expiry. The receipt must
        // wake that exact future with no intervening incoming publication.
        tokio::select! { biased;
            _ = reader.next(&physical, &stop) => panic!("unexpected seventh send"),
            _ = async {
                assert!(outcome.get().is_none());
                assert_eq!(Arc::strong_count(&slot), 2);
                confirmed.set(Instant::now()).unwrap();
                wake.notify_one();
                retired.notified().await;
            } => {},
            _ = tokio::time::sleep_until(published + DELIVERY_LIFETIME) => panic!("missed receipt wake"),
        }
        assert!(Instant::now() < published + DELIVERY_LIFETIME);
        assert_eq!(outcome.get(), Some(&super::Action::Acknowledged));
        assert_eq!(Arc::strong_count(&slot), 1);
    }

    #[tokio::test]
    async fn idle_delivery_observes_physical_retirement_and_server_shutdown() {
        for retire_peer in [true, false] {
            let queue = Queue::default();
            let physical = CancellationToken::new();
            let stop = CancellationToken::new();
            let receiving = queue.next(&physical, &stop);
            tokio::pin!(receiving);
            tokio::select! { biased;
                _ = &mut receiving => panic!("empty physical outbox returned a delivery"),
                _ = std::future::ready(()) => {}
            }
            if retire_peer {
                physical.cancel();
            } else {
                stop.cancel();
            }
            assert!(matches!(receiving.await, Err(DispatchError::Closed)));
        }
    }
}
