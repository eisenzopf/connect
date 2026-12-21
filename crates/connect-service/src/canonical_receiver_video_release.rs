//! Bounded delivery of the installed RTP floor on the original physical WSS peer.
use rvoip_core::stream_lifecycle::ReadyMediaBinding;
use rvoip_uctp::v2::auth_dispatch::{
    AuthorityLease, DispatchError, ReceiverVideoDelivery, ReceiverVideoReleaseOrigin,
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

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
    sender: mpsc::Sender<Box<Publication>>,
    slots: Arc<Semaphore>,
    reader: Mutex<Reader>,
}

struct Reader {
    incoming: mpsc::Receiver<Box<Publication>>,
    pending: Vec<Box<Publication>>,
}

struct Slot {
    _physical: OwnedSemaphorePermit,
    _scope: Option<Box<dyn Send + Sync>>,
}
pub(crate) struct Reservation {
    slot: Mutex<Option<(mpsc::OwnedPermit<Box<Publication>>, Arc<Slot>)>>,
}

struct Publication {
    slot: Arc<Slot>,
    origin: Arc<ReceiverVideoReleaseOrigin>,
    binding: ReadyMediaBinding,
    release: Value,
    installed: AuthorityLease,
    first: Option<ReceiverVideoDelivery>,
    published: Instant,
    attempt: usize,
}

impl Publication {
    fn due(&self) -> Instant {
        self.published + Duration::from_millis(RETRY_OFFSETS_MS[self.attempt])
    }

    fn next_attempt(&mut self) -> Result<ReceiverVideoDelivery, DispatchError> {
        if !self.installed.current() || Instant::now() >= self.origin.deadline() {
            return Err(DispatchError::Authority);
        }
        let delivery = match self.first.take() {
            Some(first) => Ok(first),
            // Fresh signed envelope ID, same original scope, floor and installed authority.
            None => self.origin.delivery(
                &self.binding,
                self.release.clone(),
                self.installed.retained(),
            ),
        }?;
        Ok(delivery.retaining_publication_slot(self.slot.clone()))
    }

    fn schedule_next(&mut self, now: Instant) -> bool {
        let deadline = self
            .origin
            .deadline()
            .min(self.installed.deadline().unwrap_or(self.origin.deadline()));
        if let Some(attempt) = next_retry(self.published, self.attempt, now, deadline) {
            self.attempt = attempt;
            return true;
        }
        false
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
        installed: AuthorityLease,
        published: Instant,
    ) -> Result<(), DispatchError> {
        let first = origin.delivery(&binding, release.clone(), installed.retained())?;
        let (permit, slot) = self
            .slot
            .try_lock()
            .map_err(|_| DispatchError::Closed)?
            .take()
            .ok_or(DispatchError::Closed)?;
        permit.send(Box::new(Publication {
            slot,
            origin,
            binding,
            release,
            installed,
            first: Some(first),
            published,
            attempt: 0,
        }));
        Ok(())
    }
}

impl Default for Queue {
    fn default() -> Self {
        let (sender, incoming) = mpsc::channel(CAPACITY);
        Self {
            sender,
            slots: Arc::new(Semaphore::new(CAPACITY)),
            reader: Mutex::new(Reader {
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
        let mut reader = self.reader.lock().await;
        loop {
            if physical.is_cancelled() || stop.is_cancelled() {
                return Err(DispatchError::Closed);
            }
            while let Ok(publication) = reader.incoming.try_recv() {
                reader.pending.push(publication);
            }
            let earliest = reader
                .pending
                .iter()
                .enumerate()
                .min_by_key(|(_, entry)| entry.due())
                .map(|(index, entry)| (index, entry.due()));
            let now = Instant::now();
            if let Some((index, due)) = earliest {
                if due <= now {
                    let mut publication = reader.pending.swap_remove(index);
                    if let Ok(delivery) = publication.next_attempt() {
                        if publication.schedule_next(now) {
                            reader.pending.push(publication);
                        }
                        return Ok(delivery);
                    }
                    continue;
                }
            }
            tokio::select! { biased;
                _ = physical.cancelled() => return Err(DispatchError::Closed),
                _ = stop.cancelled() => return Err(DispatchError::Closed),
                entry = reader.incoming.recv() => reader.pending.push(entry.ok_or(DispatchError::Closed)?),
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
    use super::{next_retry, Queue, CAPACITY, DELIVERY_LIFETIME, RETRY_OFFSETS_MS};
    use rvoip_uctp::v2::auth_dispatch::DispatchError;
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
