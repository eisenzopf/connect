//! Presence lifetime for existing custodians, independent of packet permission.
use super::*;
mod projection;
fn busy() -> connect_protocol::Error {
    connect_protocol::Error::new("authority-busy", "Original lifetime snapshot is refreshing")
}
// The selected Connection may be replaced by a same-physical credential
// successor while its old factory publishes a definitive old-epoch refusal.
// No result (including an early binding error) belongs to the installed owner
// unless the exact selected Arc is still installed at the observation boundary.
fn observe_selected_entry<T, R>(
    selected: &Arc<T>,
    observe: impl FnOnce() -> connect_protocol::Result<R>,
    installed: impl FnOnce() -> Option<Arc<T>>,
) -> connect_protocol::Result<R> {
    let result = observe();
    match installed() {
        Some(current) if Arc::ptr_eq(selected, &current) => result,
        _ => Err(busy()),
    }
}
/// Control-only facts shared by credential views on one physical connection.
/// Store facts still decide whether the exact unsubmitted intent can be refused.
#[derive(Default)]
pub(crate) struct PhysicalRetirement {
    pub(crate) end: crate::canonical_native_streams::end::Mailbox,
    projection: projection::Projection,
    // Serialized with credential installation by the media registry writer.
    // This is a retirement reservation, never proof of a physical join.
    retiring_successor: AtomicBool,
    /// Same physical endpoint, including a credential successor.
    pub(crate) changed: tokio::sync::Notify,
    physical: std::sync::OnceLock<tokio_util::sync::CancellationToken>,
    durable: std::sync::OnceLock<Option<tokio_util::sync::CancellationToken>>,
    /// This device's connection left the call while its peer may live on.
    detached: std::sync::atomic::AtomicBool,
}

impl PhysicalRetirement {
    pub(super) fn can_install_credential<T>(&self, prior: &Arc<T>, live: Option<&Arc<T>>) -> bool {
        !self
            .retiring_successor
            .load(std::sync::atomic::Ordering::Acquire)
            && live.is_some_and(|installed| Arc::ptr_eq(installed, prior))
    }

    pub(super) fn reserve_successor_retirement(&self) {
        self.retiring_successor
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn before_projection(&self) -> Option<tokio_util::sync::DropGuard> {
        self.projection.reserve()
    }

    #[cfg(feature = "test-support")]
    pub(super) fn detach_wait_for_test(&self) -> tokio_util::sync::CancellationToken {
        self.projection.detach_wait_for_test()
    }

    pub(crate) async fn before_detach(&self, stop: &tokio_util::sync::CancellationToken) {
        self.projection.retire(stop).await;
    }

    pub(crate) fn bind(&self, lifetime: &tokio_util::sync::CancellationToken) {
        self.physical.get_or_init(|| lifetime.clone());
    }

    pub(crate) fn peer_ended(&self) -> bool {
        self.physical
            .get()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
    }

    fn same_ended_peer(self: &Arc<Self>, current: &Arc<Self>) -> bool {
        Arc::ptr_eq(self, current) && self.peer_ended()
    }

    pub(super) fn detach(&self) {
        self.detached
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// This device is gone for good: its connection ended, or its entry left
    /// the registry (`Policy::take_selected`). The entry leaves when the person
    /// hangs up or changes device, and also once the server has retired a device
    /// that was taken out of the call or lost its access. The loss alone is not
    /// an end, and neither is an expiry: until that retirement the entry stays
    /// and is refused. A renewed credential puts the new entry in its place.
    /// This is a fact about the device and never a grant.
    pub(super) fn ended(&self) -> bool {
        self.detached.load(std::sync::atomic::Ordering::Acquire) || self.peer_ended()
    }

    pub(crate) fn notice(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.durable
            .get_or_init(|| Some(tokio_util::sync::CancellationToken::new()))
            .clone()
    }

    pub(crate) fn committed(&self) {
        // A completed retirement with no subscriber allocates no notification.
        if let Some(waiter) = self.durable.get_or_init(|| None) {
            waiter.cancel();
        }
    }
}

impl Connection {
    pub(crate) fn registered_attachment(
        &self,
    ) -> Option<&Arc<crate::session_runtime::NativeAttachment>> {
        self.owner_attachment.get()
    }
    pub(crate) fn session_attachment(&self) -> Option<(connect_session_runtime::SlotRef, u64)> {
        self.owner_attachment.get().map(|a| a.snapshot())
    }
    pub(crate) fn lifetime_changes(
        &self,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
        self.observe_lifetime().1
    }

    /// A Session offer has its own revocation path even if no registry
    /// snapshot exists yet. Both observations precede the current read.
    pub(crate) fn observe_lifetime(
        &self,
    ) -> (
        Option<i64>,
        Option<impl std::future::Future<Output = ()> + Send + 'static>,
    ) {
        let registry = self.lifetime.snapshot().ok().and_then(|published| {
            published
                .as_ref()
                .as_ref()
                .map(connect_store::NativeConnectionLifetimeSnapshot::changes)
        });
        let signed = self.origin.session_offer_lifetime();
        let until = signed.as_ref().map(|(until, _)| until.saturating_mul(1000));
        let subscribed = signed.is_some() || registry.is_some();
        let changed = async move {
            match (signed, registry) {
                (Some((_, direct)), Some(selected)) => {
                    tokio::select! { _ = direct => {}, _ = selected => {} }
                }
                (Some((_, direct)), None) => direct.await,
                (None, Some(selected)) => selected.await,
                (None, None) => std::future::pending().await,
            }
        };
        (until, subscribed.then_some(changed))
    }

    /// First registration creates the event source. Subscribe to it before
    /// observing its generation, including when the factory finishes inline.
    /// A direct signed lifetime remains observable if registration is busy.
    pub(crate) fn custody_lifetime(
        &self,
        store: &Arc<Store>,
    ) -> (
        i64,
        Option<impl std::future::Future<Output = ()> + Send + 'static>,
    ) {
        let _ = self.prepare_lifetime_snapshot(store);
        let (signed, changed) = self.observe_lifetime();
        let until = signed.unwrap_or_else(|| {
            self.origin
                .original_lifetime_deadline()
                .saturating_mul(1000)
        });
        (until, changed)
    }

    pub(super) fn prepare_lifetime_snapshot(
        &self,
        store: &Arc<Store>,
    ) -> connect_protocol::Result<()> {
        if self.lifetime.snapshot().is_ok_and(|slot| slot.is_some()) {
            return Ok(());
        }
        let mut slot = self.lifetime.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => busy(),
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::forbidden(),
        })?;
        if slot.is_none() {
            *slot =
                Some(store.try_register_native_connection_lifetime_snapshot(self.origin.clone())?);
        }
        Ok(())
    }
    pub(crate) fn lifetime_binding(&self) -> ControlResult<ConnectionBinding> {
        self.binding
            .snapshot()
            .map_err(denied)?
            .as_ref()
            .clone()
            .ok_or(StreamControlError::NotReady)
    }
}
impl Policy {
    /// The native custodian has joined the route and released its exact
    /// negotiation. Project the device loss without releasing registry or
    /// journal custody. A later disconnect of the same registration is inert.
    pub(crate) fn project_released_peer(
        &self,
        id: &ConnectionId,
        original: &Arc<PhysicalRetirement>,
    ) {
        let entry = self
            .entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .filter(|entry| original.same_ended_peer(&entry.physical_retirement))
            .cloned();
        if let Some(entry) = entry {
            self.project_detach(&entry);
        }
    }

    /// No SQL and no IO grant. Exact current physical binding is independently
    /// retained by the original custodian; a credential successor cannot borrow
    /// a different runtime/generation or revive an expired original lifetime.
    pub(crate) fn connection_lifetime_current(
        &self,
        original: &NativeMediaOrigin,
        physical: Option<&ConnectionBinding>,
    ) -> connect_protocol::Result<bool> {
        self.check_lifetime(original, physical, original.session_offer_live())
    }

    /// A narrowed listener can stay physically connected. It cannot authorize
    /// a move, a resource offer, or the admission of a single media packet.
    pub(crate) fn connection_custody_current(
        &self,
        original: &NativeMediaOrigin,
    ) -> connect_protocol::Result<bool> {
        self.check_lifetime(original, None, original.session_offer_custody())
    }

    fn check_lifetime(
        &self,
        original: &NativeMediaOrigin,
        physical: Option<&ConnectionBinding>,
        session: Option<bool>,
    ) -> connect_protocol::Result<bool> {
        if let Some(live) = session.or_else(|| original.runtime_successor_current()) {
            let entry = self
                .entry(&ConnectionId::from_string(original.runtime_connection_id()))
                .map_err(|_| connect_protocol::Error::forbidden())?;
            if !live
                || !std::ptr::eq(original, Arc::as_ptr(&entry.origin))
                || entry.physical_retirement.peer_ended()
                || physical.is_some_and(|p| {
                    !entry
                        .lifetime_binding()
                        .is_ok_and(|b| b.same_incarnation(p))
                })
            {
                return Err(connect_protocol::Error::forbidden());
            }
            return Ok(true);
        }
        self.connection_lifetime_generation(original, physical)
            .map(|_| true)
    }
    pub(crate) fn connection_lifetime_generation(
        &self,
        original: &NativeMediaOrigin,
        physical: Option<&ConnectionBinding>,
    ) -> connect_protocol::Result<connect_store::NativeConnectionLifetimeStamp> {
        let entry = self
            .entry(&ConnectionId::from_string(original.runtime_connection_id()))
            .map_err(|_| connect_protocol::Error::forbidden())?;
        observe_selected_entry(
            &entry,
            || {
                if let Some(physical) = physical {
                    let current = entry.lifetime_binding().map_err(|_| busy())?;
                    if !current.same_incarnation(physical) {
                        return Err(connect_protocol::Error::forbidden());
                    }
                }
                let lifetime = entry
                    .lifetime
                    .snapshot()
                    .map_err(|_| connect_protocol::Error::forbidden())?;
                let Some(lifetime) = lifetime.as_ref() else {
                    entry.prepare_lifetime_snapshot(&self.store)?;
                    return Err(busy());
                };
                lifetime.observe_original_generation(original)
            },
            || {
                self.entry(&ConnectionId::from_string(original.runtime_connection_id()))
                    .ok()
            },
        )
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn projecting_a_joined_route_requires_its_own_physical_end() {
        let peer = tokio_util::sync::CancellationToken::new();
        let original = Arc::new(PhysicalRetirement::default());
        original.bind(&peer);
        let refreshed = original.clone();
        let successor = Arc::new(PhysicalRetirement::default());
        successor.bind(&peer);
        assert!(!original.same_ended_peer(&refreshed));
        peer.cancel();
        assert!(original.same_ended_peer(&refreshed));
        assert!(!original.same_ended_peer(&successor));
        assert!(!original.notice().unwrap().is_cancelled());
    }

    #[test]
    fn physical_retirement_is_latched_in_both_orders_and_scoped_to_one_transport() {
        use super::PhysicalRetirement;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let peer = CancellationToken::new();
        let original = Arc::new(PhysicalRetirement::default());
        original.bind(&peer);
        let refreshed = original.clone();
        let replacement = PhysicalRetirement::default();
        replacement.bind(&CancellationToken::new());
        let waiting = refreshed.notice().expect("registered before commit");
        assert!(!waiting.is_cancelled());
        peer.cancel();
        assert!(refreshed.peer_ended() && !replacement.peer_ended());
        assert!(
            !waiting.is_cancelled(),
            "physical EOF must not assert a durable result"
        );
        original.committed();
        assert!(waiting.is_cancelled() && refreshed.notice().unwrap().is_cancelled());
        assert!(!replacement.notice().unwrap().is_cancelled());

        let early = PhysicalRetirement::default();
        early.committed();
        assert!(
            early.notice().is_none(),
            "a late subscriber must see the prior commit"
        );
    }

    use super::*;
    use std::{sync::mpsc, thread, time::Duration};
    #[test]
    fn replaced_selected_lifetime_refusal_is_retryable_and_next_successor_is_observed() {
        let original = Arc::new(1u64);
        let successor = Arc::new(2u64);
        let published = Arc::new(Published::new(original.clone()));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let reader = published.clone();
        let worker = thread::spawn(move || {
            let selected = reader.snapshot().unwrap().as_ref().clone();
            observe_selected_entry(
                &selected,
                || {
                    entered_tx.send(()).unwrap();
                    resume_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                    Err::<bool, _>(connect_protocol::Error::forbidden())
                },
                || reader.snapshot().ok().map(|entry| entry.as_ref().clone()),
            )
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        *published.lock().unwrap() = successor.clone();
        resume_tx.send(()).unwrap();
        let old_result = worker.join().unwrap();
        assert_eq!(old_result.unwrap_err().code, "authority-busy");
        let selected = published.snapshot().unwrap().as_ref().clone();
        assert!(Arc::ptr_eq(&selected, &successor));
        assert!(observe_selected_entry(
            &selected,
            || Ok(true),
            || published
                .snapshot()
                .ok()
                .map(|entry| entry.as_ref().clone())
        )
        .unwrap());
    }
    #[test]
    fn unchanged_selected_lifetime_preserves_definitive_and_binding_refusals() {
        let selected = Arc::new(1u64);
        let refused = observe_selected_entry(
            &selected,
            || Err::<bool, _>(connect_protocol::Error::forbidden()),
            || Some(selected.clone()),
        );
        assert_eq!(refused.unwrap_err().code, "forbidden");
        let replaced = Arc::new(1u64); // Equal metadata cannot replace object identity.
        let stale_binding = observe_selected_entry(
            &selected,
            || Err::<bool, _>(connect_protocol::Error::forbidden()),
            || Some(replaced),
        );
        assert_eq!(stale_binding.unwrap_err().code, "authority-busy");
    }
}
