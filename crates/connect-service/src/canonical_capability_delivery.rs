//! Latest native descriptor hints retain metadata while awaiting a writer.
//! Current source/recipient readers exist only during actual bounded IO.
use crate::canonical_delivery_wait::{with_release, Delivery, Releases};
use crate::{
    canonical_media::Connection,
    canonical_runtime::{Physical, Runtime},
};
use connect_protocol::{Error, Result};
use rvoip_core::ids::ConnectionId;
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, AuthorizedEnvelope, DispatchError, HandlerDelivery},
    native_capability_delivery::{
        NativeCapabilityDeclaration, NativeCapabilityRegistration, NativeCapabilityWritePolicy,
    },
    native_lifecycle::NativeLifecycleScope,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) struct Listener {
    host: crate::back_reference::BackRef<Runtime>,
    registration: Arc<NativeCapabilityRegistration>,
    entry: Arc<Connection>,
    physical: CancellationToken,
    queue: crate::back_reference::BackRef<Queue>,
}
impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(host) = self.host.upgrade() {
            let origin = &self.entry.origin;
            host.capability_listeners.remove(
                origin.session_id(),
                origin.runtime_connection_id(),
                self,
            );
        }
    }
}

struct Source {
    declaration: Arc<NativeCapabilityDeclaration>,
    entry: Arc<Connection>,
    record: String,
}
#[derive(Clone)]
struct Queued {
    source: Arc<Source>,
    target: Arc<Listener>,
    at: Instant,
}
type Key = (String, String);
impl Queued {
    fn key(&self) -> Key {
        (
            self.source.entry.origin.runtime_connection_id().into(),
            self.target.entry.origin.runtime_connection_id().into(),
        )
    }
    fn current(&self) -> bool {
        self.source.declaration.current()
            && self.target.registration.current()
            && !self.target.physical.is_cancelled()
    }
}
struct Flight {
    queued: Queued,
    result: Arc<Mutex<Option<std::result::Result<(), DispatchError>>>>,
    watch: tokio::task::JoinHandle<()>,
}
impl Drop for Flight {
    fn drop(&mut self) {
        self.watch.abort();
    }
}
#[derive(Default)]
struct State {
    listeners: BTreeMap<String, Arc<Listener>>,
    items: BTreeMap<Key, Queued>,
    order: VecDeque<Key>,
    flight: Option<Flight>,
}
pub(crate) struct Queue {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
}
impl Default for Queue {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            changed: tokio::sync::Notify::new(),
        }
    }
}
impl Queue {
    fn enqueue(
        &self,
        store: &connect_store::Store,
        source: Arc<Source>,
        target: Arc<Listener>,
        capacity: usize,
    ) -> Result<()> {
        if !source
            .entry
            .origin
            .session_descriptor_candidate(&target.entry.origin)
        {
            return Ok(());
        }
        let mut state = self.state.lock().map_err(|_| Error::storage())?;
        // A delayed callback must still match the published Session catalog
        // before it can replace a queued declaration for the same pair.
        if !store.native_capability_is_latest(
            &source.entry.origin,
            &source.record,
            source.declaration.payload(),
        )? {
            return Ok(());
        }
        state.items.retain(|_, q| q.current());
        let keys = state.items.keys().cloned().collect::<BTreeSet<_>>();
        state.order.retain(|key| keys.contains(key));
        let queued = Queued {
            source,
            target,
            at: Instant::now(),
        };
        let key = queued.key();
        if !state.items.contains_key(&key) {
            if state.items.len() >= capacity {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Native descriptor queue is full",
                ));
            }
            state.order.push_back(key.clone());
        }
        state.items.insert(key, queued);
        drop(state);
        self.changed.notify_waiters();
        Ok(())
    }
    fn next_ready(
        self: &Arc<Self>,
        runtime: &Arc<Runtime>,
    ) -> std::result::Result<Delivery<HandlerDelivery>, DispatchError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DispatchError::StorageUnavailable)?;
        let completed = state
            .flight
            .as_ref()
            .and_then(|f| *f.result.lock().unwrap_or_else(|p| p.into_inner()));
        if let Some(result) = completed {
            let flight = state.flight.take().expect("observed flight");
            // Healthy in-flight frames finish before any queued replacement.
            // A capacity/deadline refusal may retry only if no newer queued
            // descriptor replaced it; actual admission rechecks the Store.
            if matches!(
                result,
                Err(DispatchError::Closed
                    | DispatchError::Capacity
                    | DispatchError::AuthorityUnavailable)
            ) && flight.queued.current()
                && flight.queued.at.elapsed() < Duration::from_secs(5)
            {
                let key = flight.queued.key();
                if !state.items.contains_key(&key) {
                    state.order.push_back(key.clone());
                    state.items.insert(key, flight.queued.clone());
                }
            }
        }
        let mut releases = Releases::default();
        if state.flight.is_none() {
            // Visit each current key once. A blocked pair does not delay a
            // ready pair or cause another pass around the same queue.
            for _ in 0..state.order.len() {
                let Some(key) = state.order.pop_front() else {
                    break;
                };
                let Some(queued) = state.items.remove(&key) else {
                    continue;
                };
                if !queued.current() {
                    continue;
                }
                let source_held = !queued.source.declaration.ready();
                let target_held = !queued.target.registration.ready();
                if source_held || target_held {
                    // A ready peer can retire while its counterpart is held.
                    // Always watch both retirements. Only a held initial guard
                    // can still release, so a ready token cannot spin the queue.
                    let declaration = queued.source.declaration.clone();
                    let target = queued.target.clone();
                    releases.push(async move {
                        tokio::select! {
                            _ = target.physical.cancelled() => {}
                            _ = declaration.wait_for_change(source_held) => {}
                            _ = target.registration.wait_for_change(target_held) => {}
                        }
                    });
                    state.order.push_back(key.clone());
                    state.items.insert(key, queued);
                    continue;
                }
                let policy = Arc::new(Policy {
                    runtime: Arc::downgrade(runtime).into(),
                    source: queued.source.clone(),
                    target: queued.target.clone(),
                });
                let (delivery, receipt) = match queued
                    .target
                    .registration
                    .delivery(queued.source.declaration.clone(), policy)
                {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let result = Arc::new(Mutex::new(None));
                let observed = result.clone();
                let queue = Arc::downgrade(self);
                let watch = tokio::spawn(async move {
                    let done = tokio::time::timeout(Duration::from_secs(2), receipt)
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                        .unwrap_or(Err(DispatchError::Closed));
                    *observed.lock().unwrap_or_else(|p| p.into_inner()) = Some(done);
                    if let Some(queue) = queue.upgrade() {
                        queue.changed.notify_waiters();
                    }
                });
                state.flight = Some(Flight {
                    queued,
                    result,
                    watch,
                });
                return Ok(Delivery::Ready(delivery));
            }
        }
        Ok(releases.waiting())
    }
    pub(crate) async fn next(
        self: &Arc<Self>,
        runtime: &Arc<Runtime>,
    ) -> std::result::Result<HandlerDelivery, DispatchError> {
        crate::canonical_delivery_wait::next(&self.changed, &runtime.stop, || {
            self.next_ready(runtime)
        })
        .await?
        .ok_or(DispatchError::Closed)
    }
}

impl Runtime {
    pub(crate) fn enable_capability_delivery(
        self: &Arc<Self>,
        id: &ConnectionId,
        a: &AuthorizedEnvelope,
        physical: &Physical,
    ) -> Result<()> {
        let entry = self
            .media
            .entry(id)
            .map_err(|error| crate::canonical_native::registration_error(error.into()))?;
        let registration = self
            .connection_native_adapter(id)?
            .native_capability_registration(&self.core, id, a)
            .map_err(|error| {
                tracing::debug!(
                    ?error,
                    "Native capability listener registration deferred or refused"
                );
                match error {
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::NotReady => {
                        Error::new("authority-busy", "Native capability listener is busy")
                    }
                    _ => Error::forbidden(),
                }
            })?;
        self.install_capability_delivery(id, entry, registration, physical)
    }
    pub(crate) fn refresh_capability_delivery(
        self: &Arc<Self>,
        id: &ConnectionId,
        result: &rvoip_uctp::v2::native::RefreshedNativeMedia,
        physical: &Physical,
    ) -> std::result::Result<(), DispatchError> {
        let entry = self.media.entry(id).map_err(|_| DispatchError::Authority)?;
        self.install_capability_delivery(id, entry, result.capability(&self.core)?, physical)
            .map_err(|_| DispatchError::Authority)
    }
    fn install_capability_delivery(
        self: &Arc<Self>,
        id: &ConnectionId,
        entry: Arc<Connection>,
        registration: Arc<NativeCapabilityRegistration>,
        physical: &Physical,
    ) -> Result<()> {
        if id.as_str() != entry.origin.runtime_connection_id() {
            return Err(Error::forbidden());
        }
        let listener = Arc::new(Listener {
            host: Arc::downgrade(self).into(),
            registration,
            entry,
            physical: physical.lifetime.clone(),
            queue: Arc::downgrade(&physical.capabilities).into(),
        });
        let mut state = physical
            .capabilities
            .state
            .lock()
            .map_err(|_| Error::storage())?;
        state
            .listeners
            .retain(|_, l| l.registration.current() && !l.physical.is_cancelled());
        if state.listeners.len() >= 64 && !state.listeners.contains_key(id.as_str()) {
            return Err(Error::forbidden());
        }
        state.listeners.insert(id.as_str().into(), listener.clone());
        drop(state);
        self.capability_listeners
            .install(listener.entry.origin.session_id(), id.as_str(), &listener)
            .map_err(|_| Error::storage())
    }
    pub(crate) async fn publish_capability(
        self: &Arc<Self>,
        declaration: Arc<NativeCapabilityDeclaration>,
        entry: Arc<Connection>,
        record: String,
    ) {
        let source = Arc::new(Source {
            declaration,
            entry,
            record,
        });
        let targets = {
            let Ok(listeners) = self
                .capability_listeners
                .candidates(source.entry.origin.session_id())
            else {
                return;
            };
            listeners
                .into_iter()
                .filter(|l| {
                    let a = source.declaration.scope();
                    let b = l.registration.scope();
                    a.media.connection != b.media.connection
                        && a.media.session == b.media.session
                        && a.media.wire_conversation == b.media.wire_conversation
                        && a.media.wire_session == b.media.wire_session
                })
                .collect::<Vec<_>>()
        };
        let end = Instant::now() + Duration::from_secs(1);
        let store = &self.media.store;
        let capacity = store.limits().connections * 64;
        // Each target retains only its own release registration. An already
        // queued recipient is never re-enqueued when a sibling becomes free.
        let mut pending: Vec<_> = targets
            .into_iter()
            .map(|target| {
                let source = source.clone();
                Box::pin(async move {
                    let result = with_release(store, &self.stop, &target.physical, || {
                        let Some(queue) = target.queue.upgrade() else {
                            return Ok(());
                        };
                        queue.enqueue(store, source.clone(), target.clone(), capacity)
                    })
                    .await;
                    if let Err(error) = result {
                        tracing::debug!(?error, "Native descriptor enqueue refused");
                    }
                })
            })
            .collect();
        let all = std::future::poll_fn(|cx| {
            pending.retain_mut(|call| call.as_mut().poll(cx).is_pending());
            if pending.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        if tokio::time::timeout_at(end, all).await.is_err() {
            tracing::debug!("Native descriptor enqueue reached its original deadline");
        }
    }
}

struct Policy {
    runtime: crate::back_reference::BackRef<Runtime>,
    source: Arc<Source>,
    target: Arc<Listener>,
}
fn matches(
    entry: &Connection,
    scope: &NativeLifecycleScope,
    view: &connect_store::PeerConnectionProjection,
) -> bool {
    let origin = &entry.origin;
    scope.media.connection.as_str() == origin.runtime_connection_id()
        && scope.media.session.as_str() == origin.session_id()
        && scope.media.wire_conversation.as_deref() == Some(origin.conversation_id())
        && scope.media.wire_session == origin.session_id()
        && scope.media.wire_connection == origin.connection_id()
        && scope.media.owner == entry.principal.ownership_key()
        && scope.participant.as_str() == origin.participant_id()
        && scope.membership_epoch == origin.membership_epoch()
        && scope.device.as_str() == view.device_id
        && scope.endpoint.as_str() == view.connection.endpoint_id
        && scope.identity.as_str() == view.session.actor.identity_id
        && rvoip_core::staged_streams::reliable_data::same_credential(
            &scope.principal,
            &entry.principal,
        )
        && matches!(view.connection.state.as_str(), "ready" | "active")
}
impl Policy {
    fn acquire_body<'a>(
        &'a self,
        declaration: &'a NativeCapabilityDeclaration,
        listener: &'a NativeCapabilityRegistration,
    ) -> crate::back_reference::Work<'a, std::result::Result<AuthorityLease, DispatchError>> {
        Box::pin(async move {
            if !std::ptr::eq(declaration, self.source.declaration.as_ref())
                || !std::ptr::eq(listener, self.target.registration.as_ref())
            {
                return Err(DispatchError::Authority);
            }
            let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
            let read = with_release(
                &runtime.media.store,
                &runtime.stop,
                &self.target.physical,
                || {
                    runtime.media.store.try_native_capability_delivery_read(
                        &self.target.entry.origin,
                        &self.source.entry.origin,
                        &self.source.record,
                        declaration.payload(),
                    )
                },
            )
            .await?;
            let read = Arc::new(read);
            if !read.current()
                || !matches(&self.target.entry, listener.scope(), read.target())
                || !read
                    .source()
                    .is_some_and(|v| matches(&self.source.entry, declaration.scope(), v))
            {
                return Err(DispatchError::Authority);
            }
            let remaining = (chrono::DateTime::from_timestamp(read.expires_at(), 0)
                .ok_or(DispatchError::Authority)?
                - chrono::Utc::now())
            .to_std()
            .map_err(|_| DispatchError::Authority)?;
            let current = read.clone();
            let physical = self.target.physical.clone();
            let stop = runtime.stop.clone();
            Ok(AuthorityLease::checking(
                read,
                Instant::now() + remaining.min(Duration::from_secs(1)),
                // Revocation and transport loss fence every write. A newer
                // descriptor cannot invalidate the middle of a signed frame.
                move || current.current() && !physical.is_cancelled() && !stop.is_cancelled(),
            ))
        })
    }
}
#[async_trait::async_trait]
impl NativeCapabilityWritePolicy for Policy {
    fn latest_before_write(
        &self,
        declaration: &NativeCapabilityDeclaration,
        listener: &NativeCapabilityRegistration,
    ) -> bool {
        // A newer descriptor can supersede the queued one during a joint
        // read. Require the exact published record at the write boundary.
        std::ptr::eq(declaration, self.source.declaration.as_ref())
            && std::ptr::eq(listener, self.target.registration.as_ref())
            && self
                .source
                .entry
                .origin
                .session_advertisement_current(&self.source.record, declaration.payload())
                == Some(true)
    }

    async fn acquire(
        &self,
        declaration: &NativeCapabilityDeclaration,
        listener: &NativeCapabilityRegistration,
    ) -> std::result::Result<AuthorityLease, DispatchError> {
        self.acquire_body(declaration, listener).await
    }
}
