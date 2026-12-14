//! Park one signed publisher between Core admission and Session publication.
//! The observer records the existing decision and never provides a grant.
use super::{Arc, CancellationToken, Grant, Runtime, Weak};
use connect_protocol::{Error, Result};
use connect_store::NativeMediaOrigin;
use rvoip_core::staged_streams::direct_subscriptions::DirectSubscriptionChange;
use std::sync::{Mutex, OnceLock};

pub(crate) type Slot = OnceLock<Weak<State>>;

#[derive(Default)]
pub(crate) struct State {
    session: String,
    publisher: String,
    offer: String,
    receiver: String,
    selector: String,
    revision: u64,
    physical: OnceLock<String>,
    admission_attempted: Mutex<bool>,
    observed: CancellationToken,
    holding: CancellationToken,
    release: CancellationToken,
}

pub(crate) fn watch(
    host: &Runtime,
    source: &NativeMediaOrigin,
    operation: &str,
) -> Option<Arc<State>> {
    let watch = host.publisher_probe.get()?.upgrade()?;
    (operation == watch.offer
        && source.session_id() == watch.session
        && source.connection_id() == watch.publisher
        && watch
            .physical
            .set(source.runtime_connection_id().into())
            .is_ok())
    .then_some(watch)
}

impl State {
    pub(crate) async fn hold(&self, host: &Runtime) {
        self.holding.cancel();
        tokio::select! {
            _ = host.stop.cancelled() => (),
            _ = self.release.cancelled() => (),
        }
    }
}

pub(super) fn observing(host: &Runtime, grant: &Grant) -> Option<Arc<State>> {
    let watch = host.publisher_probe.get()?.upgrade()?;
    let id = watch.physical.get()?;
    let plan = grant.plan.as_ref()?;
    (grant.connection.origin.session_id() == watch.session
        && grant.connection.origin.connection_id() == watch.receiver
        && grant.scope.stream_revision == watch.revision
        && grant.source.subscription().ok()?.subscription_record_id() == watch.selector
        && plan.changes_resources()
        && matches!(&plan.selection().routing().direct,
            Some(DirectSubscriptionChange::Subscribe(routes))
            if routes.iter().any(|r| r.source.connection.as_str() == id)))
    .then_some(watch)
}

impl State {
    pub(super) fn missing(&self, id: &str) {
        if self.physical.get().is_some_and(|expected| expected == id) {
            self.observed.cancel();
        }
    }

    pub(super) fn entering(&self) {
        let mut entered = self.admission_attempted.lock().unwrap();
        if !self.release.is_cancelled() {
            *entered = true;
        }
    }

    pub(super) fn reserved(&self) {
        self.observed.cancel();
    }
}

pub struct PendingPublisherProbe(Arc<State>);
impl PendingPublisherProbe {
    pub async fn observed(&self) {
        self.0.holding.cancelled().await;
        self.0.observed.cancelled().await;
    }

    pub fn release(&self) -> bool {
        let entered = self.0.admission_attempted.lock().unwrap();
        self.0.release.cancel();
        *entered
    }
}
impl Drop for PendingPublisherProbe {
    fn drop(&mut self) {
        self.release();
    }
}

impl crate::Service {
    pub fn hold_pending_publisher_for_test(
        &self,
        session: &str,
        publisher: &str,
        offer: &str,
        receiver: &str,
        selector: &str,
        revision: u64,
    ) -> Result<PendingPublisherProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let watch = Arc::new(State {
            session: session.into(),
            publisher: publisher.into(),
            offer: offer.into(),
            receiver: receiver.into(),
            selector: selector.into(),
            revision,
            ..Default::default()
        });
        host.publisher_probe
            .set(Arc::downgrade(&watch))
            .map_err(|_| Error::storage())?;
        Ok(PendingPublisherProbe(watch))
    }
}
