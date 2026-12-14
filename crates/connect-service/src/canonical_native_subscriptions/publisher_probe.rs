//! Park one signed publisher between Core admission and Session publication.
//! The observer records the existing decision and never provides a grant.
use super::{Arc, CancellationToken, Grant, Runtime, Weak};
use connect_protocol::{Error, Result};
use connect_store::NativeMediaOrigin;
use rvoip_core::staged_streams::direct_subscriptions::DirectSubscriptionChange;
use std::sync::OnceLock;

pub(crate) type Slot = OnceLock<Weak<State>>;

#[derive(Default)]
pub(crate) struct State {
    session: String,
    publisher: String,
    offer: String,
    receiver: String,
    physical: OnceLock<String>,
    admitted: OnceLock<bool>,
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

pub(super) fn observed(host: &Runtime, grant: &Grant, admitted: bool) {
    let Some(watch) = host.publisher_probe.get().and_then(Weak::upgrade) else {
        return;
    };
    let Some(id) = watch.physical.get() else {
        return;
    };
    let Some(plan) = &grant.plan else { return };
    if grant.connection.origin.session_id() == watch.session
        && grant.connection.origin.connection_id() == watch.receiver
        && plan.changes_resources()
        && matches!(&plan.selection().routing().direct,
            Some(DirectSubscriptionChange::Subscribe(routes))
            if routes.iter().any(|r| r.source.connection.as_str() == id))
        && watch.admitted.set(admitted).is_ok()
    {
        watch.observed.cancel();
    }
}

pub struct PendingPublisherProbe(Arc<State>);
impl PendingPublisherProbe {
    pub async fn admitted(&self) -> bool {
        self.0.holding.cancelled().await;
        self.0.observed.cancelled().await;
        *self.0.admitted.get().expect("observed a decision")
    }

    pub fn release(&self) {
        self.0.release.cancel();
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
    ) -> Result<PendingPublisherProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let watch = Arc::new(State {
            session: session.into(),
            publisher: publisher.into(),
            offer: offer.into(),
            receiver: receiver.into(),
            ..Default::default()
        });
        host.publisher_probe
            .set(Arc::downgrade(&watch))
            .map_err(|_| Error::storage())?;
        Ok(PendingPublisherProbe(watch))
    }
}
