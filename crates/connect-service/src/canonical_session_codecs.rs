//! Bounded Session-policy jobs use actual current peers, then retain only
//! historical outcome metadata. Neither a copied job nor a retry grants IO.
use crate::{
    canonical_media::{self, reconciliation::Grant, Connection},
    canonical_runtime::Runtime,
};
use async_trait::async_trait;
use connect_protocol::Error;
use connect_store::Store;
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, DispatchError},
    native_requests::{NativeRequestPolicy, NativeRequestScope},
    native_session_codecs::{NativeSessionCodecPlan, NativeSessionCodecPolicy},
    Envelope,
};
use std::sync::{Arc, Weak};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod admission;
pub(crate) mod aggregate;
mod runtime;
mod worker;
use worker::run;
pub(crate) mod origins;
pub(crate) type RequestOrigin = Arc<rvoip_uctp::v2::native_requests::NativeRequestOrigin>;
#[cfg(all(test, feature = "test-support"))]
mod current_read_tests;

fn current_codec_error(error: Error) -> DispatchError {
    tracing::debug!(target:"connect_service::canonical_session_codecs", code=%error.code,
        "Original codec attempt current admission refused");
    if matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable"
    ) {
        DispatchError::StorageUnavailable
    } else {
        DispatchError::Authority
    }
}
impl Runtime {
    /// Start the Session owner once, on the current tokio runtime, with the
    /// runtime-owned replace path routed in (re-holds from start-up recovery
    /// applied first), and point the media registry's projection at it.
    pub(crate) fn ensure_session_owner(self: &Arc<Self>) {
        let owner = self.session_owner.get_or_init(|| {
            let rehold = std::mem::take(
                &mut *self
                    .replace_rehold
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()),
            );
            let (owner, replacer) = crate::session_runtime::replace_wiring::start_owner(
                self.model,
                self.media.store.clone(),
                self.durable.clone(),
                rehold,
                self.membership_catalog.clone(),
                self.end_holds.clone(),
                crate::canonical_consultation::live::LiveConsultations::of(self),
                self.stop.child_token(),
            );
            let observer:Arc<dyn connect_store::RuntimeSessionMedia>=owner.clone();
            if let Err(error)=self.media.store.install_runtime_media(Arc::downgrade(&observer)){
                tracing::error!(target:"connect_service::membership",code=%error.code,"Failed to register Session media owner");
                self.stop.cancel();
            }
            let _ = self.replacer.set(replacer);
            if let Err(error)=self.install_consultation_owner_of_store(){
                tracing::error!(target:"connect_service::membership",code=%error.code,"Failed to register the Session's consultation decisions");
                self.stop.cancel();
            }
            if let Err(error)=crate::canonical_transitions::library::install(self){
                tracing::error!(target:"connect_service::membership",code=%error.code,"Failed to register direct replacement admission");
                self.stop.cancel();
            }
            owner
        });
        if let Some(writer) = owner.membership.get() {
            writer.delivery.prepare();
        }
        let _ = self.media.session_owner.set(Arc::downgrade(owner).into());
    }
    pub(crate) fn ensure_native_recovery_worker(self: &Arc<Self>) -> connect_protocol::Result<()> {
        if self.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| Error::new("unavailable", "Native recovery runtime is not running"))?;
        self.ensure_session_owner();
        let mut worker = self
            .native_recovery_worker
            .lock()
            .map_err(|_| Error::storage())?;
        if worker.as_ref().is_some_and(|w| !w.is_finished()) {
            return Ok(());
        }
        let runtime = Arc::downgrade(self);
        let store = self.media.store.clone();
        let stop = self.stop.child_token();
        let cursor = store.native_work_cursor()?;
        *worker = Some(handle.spawn(run(runtime.into(), store, stop, cursor)));
        Ok(())
    }
}
