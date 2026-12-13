//! Protected host context for an exact registered native assistant incarnation.
use crate::{canonical_media::Connection, canonical_runtime::Runtime, Service};
use connect_protocol::{Error, Result};
use connect_store::NativeAssistantContextRead;
use rvoip_core::ids::ConnectionId;
use rvoip_core::staged_streams::MediaActivation;
use std::sync::{Arc, Weak};

/// This bounded reader owns current Store authority and checks the actual
/// adapter/activation on every use. The host must bind its exact provider IO,
/// retain the read through each poll, and separately record observed delivery.
pub struct AssistantContextRead {
    inner: NativeAssistantContextRead,
    runtime: Weak<Runtime>,
    entry: Arc<Connection>,
}
impl std::fmt::Debug for AssistantContextRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AssistantContextRead(redacted)")
    }
}
impl AssistantContextRead {
    pub fn current(&self) -> bool {
        self.inner.current() && source_current(&self.runtime, &self.entry, self.inner.target())
    }

    pub fn expires_at(&self) -> i64 {
        self.inner.expires_at()
    }
    pub fn target(&self) -> &connect_store::PeerConnectionProjection {
        self.inner.target()
    }
    pub fn context_json(&self) -> Result<&str> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        self.inner.context_json()
    }
    pub fn provider_endpoint(&self) -> Result<&serde_json::Value> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        self.inner.provider_endpoint()
    }
    pub fn audience(&self) -> &[(String, String, u64)] {
        self.inner.audience()
    }
}
impl Service {
    /// Protected initial provider selection; holds the actual native source
    /// and current endpoint policy together before any provider I/O.
    pub fn try_routed_assistant_context_read(
        &self,
        context_credential: &str,
        connection_id: &str,
        generation: u64,
        provider_endpoint: &str,
        routing: &connect_store::DiscoveryRuntime,
        reachability: connect_protocol::routing::ReachabilityPolicy,
    ) -> Result<AssistantContextRead> {
        let runtime = self
            .canonical_runtime
            .get()
            .ok_or_else(|| Error::new("not-ready", "Canonical runtime is not installed"))?;
        let entry = runtime.media.assistant_source(connection_id, generation)?;
        let inner = self.store.try_routed_native_assistant_context_read(
            &entry.origin,
            context_credential,
            provider_endpoint,
            routing,
            reachability,
        )?;
        let read = AssistantContextRead {
            inner,
            runtime: Arc::downgrade(runtime),
            entry,
        };
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
    /// Server composition only. Public Connection ID plus exact generation
    /// select a registered actual source; no Session invitee ordering is used.
    pub fn try_assistant_context_read(
        &self,
        context_credential: &str,
        connection_id: &str,
        generation: u64,
        provider_endpoint: &str,
    ) -> Result<AssistantContextRead> {
        let runtime = self
            .canonical_runtime
            .get()
            .ok_or_else(|| Error::new("not-ready", "Canonical runtime is not installed"))?;
        let entry = runtime.media.assistant_source(connection_id, generation)?;
        let inner = self.store.try_native_assistant_context_read(
            &entry.origin,
            context_credential,
            provider_endpoint,
        )?;
        let read = AssistantContextRead {
            inner,
            runtime: Arc::downgrade(runtime),
            entry,
        };
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}

fn source_current(
    runtime: &Weak<Runtime>,
    entry: &Arc<Connection>,
    target: &connect_store::PeerConnectionProjection,
) -> bool {
    let Some(runtime) = runtime.upgrade() else {
        return false;
    };
    if runtime.stop.is_cancelled()
        || !runtime.native_connection_live(&ConnectionId::from_string(
            entry.origin.runtime_connection_id().to_owned(),
        ))
    {
        return false;
    }
    entry
        .owner(target, &entry.principal, true)
        .and_then(|owner| {
            entry
                .activation()?
                .ok_or(rvoip_core::staged_streams::StreamControlError::NotReady)?
                .current(owner)
        })
        .is_ok()
}

impl Service {
    /// The assistant owner path's host, on the service's one durable writer
    /// ([`Service::durable`]). The first call runs start-up recovery.
    pub async fn assistant_host(&self) -> Result<Arc<crate::AssistantHost>> {
        self.assistant_host
            .get_or_try_init(|| async {
                let durable = self.durable()?;
                crate::session_runtime::durable_recovery::recover(&durable)
                    .await
                    .map_err(|_| Error::storage())?;
                let port: Arc<dyn crate::session_runtime::assistant_durable::AssistantDurable> =
                    durable;
                Ok(crate::AssistantHost::new(port, self.store.clone()))
            })
            .await
            .cloned()
    }
    /// Record (or find) the receipt row of an owner-path assistant request
    /// and drop the context read before any provider IO.
    pub async fn assistant_receipt(
        &self,
        operation_id: String,
        read: AssistantContextRead,
    ) -> Result<connect_store::AssistantReceiptIndex> {
        if !read.current() {
            return Err(Error::forbidden());
        }
        let store = self.store.clone();
        let delivery = format!("actx_{}", uuid::Uuid::new_v4());
        tokio::task::spawn_blocking(move || {
            store.record_assistant_receipt(&operation_id, &delivery, read.inner)
        })
        .await
        .map_err(|_| Error::storage())?
    }
    /// Bind a fresh provider reference to an owner-path receipt row before
    /// the session adopts it; `conflict` when another lane holds it.
    pub async fn assistant_reference(&self, delivery: &str, reference: &str) -> Result<()> {
        let store = self.store.clone();
        let (delivery, reference) = (delivery.to_owned(), reference.to_owned());
        tokio::task::spawn_blocking(move || store.record_assistant_reference(&delivery, &reference))
            .await
            .map_err(|_| Error::storage())?
    }
    /// Overlay connect-durable receipts on owner-path listing rows.
    pub(crate) async fn overlay_assistant_receipts(
        &self,
        page: &mut connect_protocol::ContextDeliveryPage,
    ) -> Result<()> {
        if !page
            .deliveries
            .iter()
            .any(|d| d.lifecycle.is_none() && d.provider == "vapi")
        {
            return Ok(());
        }
        let host = self.assistant_host().await?;
        for receipt in &mut page.deliveries {
            host.overlay(receipt).await?;
        }
        Ok(())
    }
}
