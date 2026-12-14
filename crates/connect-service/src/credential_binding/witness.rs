use super::*;
use connect_store::{AuthorityWait, RuntimeCredentialWitness};

impl StoreCredentialBinding {
    /// Negative liveness only. A signed controller already has a pinned
    /// admission. HTTP captures one under a bounded, short-lived reader.
    pub(crate) async fn runtime_controller_witness(
        &self,
        store: Arc<Store>,
    ) -> Result<RuntimeCredentialWitness> {
        if let Some(pin) = &self.controller {
            return pin
                .current_in(&store)
                .then(|| pin.clone())
                .ok_or_else(Error::forbidden);
        }
        let until = self
            .principal()
            .expires_at
            .ok_or_else(Error::forbidden)?
            .timestamp();
        let actor = self.actor.clone();
        let wait = AuthorityWait::new(std::time::Duration::from_secs(2));
        let _cancel = wait.cancel_on_drop();
        let (meta, pin) = tokio::task::spawn_blocking(move || {
            store.observe_runtime_controller(&actor, until, &wait)
        })
        .await
        .map_err(|_| Error::storage())??;
        Self::check_principal(&meta, self.principal())?;
        if meta.actor.credential_id != self.credential_id
            || meta.issued_at != self.issued_at
            || meta.tenant_id != self.tenant_id
            || meta.durable_keys != self.durable_keys.map(|keys| (keys.tenant, keys.principal))
            || !pin.current()
        {
            return Err(Error::forbidden());
        }
        Ok(pin)
    }
}
