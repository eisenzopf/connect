//! Trusted provisioning uses the same durable authority for every facade.
use crate::Service;
use connect_protocol::{provisioning::*, Error, Result};
#[cfg(test)]
mod tests;
impl Service {
    pub async fn execute_provisioning(
        &self,
        credential_id: String,
        command: ProvisioningCommand,
    ) -> Result<ProvisioningOutcome> {
        let store = self.store.clone();
        let result = tokio::task::spawn_blocking(move || {
            // A standalone administrative host uses the same append path
            // as the canonical server. Identity and keys commit together.
            Service::mount_connector_store(&store)?;
            let creating = matches!(&command, ProvisioningCommand::Identity { .. });
            let outcome = store.execute_provisioning(&credential_id, command)?;
            if creating
                && !matches!(
                    &outcome,
                    ProvisioningOutcome::Identity { revoked: false, .. }
                )
            {
                return Err(Error::forbidden());
            }
            Ok(outcome)
        })
        .await
        .map_err(|_| Error::storage())?;
        if result.is_ok() {
            self.notify_changed();
        }
        result
    }
}
