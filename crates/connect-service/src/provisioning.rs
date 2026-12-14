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
        let writer = self.canonical_runtime.get().map(|r| r.durable.clone());
        let result = tokio::task::spawn_blocking(move || {
            // Keep both steps on this worker if the client disconnects. A retry
            // of the original creation repairs any missing binding after a crash.
            let creating = matches!(&command, ProvisioningCommand::Identity { .. });
            let outcome = store.execute_provisioning(&credential_id, command)?;
            if creating {
                let ProvisioningOutcome::Identity {
                    ref identity_id,
                    revoked: false,
                    ..
                } = outcome
                else {
                    return Err(Error::forbidden());
                };
                match writer {
                    Some(db) => {
                        tokio::runtime::Handle::current()
                            .block_on(crate::session_runtime::durable_keys::provision(
                                &store,
                                &db,
                                identity_id,
                            ))
                            .map_err(|_| Error::storage())?;
                    }
                    None => crate::provision_identity_durable_keys_offline(&store, identity_id)?,
                }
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
