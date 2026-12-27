//! Offline administration of chat jobs that a provider definitely rejected.
use crate::{canonical::CanonicalServerConfig, installation::InstallationLock};
use anyhow::{Context, Result};
use connect_client::canonical::CanonicalClientConfig;
use connect_store::Store;
use std::path::Path;

/// Acknowledge one rejected job. It is never sent again, and a job whose outcome
/// is unknown is refused.
pub fn discard_failed(server_path: &Path, operator_path: &Path, job_id: &str) -> Result<()> {
    let server = CanonicalServerConfig::load(server_path)?;
    let operator = CanonicalClientConfig::load(operator_path)?;
    let _lock = InstallationLock::acquire(&server.database)
        .context("Stop the server before discarding a chat job")?;
    let store = Store::open(&server.database, server.limits)?;
    let service = connect_service::Service::new(std::sync::Arc::new(store));
    service.install_connector_journal()?;
    let actor = service.store.authenticate(&operator.credential)?;
    service.store.discard_failed_chat_job(&actor, job_id)?;
    Ok(())
}
