//! Whether the setup's client files still belong to an installation's database.
use super::{APPLICATION_CLIENTS, PEOPLE};
use anyhow::{ensure, Context, Result};
use connect_client::{application::ApplicationClientConfig, canonical::CanonicalClientConfig};
use connect_store::Store;
use std::path::Path;

/// Check the client files in `directory` against `database`. The database
/// decides who may sign in, so a credential that it no longer accepts is not an
/// error: its file is returned by name. A file of somebody else is an error.
pub(in crate::cli) fn verify(directory: &Path, database: &Path) -> Result<Vec<&'static str>> {
    let mut retired = Vec::new();
    for name in APPLICATION_CLIENTS {
        let client = application(&directory.join(name)).with_context(|| format!("Read {name}"))?;
        let accepted = match Store::inspect_file_credential(database, &client.credential) {
            Ok(metadata) => Some(metadata.actor.identity_id),
            Err(error) if error.code == "unauthorized" => {
                retired.push(name);
                None
            }
            Err(error) => return Err(error.into()),
        };
        let Some(person) = PEOPLE
            .into_iter()
            .find(|person| name.strip_suffix(".application.toml") == Some(*person))
        else {
            continue;
        };
        let signed = CanonicalClientConfig::load(&directory.join(format!("{person}.toml")))
            .with_context(|| format!("Read {person}.toml"))?;
        ensure!(
            signed.credential == client.credential
                && accepted.is_none_or(|identity| identity == signed.identity_id),
            "{person}.toml and {name} do not belong to the same person of this installation"
        );
    }
    Ok(retired)
}
/// Without the check for expiry: an expired file is reported, not refused.
fn application(path: &Path) -> Result<ApplicationClientConfig> {
    toml::from_str(&std::fs::read_to_string(path)?)
        .map_err(|_| anyhow::anyhow!("Invalid application client"))
}
