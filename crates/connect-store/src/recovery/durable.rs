//! The logical backup covers connect-durable's tables too, including
//! its per-period journal tables. Only reads occur here.
use super::*;

pub(super) fn extend_digest(c: &Connection, digest: &mut Sha256) -> Result<()> {
    let mut names = c.prepare(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'durable_*' ORDER BY name"
    ).map_err(|_| Error::storage())?;
    let names = names
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    for name in &names {
        // Even backup input can be untrusted. Only identifier bytes may
        // reach the quoted SQL identifier, never a fragment from the file.
        if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(Error::storage());
        }
        let mut keys = c
            .prepare("SELECT cid + 1 FROM pragma_table_info(?1) WHERE pk>0 ORDER BY pk")
            .map_err(|_| Error::storage())?;
        let positions = keys
            .query_map([name], |r| r.get::<_, u32>(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        if positions.is_empty() {
            return Err(Error::storage());
        }
        let order = positions
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
        let mut statement = c
            .prepare(&format!("SELECT * FROM \"{name}\" ORDER BY {order}"))
            .map_err(|_| Error::storage())?;
        super::digest_rows(&mut statement, digest)?;
    }
    // The highest deleted address is still reserved. Hash this watermark
    // even when no conversation with that key remains.
    let high: i64 = c
        .query_row(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='conversations'),0)",
            [],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    digest.update(high.to_be_bytes());
    verify_bindings(c)
}

/// Refuse an installation with a detached mapping before exposing an
/// accepted operation to a principal under the wrong tenant.
pub(super) fn verify_bindings(c: &Connection) -> Result<()> {
    let attached: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_schema')",
        [], |row|row.get(0)).map_err(|_|Error::storage())?;
    let mismatch = if attached {
        "SELECT EXISTS(SELECT 1 FROM main.identities AS i
         LEFT JOIN durable_tenants AS t ON t.tenant_k=i.durable_tenant_k AND t.tenant_id=i.tenant_id
         LEFT JOIN durable_principals AS p ON p.principal_k=i.durable_principal_k
             AND p.tenant_k=t.tenant_k AND p.principal_id=i.id
         WHERE (i.durable_principal_k IS NOT NULL OR i.durable_tenant_k IS NOT NULL)
             AND p.principal_k IS NULL)"
    } else {
        "SELECT EXISTS(SELECT 1 FROM main.identities WHERE durable_principal_k IS NOT NULL OR durable_tenant_k IS NOT NULL)"
    };
    if c.query_row(mismatch, [], |row| row.get::<_, bool>(0))
        .map_err(|_| Error::storage())?
    {
        return Err(Error::storage());
    }
    Ok(())
}

impl Store {
    /// Startup / recovery only. Normal operation admission carries already
    /// provisioned keys and performs no identity lookup.
    pub fn verify_durable_bindings(&self) -> Result<()> {
        let c = self.connection()?;
        verify_bindings(&c)
    }
}
