//! The only writer of `durable_tenants` and `durable_principals`.
//!
//! Tenants and principals are written by provisioning, when a tenant,
//! identity, credential or device is created: rare, never per call. Each is
//! one INSERT with a writer-assigned key; the text ID's UNIQUE index lets
//! provisioning refuse a duplicate. The shared-file operation guard resolves
//! a bound numeric owner by primary key inside the admission INSERT.
//! The runtime holds the keys in its credential binding and passes them to
//! every write, so the durable writer keeps no string-to-key map.
use crate::check::{self, storage};
use crate::keys::{Keys, PrincipalKey, TenantKey};
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension};

// A relation usable inside the shared-file INSERT. Keep both name lookups
// here, with the provisioner. No separate request-path statement or cache.
macro_rules! public_owner {
    ($key:literal) => {
        concat!(
            "(SELECT t.tenant_id, p.tenant_k, p.principal_id AS owner_id
              FROM durable_principals p JOIN durable_tenants t ON t.tenant_k=p.tenant_k
              WHERE p.principal_k=",
            $key,
            ")"
        )
    };
}
pub(crate) use public_owner;

// The independent Store writer still shares a file with this worker.
// Check its existing unique key under the INSERT lock, with no extra
// statement. Standalone worker files do not reference Store tables.
pub(crate) const STORE_DISJOINT: &str = concat!(
    "(b.mutation_id IS NULL OR (EXISTS (
        SELECT 1 FROM durable_principals p
          JOIN durable_tenants t ON t.tenant_k=p.tenant_k
          LEFT JOIN main.operations o ON o.tenant_id=t.tenant_id AND o.owner_id=p.principal_id
                                     AND o.operation_id=b.mutation_id
         WHERE p.principal_k=b.actor_k AND p.tenant_k=b.tenant_k AND o.operation_id IS NULL)
     AND (b.mutation_id NOT GLOB 'topology_*' OR ",
    crate::operations::external_movement_available!(),
    ")))"
);

// Restore numeric ownership in the same startup pass as receipt names.
pub(crate) const OWNER_DIRECTORY: &str = " UNION ALL SELECT p.tenant_k,p.principal_k,NULL,NULL,1
     FROM durable_principals p JOIN durable_tenants t ON p.tenant_k=t.tenant_k";

pub(crate) fn seed(c: &Connection, keys: &mut Keys) -> Result<()> {
    // Both installation-wide frontiers are independent PK edge seeks.
    (keys.tenant, keys.principal) = c
        .query_row(
            "SELECT coalesce((SELECT max(tenant_k) FROM durable_tenants),0),
                coalesce((SELECT max(principal_k) FROM durable_principals),0)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(storage)?;
    Ok(())
}

impl Tx<'_> {
    /// Rule P1: provision a tenant. One INSERT; a known `tenant_id` is
    /// refused with a conflict.
    pub fn provision_tenant(&mut self, id: &str) -> Result<TenantKey> {
        check::id(id, "tenant_id")?;
        let key = self.keys.tenant + 1;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_tenants(tenant_k,tenant_id) VALUES(?1,?2)")
            .map_err(storage)?
            .execute(params![key, id]);
        match inserted {
            Ok(1) => {}
            Err(error) if check::is_unique_violation(&error) => {
                return Err(Error::Conflict("tenant is already provisioned"))
            }
            _ => return Err(Error::Storage),
        }
        self.keys.tenant = key;
        self.bytes += id.len() + 8;
        Ok(TenantKey(key))
    }

    /// Rule P2: provision a principal within its tenant. One INSERT; a known
    /// `(tenant, principal_id)` is refused with a conflict.
    pub fn provision_principal(&mut self, tenant: TenantKey, id: &str) -> Result<PrincipalKey> {
        check::id(id, "principal_id")?;
        check::assigned(tenant.0, self.keys.tenant, "tenant key")?;
        let key = self.keys.principal + 1;
        let inserted = self
            .sql
            .prepare_cached(
                "INSERT INTO durable_principals(principal_k,tenant_k,principal_id) VALUES(?1,?2,?3)",
            )
            .map_err(storage)?
            .execute(params![key, tenant.0, id]);
        match inserted {
            Ok(1) => {}
            Err(error) if check::is_unique_violation(&error) => {
                return Err(Error::Conflict("principal is already provisioned"))
            }
            _ => return Err(Error::Storage),
        }
        self.keys.principal = key;
        self.live.originals.principals.insert(key, tenant.0);
        self.undo.push(crate::worker::Undo::Principal(key));
        self.bytes += id.len() + 16;
        Ok(PrincipalKey {
            key,
            tenant: tenant.0,
        })
    }

    /// Simulate restoring a mismatched provisioning directory alongside an
    /// intact journal. Never relax the admission or recovery joins themselves.
    #[cfg(feature = "fault-injection")]
    pub fn fault_misbind_principal(&mut self, owner: PrincipalKey, other: TenantKey) -> Result<()> {
        if owner.tenant == other.0
            || self.sql.execute(
                "UPDATE durable_principals SET tenant_k=?1 WHERE principal_k=?2 AND tenant_k=?3",
                params![other.0, owner.key, owner.tenant],
            ).map_err(storage)? != 1
        {
            return Err(Error::Invalid("expected test principal"));
        }
        Ok(())
    }
}

impl Reads<'_> {
    /// Provisioning and administration only, never the call path: the key
    /// of a provisioned tenant.
    pub fn tenant_by_id(&self, id: &str) -> Result<Option<TenantKey>> {
        self.sql
            .prepare_cached("SELECT tenant_k FROM durable_tenants WHERE tenant_id=?1")
            .map_err(storage)?
            .query_row([id], |r| r.get(0))
            .optional()
            .map(|k| k.map(TenantKey))
            .map_err(storage)
    }

    /// Provisioning and administration only: a principal's key.
    pub fn principal_by_id(&self, tenant: TenantKey, id: &str) -> Result<Option<PrincipalKey>> {
        self.sql
            .prepare_cached(
                "SELECT principal_k FROM durable_principals WHERE tenant_k=?1 AND principal_id=?2",
            )
            .map_err(storage)?
            .query_row(params![tenant.0, id], |r| r.get(0))
            .optional()
            .map(|k| {
                k.map(|key| PrincipalKey {
                    key,
                    tenant: tenant.0,
                })
            })
            .map_err(storage)
    }

    /// A principal's text ID, for presenting a stored key.
    pub fn principal_id(&self, principal: PrincipalKey) -> Result<Option<String>> {
        self.sql
            .prepare_cached(
                "SELECT principal_id FROM durable_principals WHERE principal_k=?1 AND tenant_k=?2",
            )
            .map_err(storage)?
            .query_row([principal.key, principal.tenant], |r| r.get(0))
            .optional()
            .map_err(storage)
    }
}

/// Current principals for a scoped membership join. Only this module names
/// the provisioning relation.
pub(crate) const PROVISIONED: &str = "(SELECT principal_k,tenant_k FROM durable_principals)";

pub(crate) const TENANT_KEYS: &str = "(SELECT tenant_k FROM durable_tenants)";
