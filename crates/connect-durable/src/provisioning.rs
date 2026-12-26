//! Numeric addresses for installation setup and the mounted journal.
//! The mounted writer receives the principal with its signed identity fact.
//! Only isolated setup uses the original provisioning relations.
use crate::check::{self, storage};
use crate::keys::{Keys, PrincipalKey, TenantKey};
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension};

// Revision three on the existing private provisioning subject binds the
// installation-wide principal (subject_k) to a tenant. A new identity and
// its numeric owner never commit separately.
#[derive(Default)]
pub(crate) struct Addresses {
    pub(crate) tenants: std::collections::HashMap<String, i64>,
    pub(crate) principals: std::collections::HashMap<(i64, String), i64>,
    names: std::collections::HashMap<i64, String>,
}
pub(crate) struct Assignment {
    pub(crate) tenant: i64,
    pub(crate) principal: i64,
    pub(crate) tenant_id: String,
    pub(crate) id: String,
}

pub(crate) fn assignment(f: &crate::session_journal::Fact) -> Result<Option<Assignment>> {
    if f.subject_kind != crate::session_journal::SUBJECT_PROVISIONING || f.revision != Some(3) {
        return Ok(None);
    }
    // Store authenticates the full decision and its matched command.
    // This worker only needs immutable numeric and public addresses.
    #[derive(serde::Deserialize)]
    struct Envelope {
        decision: Decision,
    }
    #[derive(serde::Deserialize)]
    struct Decision {
        tenant: String,
        tenant_key: i64,
        principal: i64,
        person: Person,
    }
    #[derive(serde::Deserialize)]
    struct Person {
        id: String,
        tenant_id: String,
        keys: (i64, i64),
    }
    let d = serde_json::from_slice::<Envelope>(&f.body)
        .map_err(|_| Error::Storage)?
        .decision;
    if d.tenant != d.person.tenant_id
        || d.tenant_key != f.tenant_k
        || d.principal != f.actor_k
        || d.person.keys != (f.tenant_k, f.subject_k)
        || f.subject_k <= 0
        || f.tenant_k <= 0
        || f.session_k.is_some()
        || f.conversation_k.is_some()
        || !f.deliveries.is_empty()
        || !matches!(f.phase, crate::session_journal::Phase::Immediate { .. })
    {
        return Err(Error::Invalid("crossed identity binding"));
    }
    check::id(&d.tenant, "tenant_id")?;
    check::id(&d.person.id, "principal_id")?;
    Ok(Some(Assignment {
        tenant: f.tenant_k,
        principal: f.subject_k,
        tenant_id: d.tenant,
        id: d.person.id,
    }))
}

pub(crate) fn adopt(
    keys: &mut Keys,
    originals: &mut crate::originals::Originals,
    assignment: Assignment,
) -> Result<()> {
    let Assignment {
        tenant,
        principal,
        tenant_id,
        id,
    } = assignment;
    let addresses = &mut originals.addresses;
    if originals
        .principals
        .insert(principal, tenant)
        .is_some_and(|prior| prior != tenant)
        || addresses
            .tenants
            .insert(tenant_id, tenant)
            .is_some_and(|prior| prior != tenant)
        || addresses.names.insert(principal, id.clone()).is_some()
        || addresses
            .principals
            .insert((tenant, id), principal)
            .is_some()
    {
        return Err(Error::Invalid("crossed identity binding"));
    }
    keys.tenant = keys.tenant.max(tenant);
    keys.principal = keys.principal.max(principal);
    Ok(())
}

// Only mixed-file operation guards need text addresses. Constrain both
// branches to the numeric key. The second branch seeks journal_subject,
// including its tenant prefix. It runs only for a journal-assigned principal.
macro_rules! public_owner {
    ($tenant:literal,$key:literal) => {
        concat!(
            "(SELECT t.tenant_id, p.tenant_k, p.principal_id AS owner_id
              FROM durable_principals p JOIN durable_tenants t ON t.tenant_k=p.tenant_k
              WHERE p.principal_k=",
            $key,
            " AND p.tenant_k=",
            $tenant,
            " UNION ALL ",
            crate::session_journal::assigned_owner!($tenant, $key),
            ")"
        )
    };
}
pub(crate) use public_owner;

// Private bootstrap grants itself its first address. Only a self-binding
// with a reserved internal name can lack an earlier owner. Check the name
// against both operation namespaces even for that first commit. CASE is
// lazy in SQLite. A boolean OR could evaluate json_extract on another
// subject's opaque binary evidence during the shared-file replay scan.
pub(crate) const STORE_DISJOINT: &str = concat!(
    "(b.mutation_id IS NULL OR ((CASE WHEN b.subject_kind=28 AND b.revision=3
         AND b.subject_k=b.actor_k AND b.mutation_id GLOB 'identity_binding_*'
     THEN NOT EXISTS (SELECT 1 FROM main.operations o
            WHERE o.tenant_id=json_extract(CAST(b.body AS TEXT),'$.decision.tenant')
              AND o.owner_id=json_extract(CAST(b.body AS TEXT),'$.decision.person.id')
              AND o.operation_id=b.mutation_id)
     ELSE EXISTS (SELECT 1 FROM ",
    public_owner!("b.tenant_k", "b.actor_k"),
    " k LEFT JOIN main.operations o ON o.tenant_id=k.tenant_id AND o.owner_id=k.owner_id
                                    AND o.operation_id=b.mutation_id
       WHERE o.operation_id IS NULL) END)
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
    /// Rule P1: provision a tenant during standalone setup. One INSERT; a known `tenant_id` is
    /// refused with a conflict.
    pub fn provision_tenant(&mut self, id: &str) -> Result<TenantKey> {
        if self.live.store_identities {
            return Err(Error::Forbidden("installation owns provisioning"));
        }
        check::id(id, "tenant_id")?;
        if self.live.originals.addresses.tenants.contains_key(id) {
            return Err(Error::Conflict("tenant is already provisioned"));
        }
        let key = self.keys.tenant.checked_add(1).ok_or(Error::Storage)?;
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
        self.stage_tenant(key, id);
        self.bytes += id.len() + 8;
        Ok(TenantKey(key))
    }

    /// Rule P2: provision a principal during standalone setup within its tenant. One INSERT; a known
    /// `(tenant, principal_id)` is refused with a conflict.
    pub fn provision_principal(&mut self, tenant: TenantKey, id: &str) -> Result<PrincipalKey> {
        if self.live.store_identities {
            return Err(Error::Forbidden("installation owns provisioning"));
        }
        check::id(id, "principal_id")?;
        check::assigned(tenant.0, self.keys.tenant, "tenant key")?;
        if self
            .live
            .originals
            .addresses
            .principals
            .contains_key(&(tenant.0, id.to_owned()))
        {
            return Err(Error::Conflict("principal is already provisioned"));
        }
        let key = self.keys.principal.checked_add(1).ok_or(Error::Storage)?;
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
        if let Err(e) = self.stage_principal(tenant.0, key, id) {
            return self.poison(e);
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
    /// A journaled binding is read from memory, so its address moves there.
    /// The journal itself is append-only and stays intact.
    #[cfg(feature = "fault-injection")]
    pub fn fault_misbind_principal(&mut self, owner: PrincipalKey, other: TenantKey) -> Result<()> {
        let addresses = &mut self.live.originals.addresses;
        if let Some(id) = addresses.names.get(&owner.key).cloned() {
            if owner.tenant == other.0
                || addresses.principals.remove(&(owner.tenant, id.clone())) != Some(owner.key)
            {
                return Err(Error::Invalid("expected test principal"));
            }
            addresses.principals.insert((other.0, id), owner.key);
            return Ok(());
        }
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
        if let Some(key) = self.addresses.and_then(|a| a.tenants.get(id)) {
            return Ok(Some(TenantKey(*key)));
        }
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
        if let Some(key) = self
            .addresses
            .and_then(|a| a.principals.get(&(tenant.0, id.to_owned())))
        {
            return Ok(Some(PrincipalKey {
                key: *key,
                tenant: tenant.0,
            }));
        }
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
        if let Some(a) = self.addresses {
            if let Some(id) = a.names.get(&principal.key) {
                return Ok((a.principals.get(&(principal.tenant, id.clone()))
                    == Some(&principal.key))
                .then(|| id.clone()));
            }
        }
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

/// Stream only public addresses during the one-way Store cutover.
pub(crate) fn visit_tenant_names(
    c: &Connection,
    mut visit: impl FnMut(i64, &str) -> Result<()>,
) -> Result<()> {
    let mut tenants = c
        .prepare("SELECT tenant_k,tenant_id FROM durable_tenants")
        .map_err(storage)?;
    let mut rows = tenants.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        visit(
            row.get(0).map_err(storage)?,
            &row.get::<_, String>(1).map_err(storage)?,
        )?;
    }
    Ok(())
}

pub(crate) fn visit_principal_names(
    c: &Connection,
    mut visit: impl FnMut(i64, i64, &str) -> Result<()>,
) -> Result<()> {
    let mut people = c
        .prepare("SELECT tenant_k,principal_k,principal_id FROM durable_principals")
        .map_err(storage)?;
    let mut rows = people.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        visit(
            row.get(0).map_err(storage)?,
            row.get(1).map_err(storage)?,
            &row.get::<_, String>(2).map_err(storage)?,
        )?;
    }
    Ok(())
}
