//! Credential to public-key associations are part of the issuing decision.
//! Every reader still checks the subject, device, clock and revocation proof.
use super::*;
use crate::operations::application::Originals;
use rusqlite::functions::FunctionFlags;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{RwLock, Weak},
};

#[derive(Default)]
pub(crate) struct Bindings(RwLock<BTreeMap<String, BTreeSet<String>>>);
impl Bindings {
    pub(crate) fn insert(&self, key: String, credential: String) -> Result<()> {
        let mut all = self.0.write().map_err(|_| Error::storage())?;
        let bindings = all.entry(key).or_default();
        if credential.is_empty() || bindings.len() >= 128 || !bindings.insert(credential) {
            return Err(Error::storage());
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn validate(&self, c: &Connection) -> Result<()> {
        self.validate_with(c, None)
    }
    pub(crate) fn validate_with(
        &self,
        c: &Connection,
        grants: Option<&crate::identity::grants::Credentials>,
    ) -> Result<()> {
        let values = self.0.read().map_err(|_| Error::storage())?;
        if values.is_empty() {
            return Ok(());
        }
        let mut check=c.prepare_cached("SELECT NOT EXISTS(
            SELECT 1 FROM json_each(?2) b WHERE NOT EXISTS(
              SELECT 1 FROM peer_signing_keys k JOIN credentials cr ON cr.identity_id=k.identity_id
              JOIN identities i ON i.id=k.identity_id AND i.tenant_id=k.tenant_id
              JOIN devices d ON d.id=k.device_id AND d.tenant_id=k.tenant_id AND d.identity_id=i.id
              WHERE k.key_id=?1 AND cr.id=b.value)
            OR EXISTS(SELECT 1 FROM main.credential_signing_keys WHERE key_id=?1 AND credential_id=b.value))")
            .map_err(|_|Error::storage())?;
        for (key, ids) in values.iter() {
            let mut parents = Vec::new();
            for id in ids {
                if let Some(grant) = grants.map(|g| g.get(id)).transpose()?.flatten() {
                    let linked:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM peer_signing_keys k JOIN devices d
                        ON d.id=k.device_id AND d.tenant_id=k.tenant_id AND d.identity_id=k.identity_id
                        WHERE k.key_id=?1 AND k.identity_id=?2 AND k.tenant_id=?3)
                        AND NOT EXISTS(SELECT 1 FROM credentials WHERE id=?4)",
                        params![key,grant.identity,grant.tenant,id],|r|r.get(0)).map_err(|_|Error::storage())?;
                    if !linked {
                        return Err(Error::storage());
                    }
                } else {
                    parents.push(id);
                }
            }
            if parents.is_empty() {
                continue;
            }
            let ok: bool = check
                .query_row(
                    params![
                        key,
                        serde_json::to_string(&parents).map_err(|_| Error::storage())?
                    ],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            if !ok {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    fn list(&self, id: &str) -> rusqlite::Result<String> {
        let by_key = self.0.read().map_err(|_| rusqlite::Error::InvalidQuery)?;
        let Some(grants) = by_key.get(id) else {
            return Ok("[]".into());
        };
        serde_json::to_string(grants).map_err(|_| rusqlite::Error::InvalidQuery)
    }
}
pub(crate) fn register(
    c: &Connection,
    owner: &Weak<crate::InstallationOwnership>,
    opening: Option<Weak<Originals>>,
) -> Result<()> {
    crate::provisioning::resources::register(c, owner, opening.clone())?;
    let grant_owner = owner.clone();
    let restoring = opening.clone();
    c.create_scalar_function(
        "connect_grant_owner_v1",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS,
        move |ctx| {
            let id: Option<String> = ctx.get(0)?;
            let Some(id) = id else {
                return Ok(None::<String>);
            };
            let current = grant_owner
                .upgrade()
                .and_then(|o| o.session_writer.get().map(|b| b.originals.clone()))
                .or_else(|| restoring.as_ref().and_then(Weak::upgrade));
            current
                .map(|o| o.credentials.get(&id))
                .transpose()
                .map_err(|_| rusqlite::Error::InvalidQuery)
                .map(|v| v.flatten().map(|g| g.identity.clone()))
        },
    )
    .map_err(|_| Error::storage())?;
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_signing_bindings_v161",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS,
        move |ctx| {
            let id = ctx.get::<String>(0)?;
            let Some(owner) = owner.upgrade() else {
                return Ok("[]".to_string());
            };
            if !owner.current() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let Some(index) = owner
                .session_writer
                .get()
                .map(|b| b.originals.clone())
                .or_else(|| opening.as_ref().and_then(Weak::upgrade))
            else {
                return Ok("[]".to_string());
            };
            crate::authority_facts::used_process_state();
            index.signing.list(&id)
        },
    )
    .map_err(|_| Error::storage())
}
pub(crate) const VIEW_SQL:&str="CREATE VIEW issued_signing_bindings AS
        SELECT credential_id,key_id FROM credential_signing_keys
        UNION ALL
        SELECT b.value,k.key_id FROM peer_signing_keys k CROSS JOIN json_each(connect_signing_bindings_v161(k.key_id)) b";
pub(crate) fn install(c: &Connection) -> Result<()> {
    c.execute_batch(VIEW_SQL).map_err(|_| Error::storage())
}

/// An unbound administration handle cannot replay a sealed grant. Look only
/// for a collision and reject it, never grant access from unverified bytes.
pub(super) fn require_unclaimed(
    c: &Connection,
    tenant: &str,
    issuer: &str,
    operation: &str,
    key: &str,
    credential: &str,
) -> Result<()> {
    let present: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='durable_journal_facts')",
            [],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if !present {
        return Ok(());
    }
    // Mutation IDs belong to the issuing principal. The same credential/key
    // association cannot be inserted again even by a different administrator.
    let occupied: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM durable_journal_facts
         WHERE subject_kind=28 AND (
           (mutation_id=?3 AND (tenant_k,actor_k)=(
              SELECT durable_tenant_k,durable_principal_k FROM identities
              WHERE tenant_id=?1 AND id=?2))
           OR (json_extract(CAST(body AS TEXT),'$.decision.binding')=?5 AND
               json_extract(CAST(body AS TEXT),'$.decision.outcome.key_id')=?4)))",
            params![tenant, issuer, operation, key, credential],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if occupied {
        return Err(Error::new(
            "authority-unavailable",
            "Installed signing grant requires its active writer",
        ));
    }
    Ok(())
}

#[test]
fn offline_signing_conflicts_follow_issuer_namespace_and_exact_binding() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        r#"CREATE TABLE identities(tenant_id,id,durable_tenant_k,durable_principal_k);
           INSERT INTO identities VALUES ('one','a',1,10),('one','b',1,11),('two','c',2,10);
           CREATE TABLE durable_journal_facts(tenant_k,actor_k,subject_kind,mutation_id,body);
           INSERT INTO durable_journal_facts VALUES (1,10,28,'op',
             CAST('{"decision":{"binding":"credential","outcome":{"key_id":"key"}}}' AS BLOB));"#,
    )
    .unwrap();

    require_unclaimed(&c, "one", "b", "op", "key", "other").unwrap();
    require_unclaimed(&c, "two", "c", "op", "other", "credential").unwrap();
    assert_eq!(
        require_unclaimed(&c, "one", "a", "op", "other", "other")
            .unwrap_err()
            .code,
        "authority-unavailable"
    );
    assert_eq!(
        require_unclaimed(&c, "one", "b", "new", "key", "credential")
            .unwrap_err()
            .code,
        "authority-unavailable"
    );
}
