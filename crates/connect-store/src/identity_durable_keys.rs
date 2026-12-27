//! Stable numeric ownership. Installed identities carry both keys from
//! their first signed decision. Only isolated bootstrap can assign the
//! original installation columns before the runtime is mounted.
use crate::Store;
use connect_protocol::{Error, Result};
use rusqlite::params;

/// What provisioning needs to know about an identity: its tenant's text ID
/// and the keys already recorded, if any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentityDurableKeys {
    pub tenant_id: String,
    pub keys: Option<(i64, i64)>,
}

impl Store {
    /// Provisioning only: the identity's tenant and recorded durable keys.
    pub fn identity_durable_keys(&self, identity_id: &str) -> Result<IdentityDurableKeys> {
        let owner = crate::identity::directory::lookup(&*self.connection()?, identity_id)?;
        Ok(IdentityDurableKeys {
            tenant_id: owner.tenant_id,
            keys: owner.keys,
        })
    }

    /// Provisioning only: record the identity's durable keys. Recording the
    /// same keys again changes nothing; different keys are a conflict, never
    /// an overwrite (a key, once carried by a binding, is stable).
    pub fn record_identity_durable_keys(
        &self,
        identity_id: &str,
        tenant_k: i64,
        principal_k: i64,
    ) -> Result<()> {
        if tenant_k <= 0 || principal_k <= 0 {
            return Err(Error::new("invalid-request", "durable keys are positive"));
        }
        // An existing consenting identity can already have delegated children
        // when its principal is recorded during activation.
        if let Some(owner) = self.runtime_ownership.permit(&self.path)? {
            if let Some(index) = owner.identities.get() {
                if index.get(identity_id)?.keys == Some((tenant_k, principal_k)) {
                    return Ok(());
                }
                return Err(Error::new("conflict", "identity has other durable keys"));
            }
        }
        let authority = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || crate::user_delegation::write_scopes(&*self.connection()?, identity_id),
        )?;
        let c = self.connection()?;
        c.bind_available_mutation_authority(self, &authority)?;
        if let Some(index) = crate::operations::application::installed(&c) {
            if index.identities.get(identity_id)?.keys == Some((tenant_k, principal_k)) {
                return Ok(());
            }
            return Err(Error::new("conflict", "identity has other durable keys"));
        }
        let changed = c
            .execute(
                "UPDATE main.identities SET durable_tenant_k=?2,durable_principal_k=?3 WHERE id=?1 AND (durable_principal_k IS NULL OR (durable_tenant_k=?2 AND durable_principal_k=?3))",
                params![identity_id, tenant_k, principal_k],
            )
            .map_err(|_| Error::storage())?;
        if changed != 1 {
            return Err(Error::new("conflict", "identity has other durable keys"));
        }
        crate::identity::direct::Directory::refresh_subject(&c, identity_id)
    }
}

#[cfg(test)]
mod tests {
    use crate::Store;
    use connect_protocol::Limits;

    #[test]
    fn keys_are_recorded_once_and_read_with_the_credential_facts() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let known = store.identity_durable_keys(&alice).unwrap();
        assert_eq!(known.keys, None);
        store.record_identity_durable_keys(&alice, 1, 2).unwrap();
        assert_eq!(
            store.identity_durable_keys(&alice).unwrap().keys,
            Some((1, 2))
        );
        store.record_identity_durable_keys(&alice, 1, 2).unwrap();
        assert!(store.record_identity_durable_keys(&alice, 1, 3).is_err());
        assert!(store.record_identity_durable_keys(&alice, 0, 3).is_err());
        // The schema reopens at its own version.
        let path = store.path().to_owned();
        drop(store);
        let reopened = Store::open_administration(&path, Limits::default()).unwrap();
        assert_eq!(
            reopened.identity_durable_keys(&alice).unwrap().keys,
            Some((1, 2))
        );
    }
}
