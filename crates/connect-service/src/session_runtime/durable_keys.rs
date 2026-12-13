//! Provisioning of an identity's connect-durable keys (integrator ruling 1).
//!
//! `tenant_k` and `principal_k` are assigned once, when a credential or
//! identity is created, by one connect-durable transaction (the tenant and
//! principal rows, each written at most once), and recorded on the identity
//! (connect-store migration 146). Credential admission then reads them with
//! the facts it already reads, and the runtime's credential binding carries
//! them to every switched command. Nothing here runs on a command's request
//! path; accept takes the keys from the binding and writes one row.
use connect_durable as durable;
use connect_session_runtime::binding::DurableKeys;
use connect_store::Store;

/// Why provisioning failed.
#[derive(Debug)]
pub(crate) enum ProvisionError {
    Store(connect_protocol::Error),
    Durable(durable::Error),
}

/// Assign the identity's durable keys if it has none; return the recorded
/// keys. Idempotent: a retry after a partial failure (durable rows written,
/// identity not yet updated) finds the rows by ID and records the same keys.
pub(crate) async fn provision(
    store: &Store,
    durable: &durable::Durable,
    identity_id: &str,
) -> Result<DurableKeys, ProvisionError> {
    let known = store
        .identity_durable_keys(identity_id)
        .map_err(ProvisionError::Store)?;
    if let Some((tenant, principal)) = known.keys {
        return Ok(DurableKeys { tenant, principal });
    }
    let (tenant_id, principal_id) = (known.tenant_id, identity_id.to_owned());
    let owner = durable
        .write(move |tx| {
            // Provisioning-time reads (rule P1/P2 refuse duplicates).
            let tenant = match tx.reads().tenant_by_id(&tenant_id)? {
                Some(tenant) => tenant,
                None => tx.provision_tenant(&tenant_id)?,
            };
            match tx.reads().principal_by_id(tenant, &principal_id)? {
                Some(owner) => Ok(owner),
                None => tx.provision_principal(tenant, &principal_id),
            }
        })
        .await
        .map_err(ProvisionError::Durable)?
        .value;
    let keys = DurableKeys {
        tenant: owner.tenant().get(),
        principal: owner.get(),
    };
    store
        .record_identity_durable_keys(identity_id, keys.tenant, keys.principal)
        .map_err(ProvisionError::Store)?;
    Ok(keys)
}

/// Keys of identities created outside the service (Store-direct creation,
/// as fixtures and administrative tools do), provisioned the first time
/// such an identity submits a replace, then remembered. This is the one
/// request-path provisioning: at most once per identity per process, and
/// the identity's later credentials carry the keys from admission.
#[derive(Default)]
pub(crate) struct LateKeys {
    known: std::sync::Mutex<std::collections::HashMap<String, DurableKeys>>,
}

impl LateKeys {
    /// Keys this process already provisioned late, without provisioning.
    pub(crate) fn known(&self, identity_id: &str) -> Option<DurableKeys> {
        self.known
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(identity_id)
            .copied()
    }

    pub(crate) async fn of(
        &self,
        store: &Store,
        durable: &durable::Durable,
        identity_id: &str,
    ) -> Result<DurableKeys, ProvisionError> {
        if let Some(keys) = self
            .known
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(identity_id)
        {
            return Ok(*keys);
        }
        let keys = provision(store, durable, identity_id).await?;
        self.known
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(identity_id.to_owned(), keys);
        Ok(keys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn keys_are_assigned_once_and_carried_by_the_credential_binding() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let store = Store::initialize(&path, connect_protocol::Limits::default()).unwrap();
        let durable =
            durable::Durable::open(&path, crate::session_runtime::durable_open::test_config(1))
                .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let bob = store.create_identity("bob").unwrap().id;
        let expiry = chrono::Utc::now().timestamp() + 3600;
        let issued = store
            .issue(
                &alice,
                connect_store::Scope::collaboration(vec!["*".into()]),
                expiry,
            )
            .unwrap();
        assert_eq!(
            store.credential_metadata(&issued.id).unwrap().durable_keys,
            None
        );
        let a = provision(&store, &durable, &alice).await.unwrap();
        let b = provision(&store, &durable, &bob).await.unwrap();
        assert_eq!(a.tenant, b.tenant, "one tenant row for both identities");
        assert_ne!(a.principal, b.principal);
        // Provisioning again writes nothing and answers the same keys.
        let before = durable.counters();
        assert_eq!(provision(&store, &durable, &alice).await.unwrap(), a);
        assert_eq!(durable.counters(), before);
        // Credential admission reads them with the facts it already reads.
        assert_eq!(
            store.credential_metadata(&issued.id).unwrap().durable_keys,
            Some((a.tenant, a.principal))
        );
        // Counter: different keys are refused, never overwritten.
        assert!(store
            .record_identity_durable_keys(&alice, a.tenant, a.principal + 7)
            .is_err());
        assert!(store
            .record_identity_durable_keys(&alice, a.tenant, a.principal)
            .is_ok());
    }
}

#[cfg(test)]
mod late_tests {
    use super::*;

    /// An identity created straight through the Store gets its keys the
    /// first time; the second ask is answered from memory with the same keys.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn late_keys_are_provisioned_once_and_remembered() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let store = Store::initialize(&path, connect_protocol::Limits::default()).unwrap();
        let durable = durable::Durable::open(
            &dir.path().join("durable.sqlite3"),
            crate::session_runtime::durable_open::test_config(1),
        )
        .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let late = LateKeys::default();
        assert_eq!(late.known(&alice), None);
        let first = late.of(&store, &durable, &alice).await.unwrap();
        assert_eq!(late.known(&alice), Some(first));
        assert_eq!(late.of(&store, &durable, &alice).await.unwrap(), first);
        assert_eq!(
            store.identity_durable_keys(&alice).unwrap().keys,
            Some((first.tenant, first.principal))
        );
    }
}
