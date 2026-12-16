//! The signed identity fact owns numeric key allocation. A mounted service
//! only reads the Rust assignment. Offline setup holds the installation
//! lease until both the signed binding and its durable writer are settled.
use connect_durable as durable;
use connect_session_runtime::binding::DurableKeys;
use connect_store::Store;

/// Installation setup can start with an identity whose first credential
/// predates its principal. Bind any such parents before reading their keys.
pub(crate) async fn provision(
    store: &Store,
    durable: &durable::Durable,
    identity_id: &str,
) -> connect_protocol::Result<DurableKeys> {
    if let Some((tenant, principal)) = store.identity_durable_keys(identity_id)?.keys {
        return Ok(DurableKeys { tenant, principal });
    }
    store.prepare_runtime_identities(durable)?;
    let (tenant, principal) = store
        .identity_durable_keys(identity_id)?
        .keys
        .ok_or_else(connect_protocol::Error::storage)?;
    Ok(DurableKeys { tenant, principal })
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

/// Provisioning at identity creation, for code that creates identities
/// while the service runs: the running process's one durable handle.
impl crate::Service {
    pub async fn provision_identity_durable_keys(
        &self,
        identity_id: &str,
    ) -> connect_protocol::Result<()> {
        let runtime = self
            .canonical_runtime
            .get()
            .ok_or_else(connect_protocol::Error::storage)?;
        provision(&runtime.media.store, &runtime.durable, identity_id)
            .await
            .map(|_| ())
            .map_err(|_| connect_protocol::Error::storage())
    }
}

/// Provisioning at identity creation with no service running (installation
/// set-up): opens connect-durable on the Store's file for this one write.
///
/// A running server holds the installation's exclusive runtime ownership
/// (and with it the one durable writer). This holds the ownership `store`
/// opened itself, taken first and kept until the durable handle is closed,
/// so it refuses with `installation-busy` while a server, in this process
/// or another, holds the installation, and no server can start in between.
pub fn provision_identity_durable_keys_offline(
    store: &Store,
    identity_id: &str,
) -> connect_protocol::Result<()> {
    // The ephemeral bootstrap already holds the exclusive owner. Its
    // memory writer requires the same exclusive lease as the later runtime.
    let held = (!store.is_ephemeral())
        .then(|| store.hold_installation_offline())
        .transpose()?;
    let durable = super::durable_open::open_for_store(store, false).map_err(|e| {
        if e == durable::Error::Busy {
            connect_protocol::Error::new("installation-busy", "Installation already has a writer")
        } else {
            connect_protocol::Error::storage()
        }
    })?;
    // Store owns the journal transaction synchronously, so setup does
    // not need a second runtime thread or a queue round trip.
    let provisioned = store.prepare_runtime_identities(&durable).and_then(|()| {
        store
            .identity_durable_keys(identity_id)?
            .keys
            .ok_or_else(connect_protocol::Error::storage)
            .map(drop)
    });
    // The writer stops before the ownership is released.
    durable.close();
    drop(held);
    provisioned
}

#[cfg(test)]
mod offline_tests {
    /// Validator 03 finding 3: offline provisioning opens a second durable
    /// writer, so it must refuse while a server holds the installation, and
    /// hold the installation itself while it writes.
    #[test]
    fn offline_provisioning_refuses_while_a_server_holds_the_installation() {
        use connect_protocol::Limits;
        use connect_store::{InstallationOwnership, Store};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let alice = {
            let store = Store::initialize(&path, Limits::default()).unwrap();
            store.create_identity("alice").unwrap().id
        };
        // A server holds the installation (what connect-server's
        // installation binding acquires at start): a Store borrowing its
        // ownership, and one that joined it in this process, are refused.
        let server = InstallationOwnership::acquire(&path).unwrap();
        let borrowed = Store::open_with_ownership(&path, Limits::default(), &server).unwrap();
        let refused =
            super::provision_identity_durable_keys_offline(&borrowed, &alice).unwrap_err();
        assert_eq!(refused.code, "installation-busy");
        let joined = Store::open(&path, Limits::default()).unwrap();
        let refused = super::provision_identity_durable_keys_offline(&joined, &alice).unwrap_err();
        assert_eq!(refused.code, "installation-busy");
        assert_eq!(joined.identity_durable_keys(&alice).unwrap().keys, None);
        drop((borrowed, joined, server));
        // Counter: with no server, a Store that opened the installation
        // itself provisions, and keeps it: no server can start meanwhile.
        let store = Store::open(&path, Limits::default()).unwrap();
        assert_eq!(
            InstallationOwnership::acquire(&path).unwrap_err().code,
            "installation-busy"
        );
        let joined = Store::open(&path, Limits::default()).unwrap();
        let writer = store.hold_installation_offline().unwrap();
        let refused = super::provision_identity_durable_keys_offline(&joined, &alice).unwrap_err();
        assert_eq!(refused.code, "installation-busy");
        assert_eq!(joined.identity_durable_keys(&alice).unwrap().keys, None);
        drop((writer, joined));
        super::provision_identity_durable_keys_offline(&store, &alice).unwrap();
        assert!(store.identity_durable_keys(&alice).unwrap().keys.is_some());
        // Released once the Store is gone.
        drop(store);
        drop(InstallationOwnership::acquire(&path).unwrap());
    }
}
