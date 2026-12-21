use super::*;
use connect_store::{Scope, Store};
use std::sync::Arc;

fn identity(id: &str, alias: &str) -> ProvisioningCommand {
    ProvisioningCommand::Identity {
        operation_id: id.into(),
        alias: alias.into(),
        kind: IdentityKind::External,
        display_name: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn service_creation_and_replay_supply_keys_to_the_original_guest() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let store = Arc::new(Store::initialize(&path, connect_protocol::Limits::default()).unwrap());
    let admin = store.create_identity("admin").unwrap().id;
    let until = chrono::Utc::now().timestamp() + 3600;
    let key = store.issue(&admin, Scope::operator(), until).unwrap().id;
    let service = Service::new(store.clone());
    // Provisioning without an owner cannot leave a guest or a partial key.
    let denied = store
        .execute_provisioning(&key, identity("g1", "guest1"))
        .unwrap_err();
    assert_eq!(denied.code, "authority-unavailable");
    service.install_canonical_runtime().unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: guest, ..
    } = service
        .execute_provisioning(key.clone(), identity("g1", "guest1"))
        .await
        .unwrap()
    else {
        panic!("expected the original guest")
    };
    let original_keys = store.identity_durable_keys(&guest).unwrap().keys.unwrap();
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    drop(store);
    let store = Arc::new(Store::open(&path, Default::default()).unwrap());
    let service = Service::new(store.clone());
    service.install_canonical_runtime().unwrap();
    assert_eq!(
        store.identity_durable_keys(&guest).unwrap().keys,
        Some(original_keys)
    );
    for (op, alias) in [("g1", "guest1"), ("g2", "guest2")] {
        let create = || service.execute_provisioning(key.clone(), identity(op, alias));
        let ProvisioningOutcome::Identity { identity_id, .. } = create().await.unwrap() else {
            panic!()
        };
        assert_eq!(identity_id == guest, op == "g1");
        let keys = store
            .identity_durable_keys(&identity_id)
            .unwrap()
            .keys
            .unwrap();
        let issued = store
            .issue(&identity_id, Scope::collaboration(vec!["*".into()]), until)
            .unwrap();
        assert_eq!(
            store.credential_metadata(&issued.id).unwrap().durable_keys,
            Some(keys)
        );
        let writer = &service.canonical_runtime.get().unwrap().durable;
        let before = writer.counters();
        let ProvisioningOutcome::Identity {
            identity_id: again, ..
        } = create().await.unwrap()
        else {
            panic!()
        };
        assert_eq!(again, identity_id);
        assert_eq!(before, writer.counters());
        assert!(service
            .execute_provisioning(key.clone(), identity(op, "foreign"))
            .await
            .is_err());
        assert_eq!(
            store.identity_durable_keys(&identity_id).unwrap().keys,
            Some(keys)
        );
    }
    service.drain_canonical_runtime().await.unwrap();
    store.verify_durable_bindings().unwrap();
}

#[test]
fn operator_inspection_authenticates_signed_issuance_and_honors_withdrawal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("setup.sqlite3");
    let s = Store::initialize(&path, Default::default()).unwrap();
    Service::mount_connector_store(&s).unwrap();
    let operator = s.create_identity("operator").unwrap();
    let grant = s
        .issue(
            &operator.id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let snapshot = Store::inspect_snapshot(&path).unwrap();
    let admitted = Store::inspect_file_credential(&path, &grant.token).unwrap();
    assert_eq!(admitted.actor.identity_id, operator.id);
    assert!(admitted.durable_keys.is_some());
    assert_eq!(
        Store::authorize_secret_storage_file(&path, &grant.token).unwrap(),
        admitted.installation_id
    );
    assert!(Store::authenticate_file(&path, &"0".repeat(64)).is_err());
    assert_eq!(Store::inspect_snapshot(&path).unwrap(), snapshot);
    s.revoke(&admitted.actor, &grant.id).unwrap();
    assert!(Store::authorize_recovery(&path, &grant.token).is_err());
    assert!(Store::authenticate_file(&path, &grant.token).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_discovery_sees_recovered_grants_and_refuses_withdrawn_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assistant-discovery.sqlite3");
    let (identity, grant) = {
        let store = Store::initialize(&path, Default::default()).unwrap();
        Service::mount_connector_store(&store).unwrap();
        let id = store.create_identity("assistant-host").unwrap().id;
        let grant = store
            .issue(
                &id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        (id, grant)
    };
    let start = || {
        let store = Arc::new(Store::open(&path, Default::default()).unwrap());
        Service::with_canonical_discovery(
            store,
            crate::RuntimeModel::compiled(),
            false,
            vec![],
            |mounted| -> Result<_> {
                assert!(mounted.has_session_journal());
                let actor = mounted.authenticate(&grant.token)?;
                assert!(mounted
                    .credential_metadata(&actor.credential_id)?
                    .durable_keys
                    .is_some());
                Ok((connect_store::DiscoveryRuntime::default(), actor))
            },
        )
    };
    let (service, actor) = start().unwrap();
    assert_eq!(actor.identity_id, identity);
    service.store.revoke(&actor, &grant.id).unwrap();
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    assert!(start().is_err());
}
