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
    // Reproduce a crash after the Store operation commits and before the
    // second writer has supplied its keys. No fixture provisions the guest.
    let ProvisioningOutcome::Identity {
        identity_id: guest, ..
    } = store
        .execute_provisioning(&key, identity("g1", "guest1"))
        .unwrap()
    else {
        panic!()
    };
    assert!(store.identity_durable_keys(&guest).unwrap().keys.is_none());
    service.install_canonical_runtime().unwrap();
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
