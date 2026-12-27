//! Setup metadata participates in backup freshness; it never escapes current authority.
#![allow(clippy::unwrap_used)]
use connect_connector_api::{manifest::Manifest, Descriptor};
use connect_protocol::{Operation, Outcome};
use connect_store::{Scope, Store};
#[test]
fn snapshot_detects_contact_and_manifest_drift_and_restores_current_revocation() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("state.db");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let owner = store.create_identity("owner").unwrap();
    let peer = store.create_identity("peer").unwrap();
    let until = chrono::Utc::now().timestamp() + 600;
    let owner_key = store.issue(&owner.id, Scope::operator(), until).unwrap();
    let peer_key = store.issue(&peer.id, Scope::operator(), until).unwrap();
    let pairing = match store
        .execute(
            &owner_key.id,
            &Operation::ContactPairingStart {
                request_id: "pair".into(),
                peer_identity_id: peer.id.clone(),
                expires_at: until,
            },
        )
        .unwrap()
    {
        Outcome::ContactPairing(p) => p,
        _ => panic!("pairing"),
    };
    let descriptor = Descriptor::one_way("snapshot-fixture");
    let manifest = Manifest::messaging(descriptor);
    store
        .register_connector_manifest(descriptor, &manifest)
        .unwrap();
    let saved_path = tmp.path().join("snapshot.db");
    let saved = store.backup(&saved_path).unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    // Unowned writers cannot stage drift, even with no runtime open on the
    // raw connection. Use only the registered fixture writer below.
    for mutation in [
        "UPDATE contact_pairings SET attempts=attempts+1",
        "UPDATE connector_manifests SET manifest='{}'",
    ] {
        let error = connection.execute(mutation, []).unwrap_err();
        assert!(
            error.to_string().contains("connect_store_writer_guard_v1"),
            "{error}"
        );
        assert_eq!(Store::inspect_snapshot(&path).unwrap(), saved);
    }
    // Capture a real unsuccessful attempt. It changes the private pairing
    // fact while the earlier backup retains the original challenge.
    let failed = Operation::ContactPairingComplete {
        request_id: "failed-pairing".into(),
        pairing_id: pairing.id.clone(),
        challenge: "incorrect".into(),
    };
    assert!(
        matches!(store.execute(&peer_key.id,&failed).unwrap(),Outcome::ContactPairing(p) if p.state==connect_protocol::contacts::OwnershipState::Pending)
    );
    assert_ne!(Store::inspect_snapshot(&path).unwrap().digest, saved.digest);
    assert_eq!(
        Store::migrate(&path, &saved_path, &saved).unwrap_err().code,
        "unsupported-schema"
    );
    let after_pairing = Store::inspect_snapshot(&path).unwrap();
    assert_eq!(Store::inspect_snapshot(&saved_path).unwrap(), saved);
    // A manifest is journaled by the owner, so its drift is a real command.
    let drift = Descriptor::one_way("snapshot-drift");
    store
        .register_connector_manifest(drift, &Manifest::messaging(drift))
        .unwrap();
    assert_ne!(
        Store::inspect_snapshot(&path).unwrap().digest,
        after_pairing.digest
    );
    assert_eq!(
        Store::migrate(&path, &saved_path, &saved).unwrap_err().code,
        "unsupported-schema"
    );
    assert_eq!(Store::inspect_snapshot(&saved_path).unwrap(), saved);
    let restored = Store::open_owned_for_test(&saved_path, Default::default()).unwrap();
    restored
        .register_connector_manifest(descriptor, &manifest)
        .unwrap();
    let complete = Operation::ContactPairingComplete {
        request_id: "complete".into(),
        pairing_id: pairing.id,
        challenge: pairing.challenge.unwrap(),
    };
    restored.execute(&peer_key.id, &complete).unwrap();
    let actor = restored.authenticate(&peer_key.token).unwrap();
    restored.revoke(&actor, &owner_key.id).unwrap();
    assert!(restored.execute(&peer_key.id, &complete).is_err());
}
