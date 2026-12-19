//! Production issuer and directory proofs under occupied Store custody.
use super::*;
use rusqlite::params;
use serde_json::json;

#[test]
fn signed_plan_uses_the_actual_admission_without_a_preparation_transaction() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    // The fixture recorded the guest's durable keys for its Session host.
    let keys = f.store.identity_durable_keys(&guest).unwrap().keys.unwrap();
    let request = f.native_request_for(1, 600, "plan");
    let mut proof = f.admit(&request);
    let second = f.admit(&request);
    // Caller-editable diagnostic fields must never become admission input.
    proof.metadata.actor.identity_id = "other".into();
    proof.metadata.tenant_id = "other".into();
    proof.metadata.durable_keys = Some((keys.0, keys.1 + 1));
    proof.key.device_id = "other".into();
    proof.key.public_key.clear();
    let plan = {
        let _held = f.store.connection().unwrap();
        assert!(f.store.plan_session_offer(&f.keys[0], &proof).is_err());
        let plan = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
        assert_eq!(plan.keys(), Some(keys));
        assert_eq!(plan.view().connection.endpoint_id, f.endpoints[1]);
        assert_eq!(plan.view().session.actor.identity_id, guest);
        assert_eq!(plan.recipients().len(), 4);
        assert!(plan.check_session_admission(&f.store, &second).is_err());
        plan.check_session_admission(&f.store, &proof).unwrap();
        plan
    };
    assert!(!plan.view().runtime_connection_id.is_empty());
    for table in [
        "connections",
        "connection_offers",
        "native_offer_operations",
        "native_connection_lifetimes",
    ] {
        assert_eq!(f.count(table), 0);
    }
    let until = proof.expires_at() - 1;
    proof.limit_expiry(until).unwrap();
    assert!(plan.check_session_admission(&f.store, &proof).is_err());
}

#[test]
fn capabilities_follow_commit_rollback_removal_addition_and_replacement() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(1, 600, "codec");
    let proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };
    let actor = proof.metadata.actor.clone();
    let tenant = proof.metadata.tenant_id.clone();
    let (pid, epoch) = proof.native_member().unwrap();
    let pid = pid.to_string();
    drop(proof);
    let owner = f.store.require_runtime_owner().unwrap();
    let prepare = || {
        owner
            .memberships
            .prepare_offer(&actor, &tenant, intent, &pid, epoch)
    };
    let first = prepare().unwrap();
    let change = |sql: &str, commit: bool| {
        let mut unit = f.change_fixture();
        let tx = unit.transaction().unwrap();
        assert_eq!(tx.execute(sql, params![pid, epoch]).unwrap(), 1);
        if commit {
            tx.commit().unwrap();
        } else {
            tx.rollback().unwrap();
        }
    };
    let remove="DELETE FROM session_presence_capabilities WHERE session_id='session' AND participant_id=?1 AND membership_epoch=?2";
    change(remove, false);
    assert!(first.generation.current());
    change(remove, true);
    assert!(!first.generation.current());
    assert!(prepare().is_err());
    change(
        r#"INSERT INTO session_presence_capabilities VALUES('session',?1,?2,'{"audio":["opus"]}')"#,
        true,
    );
    let restored = prepare().unwrap();
    assert_eq!(*restored.accepted, json!({"audio":["opus"]}));
    change(
        r#"UPDATE session_presence_capabilities SET capabilities_json='{"audio":["opus","pcma"]}' WHERE session_id='session' AND participant_id=?1 AND membership_epoch=?2"#,
        true,
    );
    let extended = prepare().unwrap();
    assert!(!restored.generation.current());
    assert_eq!(*extended.accepted, json!({"audio":["opus","pcma"]}));
    change(
        r#"INSERT OR REPLACE INTO session_presence_capabilities VALUES('session',?1,?2,'{"audio":["pcmu"]}')"#,
        true,
    );
    assert_eq!(*prepare().unwrap().accepted, json!({"audio":["pcmu"]}));
    assert!(!extended.generation.current());
}
