//! The installed owner and bootstrap database enforce the same route policy.
use super::*;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait};
use rusqlite::{params, Transaction};
use std::time::Duration;

fn write(store: &Store, identities: &[&str], change: impl FnOnce(&Transaction<'_>)) {
    let scopes: Vec<_> = identities
        .iter()
        .map(|id| AuthorityScope::identity(id, AuthorityMode::Write).unwrap())
        .collect();
    let guard = store
        .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(10)))
        .unwrap();
    let mut c = store.connection_with_authority(&guard).unwrap();
    let tx = c.transaction().unwrap();
    change(&tx);
    tx.commit().unwrap();
}

fn provision(store: &Store, operator: &str, person: &str, endpoints: [&str; 4]) {
    write(store, &[operator, person], |tx| {
        for transport in endpoints {
            tx.execute(
                "INSERT INTO devices(id,identity_id,tenant_id,kind,platform)
                 SELECT ?1,id,tenant_id,'desktop','fixture' FROM identities WHERE id=?2",
                params![transport, person],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,
                    capabilities_json,route_owner_id,verification_state,verified_at,
                    verification_evidence)
                 SELECT ?1,id,tenant_id,?1,?1,?1,'[\"audio\"]',?3,'verified',1,'fixture'
                 FROM identities WHERE id=?2",
                params![transport, person, operator],
            )
            .unwrap();
        }
    });
}

#[test]
fn the_database_lists_personal_devices_of_a_revoked_operator_but_not_its_telephones() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    let operator = store.create_identity("operator").unwrap().id;
    let person = store.create_identity("person").unwrap().id;
    let endpoints = ["quic", "webtransport", "webrtc", "telephone"];
    provision(&store, &operator, &person, endpoints);
    let listed = || {
        let c = store.connection().unwrap();
        assert!(crate::operations::application::installed(&c).is_none());
        endpoints.map(|id| current_in(&c, id).unwrap().is_some())
    };
    let revoke = |identity: &str| {
        write(&store, &[identity], |tx| {
            tx.execute("UPDATE identities SET revoked=1 WHERE id=?1", [identity])
                .unwrap();
        });
    };
    assert_eq!(listed(), [true; 4]);
    revoke(&operator);
    assert_eq!(listed(), [true, true, true, false]);
    revoke(&person);
    assert_eq!(listed(), [false; 4]);
}

#[test]
fn installed_routes_recheck_both_identities_without_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    let operator = store.create_identity("operator").unwrap().id;
    let person = store.create_identity("person").unwrap().id;
    let endpoints = ["quic", "webtransport", "webrtc", "telephone"];
    provision(&store, &operator, &person, endpoints);
    let store = store.owned_for_test().unwrap();
    let mut c = store.connection().unwrap();
    let index = crate::operations::application::installed(&c).unwrap();
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    SQL.set(0);
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let listed = || endpoints.map(|id| current_in(&c, id).unwrap().is_some());
    assert_eq!(listed(), [true; 4]);
    let mut endpoint = index.resources.endpoint("quic").unwrap().unwrap();
    endpoint.device.tenant.push_str("-foreign");
    assert!(installed(&c, endpoint).unwrap().is_none());
    let mut endpoint = index.resources.endpoint("quic").unwrap().unwrap();
    endpoint.route_owner = "missing".into();
    assert!(installed(&c, endpoint).unwrap().is_none());
    index.identities.revoke_person_for_test(&operator);
    assert_eq!(listed(), [true, true, true, false]);
    index.identities.revoke_person_for_test(&person);
    assert_eq!(listed(), [false; 4]);
    c.trace(None);
    assert_eq!(SQL.get(), 0);
}
