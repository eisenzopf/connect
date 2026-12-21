#![allow(clippy::unwrap_used)]
use super::*;

#[test]
fn mounted_get_metadata_and_fresh_misses_issue_no_sql_and_keep_live_authority() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    let issuer = store.create_identity("alice").unwrap().id;
    let expires = crate::now() + 3600;
    let admin = store
        .issue(&issuer, crate::Scope::operator(), expires)
        .unwrap();
    let key = store
        .issue(&issuer, crate::Scope::operator(), expires)
        .unwrap();
    {
        // Keep a real imported name. New misses cannot simply disable the
        // historical lookup for an existing original.
        let guard = store
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &issuer,
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
        let mut c = store.connection_with_authority(&guard).unwrap();
        let tx = c.transaction().unwrap();
        tx.execute(
            "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,
            command_type,state,intent_json,created_at,updated_at,ledger_version)
            VALUES('prior-record','tnt_default',?1,'prior-name',?2,'session.handoff',
            'completed','{}',?3,?3,0)",
            params![issuer, "0".repeat(64), crate::now()],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let store = store.owned_for_test().unwrap();
    let wait = AuthorityWait::new(std::time::Duration::from_secs(5));
    let operator = store.authenticate(&admin.token).unwrap();
    thread_local! { static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
    // Arm the reader before routing, so the trace includes classification.
    OperationSql::snapshot(&store, None)
        .unwrap()
        .trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
    STATEMENTS.set(0);
    let mut reader = OperationSql::get_metadata(&store, &key.id, "fresh-name", &wait).unwrap();
    assert!(matches!(&reader, OperationSql::Snapshot { .. }));
    let actor = actor_from_connection(&reader, &key.id).unwrap();
    actor.require("operation.get").unwrap();
    let tenant = authority::tenant(&reader, &actor).unwrap();
    assert!(
        rows::find(&reader, &tenant, &actor.identity_id, "fresh-name")
            .unwrap()
            .is_none()
    );
    reader.trace(None);
    assert_eq!(STATEMENTS.get(), 0);
    drop(reader);

    let mut historical = OperationSql::get_metadata(&store, &key.id, "prior-name", &wait).unwrap();
    let original = rows::find(&historical, &tenant, &actor.identity_id, "prior-name")
        .unwrap()
        .unwrap();
    assert_eq!(original.record.record_id, "prior-record");
    // Selecting a lane conveys no credentials, even for a real old receipt.
    // Revoke while the caller still owns the checked-out reader.
    store.revoke(&operator, &key.id).unwrap();
    historical.trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
    assert!(actor_from_connection(&historical, &key.id).is_err());
    historical.trace(None);
    assert_eq!(STATEMENTS.get(), 0);
}
