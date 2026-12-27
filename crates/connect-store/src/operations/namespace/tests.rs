use crate::{artifacts::bind_test_writer, now, Scope, Store};
use connect_protocol::Result;

// Exercise the INSERT itself. Domain-level replay checks may have already
// recognized a receipt, so they cannot prove this final guard is correct.
fn try_original(store: &Store, tenant: &str, owner: &str, id: &str) -> Result<()> {
    let mut c = store.connection()?;
    let tx = c.transaction().unwrap();
    let inserted = super::insert!(
        tx,
        "digest,command_type,state,created_at,updated_at",
        "?5,'identity.provision','completed',?6,?6",
        rusqlite::params!["opr_probe", tenant, owner, id, "0".repeat(64), now()],
    );
    tx.rollback().unwrap();
    inserted
}

#[test]
fn signed_assignment_blocks_reverse_reuse_before_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite3");
    let s = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    // No physical identity parents. The mounted operation namespace binds
    // the signed assignment to its issuer, including after a cold restart.
    let alice = s.create_identity("alice").unwrap();
    let bob = s.create_identity("bob").unwrap();
    let key = s.issue(&alice.id, Scope::operator(), now() + 3600).unwrap();
    let writer = bind_test_writer(&s, &[]);
    let actor = s.authenticate(&key.token).unwrap();
    let tenant = s.identity_durable_keys(&alice.id).unwrap().tenant_id;
    let id = "create-carol";
    let carol = s.create_identity_as(&actor, id, "carol").unwrap();
    let assert_mounted = |s: &Store| {
        assert_eq!(
            s.connection()
                .unwrap()
                .query_row("SELECT count(*) FROM main.durable_principals", [], |r| {
                    r.get::<_, u64>(0)
                })
                .unwrap(),
            0
        );
        // The original belongs to its issuer, even though the rev3
        // subject is a different principal.
        assert_eq!(
            try_original(s, &tenant, &alice.id, id).unwrap_err().code,
            "conflict"
        );
        // Even a disjoint name cannot write to the retired table.
        assert!(try_original(s, &tenant, &bob.id, id).is_err());
        assert!(try_original(s, &tenant, &alice.id, "new-operation").is_err());
        assert_eq!(
            s.connection()
                .unwrap()
                .query_row("SELECT count(*) FROM main.operations", [], |r| r
                    .get::<_, u64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            try_original(s, "other-tenant", &alice.id, "new-operation")
                .unwrap_err()
                .code,
            "conflict"
        );
    };
    assert_mounted(&s);
    let second = s.issue(&bob.id, Scope::operator(), now() + 3600).unwrap();
    let bob_actor = s.authenticate(&second.token).unwrap();
    let other = s.create_identity_as(&bob_actor, id, "from-bob").unwrap();
    assert_ne!(other.id, carol.id);
    let next = s
        .create_identity_as(&actor, "new-operation", "from-alice")
        .unwrap();
    assert_ne!(other.id, next.id);
    drop(s);
    drop(writer);

    let s = Store::open_owned_for_test(&path, Default::default()).unwrap();
    // A restart replays both scopes without opening the SQL writer again.
    assert_eq!(
        try_original(&s, &tenant, &alice.id, id).unwrap_err().code,
        "conflict"
    );
    let fresh = s.create_identity("fresh").unwrap();
    assert!(try_original(&s, &tenant, &fresh.id, id).is_err());
    let fresh_key = s.issue(&fresh.id, Scope::operator(), now() + 3600).unwrap();
    let fresh_actor = s.authenticate(&fresh_key.token).unwrap();
    assert_ne!(
        s.create_identity_as(&fresh_actor, id, "from-fresh")
            .unwrap()
            .id,
        other.id
    );
    let bob_actor = s.authenticate(&second.token).unwrap();
    assert_eq!(
        s.create_identity_as(&bob_actor, id, "from-bob").unwrap().id,
        other.id
    );
    let _writer = bind_test_writer(&s, &[]);
    assert_mounted(&s);
    let actor = s.authenticate(&key.token).unwrap();
    assert_eq!(
        s.create_identity_as(&actor, "new-operation", "from-alice")
            .unwrap()
            .id,
        next.id
    );
    assert_eq!(
        s.create_identity_as(&actor, id, "carol").unwrap().id,
        carol.id
    );
}
