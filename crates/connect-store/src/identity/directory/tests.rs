use crate::{artifacts::bind_test_writer, now, Scope, Store};
use connect_protocol::{
    conversations::CreateRequest, provisioning::ProvisioningCommand, Operation, Outcome,
};

fn counts(s: &Store) -> (u64, u64, u64, u64, u64, u64) {
    s.connection()
        .unwrap()
        .query_row(
            "SELECT
        (SELECT count(*) FROM main.identities),
        (SELECT count(*) FROM main.credentials),
        (SELECT count(*) FROM main.durable_tenants),
        (SELECT count(*) FROM main.durable_principals),
        (SELECT count(*) FROM main.durable_journal_facts),
        (SELECT count(*) FROM main.durable_journal_deliveries)",
            [],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .unwrap()
}

#[test]
fn mounted_identity_and_first_grant_are_private_and_restart_without_sql_parents() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let s = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let writer = bind_test_writer(&s, &[]);
    let admin = s.create_identity("alice").unwrap();
    let key = s.issue(&admin.id, Scope::operator(), now() + 3600).unwrap();
    let a = s.authenticate(&key.token).unwrap();
    let bob = crate::append_budget::measure(&s, "identity create", (1, 0), || {
        s.create_identity_as(&a, "add-bob", "bob").unwrap()
    });
    let issued = s
        .issue_as(&a, &bob.id, Scope::operator(), now() + 3600)
        .unwrap();
    let check_refresh = |store: &Store| {
        let mut connection = store.connection().unwrap();
        thread_local! {static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };}
        READS.set(0);
        connection.trace(Some(|sql| {
            let sql = sql.to_ascii_lowercase();
            if sql.contains("from credentials") || sql.contains("from main.credentials") {
                READS.set(READS.get() + 1);
            }
        }));
        crate::identity::direct::Directory::refresh_subject(&connection, &bob.id).unwrap();
        connection.trace(None);
        assert_eq!(
            READS.get(),
            0,
            "a journal-born subject cannot have bootstrap credentials"
        );
    };
    check_refresh(&s);
    let keys = s.identity_durable_keys(&bob.id).unwrap().keys.unwrap();
    assert_eq!(
        s.credential_metadata(&issued.id).unwrap().durable_keys,
        Some(keys)
    );
    assert_eq!(
        s.create_identity_as(&a, "add-bob", "bob").unwrap().id,
        bob.id
    );
    assert!(s.create_identity_as(&a, "add-bob", "other").is_err());
    assert!(s.create_identity("bob").is_err());
    assert!(s
        .record_identity_durable_keys(&bob.id, keys.0, keys.1 + 1)
        .is_err());
    assert_eq!(counts(&s), (0, 0, 0, 0, 4, 0));
    // A new identity must also be usable as a Conversation creator.
    let Outcome::Conversation(room) = s
        .execute(
            &issued.id,
            &Operation::Create {
                request_id: "room".into(),
                request: CreateRequest::persistent(vec![admin.id.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("expected Conversation")
    };
    assert_eq!(room.participants.len(), 2);
    let committed = counts(&s);
    drop(s);
    drop(writer);
    let s = Store::open_owned_for_test(&path, Default::default()).unwrap();
    let _writer = bind_test_writer(&s, &[]);
    assert_eq!(counts(&s), committed);
    check_refresh(&s);
    let a = s.authenticate(&key.token).unwrap();
    assert_eq!(s.resolve(&a, "connect:bob@local").unwrap().id, bob.id);
    assert_eq!(s.identity_durable_keys(&bob.id).unwrap().keys, Some(keys));
    assert_eq!(s.authenticate(&issued.token).unwrap().identity_id, bob.id);
    s.execute_provisioning(
        &key.id,
        ProvisioningCommand::RevokeIdentity {
            operation_id: "withdraw-bob".into(),
            identity_id: bob.id,
            expected_revision: 0,
        },
    )
    .unwrap();
    assert!(s.authenticate(&issued.token).is_err());
    assert!(s.resolve(&a, "connect:bob@local").is_err());
}

/// The journal alone decides about a revocation. A second issue record for the
/// same credential, written through this Store's own Writer, is refused before
/// it is saved, so nothing of it can come back at a restart. This holds for a
/// credential from before the journal was mounted and for one it issued.
#[test]
fn a_revoked_credential_cannot_be_issued_again_before_or_after_a_restart() {
    use crate::identity::{grants, verifier, IssuedCredential};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let s = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let admin = s.create_identity("alice").unwrap();
    let issue = |s: &Store| s.issue(&admin.id, Scope::operator(), now() + 3600).unwrap();
    let imported = issue(&s);
    let writer = bind_test_writer(&s, &[]);
    let (key, mounted) = (issue(&s), issue(&s));
    let lost = [imported, mounted];

    let write_issue = |s: &Store, credential: &IssuedCredential| {
        let scope = crate::AuthorityScope::identity(&admin.id, crate::AuthorityMode::Write);
        let held = s.try_acquire_authority(&[scope.unwrap()]).unwrap();
        let mut c = s.connection_with_authority(&held).unwrap();
        let grant = grants::Issued::prepare(
            &c,
            &credential.id,
            &admin.id,
            Scope::operator(),
            now(),
            now() + 3600,
            &verifier(&credential.token),
        )
        .unwrap()
        .unwrap();
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        grants::local_issue(s, tx, grant, now() + 60)
    };
    let refused = |s: &Store| {
        let before = counts(s);
        for credential in &lost {
            assert!(write_issue(s, credential).is_err());
            assert!(s.authenticate(&credential.token).is_err());
        }
        assert_eq!(counts(s), before, "a refused record is not saved");
        assert!(s.authenticate(&key.token).is_ok());
    };
    let actor = s.authenticate(&key.token).unwrap();
    for credential in &lost {
        assert!(s.authenticate(&credential.token).is_ok());
        s.revoke(&actor, &credential.id).unwrap();
    }
    refused(&s);
    drop(s);
    drop(writer);
    let s = Store::open_owned_for_test(&path, Default::default()).unwrap();
    let _writer = bind_test_writer(&s, &[]);
    refused(&s);
    // The same write is accepted for a credential that nobody revoked.
    let fresh = IssuedCredential {
        id: "never-issued-before".into(),
        token: "fresh-token".into(),
    };
    write_issue(&s, &fresh).unwrap();
}

#[test]
fn identity_assignment_failure_releases_alias_and_never_publishes_the_proposal() {
    let dir = tempfile::tempdir().unwrap();
    let s = Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
        .unwrap();
    let _writer = bind_test_writer(&s, &[]);
    s.connection().unwrap().execute_batch("CREATE TEMP TRIGGER refuse_identity BEFORE INSERT ON main.durable_journal_facts
       WHEN NEW.subject_kind=28 AND NEW.revision=3 BEGIN SELECT RAISE(ABORT,'injected refusal'); END;").unwrap();
    assert!(s.create_identity("alice").is_err());
    assert_eq!(counts(&s), (0, 0, 0, 0, 0, 0));
    s.connection()
        .unwrap()
        .execute_batch("DROP TRIGGER temp.refuse_identity")
        .unwrap();
    let a = s.create_identity("alice").unwrap();
    assert_eq!(s.identity_durable_keys(&a.id).unwrap().keys, Some((1, 1)));
    assert_eq!(counts(&s), (0, 0, 0, 0, 1, 0));
}

#[test]
fn credentials_issued_before_assignment_bind_once_without_updating_installation_parents() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let s = Store::initialize(&path, Default::default()).unwrap();
    // Exercise adoption of a credential that predates the first assignment.
    s.session_capacity(crate::runtime_transition_journal())
        .unwrap();
    assert!(!s.has_session_journal());
    let a = s.create_identity("alice").unwrap();
    let key = s.issue(&a.id, Scope::operator(), now() + 3600).unwrap();
    assert!(s
        .credential_metadata(&key.id)
        .unwrap()
        .durable_keys
        .is_none());
    let writer = bind_test_writer(&s, &[]);
    assert_eq!(
        s.credential_metadata(&key.id).unwrap().durable_keys,
        Some((1, 1))
    );
    assert_eq!(counts(&s), (1, 1, 0, 0, 1, 0));
    assert!(s
        .connection()
        .unwrap()
        .query_row(
            "SELECT durable_principal_k IS NULL AND durable_tenant_k IS NULL
        FROM main.identities WHERE id=?1",
            [&a.id],
            |r| r.get::<_, bool>(0)
        )
        .unwrap());
    drop(s);
    drop(writer);
    let s = Store::open(&path, Default::default()).unwrap();
    let _writer = bind_test_writer(&s, &[]);
    assert_eq!(
        s.credential_metadata(&key.id).unwrap().durable_keys,
        Some((1, 1))
    );
    assert_eq!(counts(&s), (1, 1, 0, 0, 1, 0));
}

#[test]
fn standalone_self_revocation_commits_only_the_historical_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Default::default()).unwrap();
    // Historical standalone provisioning shares the real installation budget
    // but has no journal yet. A mounted revoke is a different receipt.
    store
        .session_capacity(crate::runtime_transition_journal())
        .unwrap();
    assert!(!store.has_session_journal());
    let owner = store.create_identity("self-admin").unwrap();
    let key = store
        .issue(&owner.id, Scope::operator(), now() + 3600)
        .unwrap();
    let revoke = ProvisioningCommand::RevokeIdentity {
        operation_id: "withdraw-self".into(),
        identity_id: owner.id.clone(),
        expected_revision: 0,
    };
    assert_eq!(
        store
            .execute_provisioning(&key.id, revoke.clone())
            .unwrap_err()
            .code,
        "authority-unavailable"
    );
    let outcome = store
        .import_provisioning_for_test(&key.id, revoke.clone())
        .unwrap();
    assert!(matches!(
        &outcome,
        connect_protocol::provisioning::ProvisioningOutcome::Identity {
            identity_id, revision: 1, revoked: true, ..
        } if identity_id == &owner.id
    ));
    assert!(store.authenticate(&key.token).is_err());
    drop(store);
    let store = Store::open(&path, Default::default()).unwrap();
    assert!(store.authenticate(&key.token).is_err());
    assert!(store.execute_provisioning(&key.id, revoke).is_err());
    let c = store.connection().unwrap();
    let saved: String = c
        .query_row(
            "SELECT result_json FROM operations WHERE owner_id=?1
         AND operation_id='withdraw-self' AND command_type='identity.revoke' AND state='completed'",
            [&owner.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(serde_json::to_string(&outcome).unwrap(), saved);
    // A revoked owner cannot copy a completed receipt into a new
    // operation, start work, or bind another principal or revision.
    for (state, subject, revision) in [
        ("completed", owner.id.as_str(), 0),
        ("accepted", owner.id.as_str(), 0),
        ("completed", "different-owner", 0),
        ("completed", owner.id.as_str(), 1),
    ] {
        assert!(c
            .execute(
                "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,
                command_type,intent_json,state,result_json,created_at,updated_at)
             SELECT 'wrong-record',tenant_id,owner_id,'wrong-revocation',digest,command_type,
                json_set(intent_json,'$.identity_id',?2,'$.expected_revision',?3),?1,
                CASE WHEN ?1='completed' THEN result_json END,created_at,updated_at
             FROM operations WHERE operation_id='withdraw-self'",
                rusqlite::params![state, subject, revision],
            )
            .is_err());
    }
}

#[test]
fn cold_issuer_replay_rejects_future_assignments_and_tampered_proof() {
    use crate::identity::History;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("state.sqlite3");
    let s = Store::initialize_owned_for_test(&db, Default::default()).unwrap();
    let writer = bind_test_writer(&s, &[]);
    let owner = s.create_identity("history-owner").unwrap();
    let grant = s.issue(&owner.id, Scope::operator(), now() + 3600).unwrap();
    let keys = s.identity_durable_keys(&owner.id).unwrap().keys;
    crate::identity::test_installation(&db);
    drop(s);
    drop(writer);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let (first, last): (i64, i64) = conn
        .query_row(
            "SELECT min(seq), max(seq) FROM durable_journal_facts",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert!(first < last);
    let mut history = History::default();
    assert!(history
        .before(&conn, first)
        .unwrap()
        .identities
        .get(&owner.id)
        .is_err());
    let before = history.before(&conn, last).unwrap();
    assert_eq!(before.identities.get(&owner.id).unwrap().keys, keys);
    assert!(before.credentials.get(&grant.id).unwrap().is_none());
    let after = history.before(&conn, last + 1).unwrap();
    assert_eq!(
        after.credentials.get(&grant.id).unwrap().unwrap().identity,
        owner.id
    );
    assert!(history.before(&conn, first).is_err());
    assert_eq!(conn.execute("UPDATE durable_journal_facts SET body=CAST(json_set(CAST(body AS TEXT),'$.decision.person.alias','changed') AS BLOB) WHERE seq=?1", [first]).unwrap(),1);
    assert!(History::default().before(&conn, last + 1).is_err());
}

#[test]
fn installed_identity_frontier_refuses_a_second_allocator_before_any_sql_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let writer = bind_test_writer(&store, &[]);
    let first = store.create_identity("first").unwrap();
    let (tenant, original) = store
        .identity_durable_keys(&first.id)
        .unwrap()
        .keys
        .unwrap();
    let before = counts(&store);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rejected = runtime.block_on(writer.write(move |tx| {
        let key = tx
            .reads()
            .tenant_by_id("tnt_default")?
            .expect("journal tenant");
        assert_eq!(key.get(), tenant);
        assert!(matches!(
            tx.provision_tenant("new-tenant"),
            Err(connect_durable::Error::Forbidden(_))
        ));
        tx.provision_principal(key, "crossed")
    }));
    assert!(matches!(
        rejected,
        Err(connect_durable::Error::Forbidden(_))
    ));
    assert_eq!(counts(&store), before);
    let second = store.create_identity("second").unwrap();
    let keys = store
        .identity_durable_keys(&second.id)
        .unwrap()
        .keys
        .unwrap();
    assert_eq!(keys, (tenant, original + 1));
    drop(writer);
    drop(store);
    let cold = Store::open_owned_for_test(&path, Default::default()).unwrap();
    assert_eq!(
        cold.identity_durable_keys(&second.id).unwrap().keys,
        Some(keys)
    );
}
