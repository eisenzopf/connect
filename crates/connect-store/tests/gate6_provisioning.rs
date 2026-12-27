//! Trusted backend provisioning is durable, scoped and independent of sessions.
#![allow(clippy::unwrap_used)]
use connect_durable::session_journal::SUBJECT_PROVISIONING;
use connect_protocol::{provisioning::*, Limits};
use connect_store::{provisioning_fixture::ProvisioningStep::*, Scope, Store};
use rusqlite::Connection;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

struct Fixture {
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    admin: String,
    owner: String,
}
impl Fixture {
    fn new() -> Self {
        Self::after(|_| ())
    }
    /// Record rows before the Session owner mounts, as an installation made
    /// by an earlier release holds them. Everything later goes to the owner.
    fn after(history: impl FnOnce(&Store)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        history(&store);
        Self::with_admin(dir, store.owned_for_test().unwrap())
    }
    /// The administrator and its receipts also predate the owner.
    fn imported(history: impl FnOnce(&Store, &str, &str)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        let mut f = Self::with_admin(dir, store);
        history(&f.store, &f.admin, &f.owner);
        f.store = Arc::new(
            Arc::try_unwrap(f.store)
                .unwrap_or_else(|_| panic!("fixture kept a Store"))
                .owned_for_test()
                .unwrap(),
        );
        f
    }
    fn with_admin(dir: tempfile::TempDir, store: Store) -> Self {
        let store = Arc::new(store);
        let root = store.create_identity("root").unwrap();
        let issued = store
            .issue(
                &root.id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        Self {
            _dir: dir,
            store,
            admin: issued.id,
            owner: root.id,
        }
    }
    fn identity(&self, operation: &str, alias: &str) -> String {
        match self
            .store
            .execute_provisioning(&self.admin, identity_command(operation, alias))
            .unwrap()
        {
            ProvisioningOutcome::Identity { identity_id, .. } => identity_id,
            _ => panic!("identity outcome"),
        }
    }
    fn connection(&self) -> Connection {
        Connection::open(self.store.path()).unwrap()
    }
    /// Every provisioning decision, in order, read back from its durable
    /// fact on a separate connection.
    fn decisions(&self) -> Vec<Value> {
        let c = self.connection();
        let mut q = c
            .prepare("SELECT body FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq")
            .unwrap();
        let rows = q
            .query_map([SUBJECT_PROVISIONING], |r| r.get::<_, Vec<u8>>(0))
            .unwrap();
        rows.map(|body| serde_json::from_slice::<Value>(&body.unwrap()).unwrap()["decision"].take())
            .collect()
    }
    /// Receipts of one administrator operation, in the journal and in any
    /// history that was recorded before the owner mounted.
    fn receipts(&self, operation: &str) -> u64 {
        let old: u64 = self
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM operations WHERE operation_id=?1",
                [operation],
                |r| r.get(0),
            )
            .unwrap();
        old + self
            .decisions()
            .iter()
            .filter(|d| d["id"] == operation)
            .count() as u64
    }
    /// Identities created under one alias, imported or decided.
    fn people(&self, alias: &str) -> u64 {
        let old: u64 = self
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM identities WHERE alias=?1",
                [alias],
                |r| r.get(0),
            )
            .unwrap();
        old + self
            .decisions()
            .iter()
            .filter(|d| d["kind"] == "identity.provision" && d["person"]["alias"] == alias)
            .count() as u64
    }
    /// The latest durable value of each Endpoint, by its ID.
    fn endpoints(&self) -> BTreeMap<String, Value> {
        assert_eq!(self.rows("endpoints"), 0, "endpoint outside the journal");
        self.decisions()
            .into_iter()
            .filter_map(|mut d| match d["resource"]["Endpoint"].take() {
                Value::Null => None,
                v => Some((v["id"].as_str().unwrap().to_owned(), v)),
            })
            .collect()
    }
    /// Devices named by any durable Endpoint or Device decision.
    fn devices(&self) -> BTreeSet<String> {
        assert_eq!(self.rows("devices"), 0, "device outside the journal");
        self.decisions()
            .iter()
            .flat_map(|d| {
                [
                    &d["resource"]["Endpoint"]["device"]["spec"]["id"],
                    &d["resource"]["Device"]["spec"]["id"],
                ]
                .map(|v| v.as_str().map(str::to_owned))
            })
            .flatten()
            .collect()
    }
    fn rows(&self, table: &str) -> u64 {
        self.connection()
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
}
fn identity_command(operation: &str, alias: &str) -> ProvisioningCommand {
    ProvisioningCommand::Identity {
        operation_id: operation.into(),
        alias: alias.into(),
        kind: IdentityKind::Human,
        display_name: Some("Fixture contact".into()),
    }
}
fn endpoint_command(
    operation: &str,
    owner: &str,
    device: &str,
    transport: EndpointTransport,
    address: &str,
) -> ProvisioningCommand {
    ProvisioningCommand::Endpoint {
        operation_id: operation.into(),
        identity_id: owner.into(),
        device: DeviceSpec {
            id: device.into(),
            kind: "test".into(),
            platform: "fixture".into(),
        },
        transport,
        address: address.into(),
        capabilities: vec!["audio".into(), "messaging".into()],
        secret_ref: Some("env_TEST_PROVIDER_KEY".into()),
    }
}
fn endpoint_id(outcome: ProvisioningOutcome) -> String {
    match outcome {
        ProvisioningOutcome::Endpoint { endpoint_id, .. } => endpoint_id,
        _ => panic!("endpoint"),
    }
}

#[test]
fn identity_provisioning_replays_and_conflicts_without_adopting_aliases() {
    let f = Fixture::new();
    let original = f
        .store
        .execute_provisioning(&f.admin, identity_command("create", "alice"))
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, identity_command("create", "alice"))
            .unwrap(),
        original
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, identity_command("create", "bob"))
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, identity_command("different", "alice"))
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.people("alice"), 1);
    assert_eq!(f.people("bob"), 0);
    // One receipt in total: no refused attempt left another one.
    let count = f
        .decisions()
        .iter()
        .filter(|d| d["kind"] == "identity.provision")
        .count();
    assert_eq!(count, 1);
    assert_eq!(f.receipts("create"), 1);
    assert_eq!(f.rows("operations"), 0);
}

#[test]
fn all_endpoint_kinds_require_separate_proof_and_keep_server_routes_private() {
    let f = Fixture::new();
    let alice = f.identity("alice", "alice");
    for (index, (transport, address)) in [
        (EndpointTransport::Quic, "quic://native.example:4433"),
        (
            EndpointTransport::Webtransport,
            "https://browser.example/control",
        ),
        (EndpointTransport::Webrtc, "https://rtc.example/control"),
        (EndpointTransport::Sip, "sip:alice@example.test:5060"),
        (EndpointTransport::Telephone, "+12025550101"),
        (EndpointTransport::Sms, "+12025550101"),
        (EndpointTransport::VapiVoice, "assistant_fixture"),
        (EndpointTransport::VapiChat, "assistant_fixture"),
    ]
    .into_iter()
    .enumerate()
    {
        let command = endpoint_command(
            &format!("endpoint_{index}"),
            &alice,
            &format!("device_{index}"),
            transport,
            address,
        );
        let outcome = f
            .store
            .execute_provisioning(&f.admin, command.clone())
            .unwrap();
        assert!(
            matches!(&outcome, ProvisioningOutcome::Endpoint { verification_state, revision:0,.. } if verification_state=="unverified")
        );
        let serialized = serde_json::to_string(&outcome).unwrap();
        assert!(!serialized.contains(address));
        assert!(!serialized.contains("env_TEST_PROVIDER_KEY"));
        let id = endpoint_id(outcome);
        let verified = f
            .store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("verify_{index}"),
                    endpoint_id: id.clone(),
                    expected_revision: 0,
                    evidence_ref: "proof_fixture".into(),
                },
            )
            .unwrap();
        assert!(
            matches!(verified, ProvisioningOutcome::Endpoint { verification_state,revision:1,.. } if verification_state=="verified")
        );
        let stored = &f.endpoints()[&id];
        let (owner, secret) = (&stored["route_owner"], &stored["secret_ref"]);
        assert_eq!(*owner, *f.owner);
        assert_eq!(secret, "env_TEST_PROVIDER_KEY");
        let live = f.store.endpoint_directory().unwrap().verified(&id).unwrap();
        assert_eq!(live.route_owner, f.owner);
        assert_eq!(live.secret_ref.as_deref(), Some("env_TEST_PROVIDER_KEY"));
        // Replaying creation observes the current resource instead of restoring
        // the original unverified state or reserving a second endpoint.
        assert!(matches!(
            f.store.execute_provisioning(&f.admin, command).unwrap(),
            ProvisioningOutcome::Endpoint { revision: 1, .. }
        ));
    }
    assert_eq!(f.endpoints().len(), 8);
}

#[test]
fn duplicate_claims_and_foreign_device_ownership_roll_back_atomically() {
    let f = Fixture::new();
    let alice = f.identity("alice", "alice");
    let bob = f.identity("bob", "bob");
    f.store
        .execute_provisioning(
            &f.admin,
            endpoint_command(
                "first",
                &alice,
                "device_one",
                EndpointTransport::Telephone,
                "+12025550101",
            ),
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                endpoint_command(
                    "duplicate",
                    &bob,
                    "new_device",
                    EndpointTransport::Telephone,
                    "+12025550101"
                )
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                endpoint_command(
                    "foreign",
                    &bob,
                    "device_one",
                    EndpointTransport::Telephone,
                    "+12025550102"
                )
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.devices().len(), 1);
    assert_eq!(f.endpoints().len(), 1);
}

#[test]
fn a_case_folded_address_conflict_keeps_the_owner_and_creates_no_device_or_receipt() {
    let f = Fixture::new();
    let alice = f.identity("alice", "alice");
    let bob = f.identity("bob", "bob");
    let first = endpoint_command(
        "original",
        &alice,
        "device_one",
        EndpointTransport::VapiChat,
        "Fixture_Bot",
    );
    let created = f
        .store
        .execute_provisioning(&f.admin, first.clone())
        .unwrap();
    let collision = endpoint_command(
        "collision",
        &bob,
        "other_device",
        EndpointTransport::VapiChat,
        "fixture_bot",
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, collision)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store.execute_provisioning(&f.admin, first).unwrap(),
        created
    );
    let counts = (
        f.endpoints().len(),
        f.devices().iter().filter(|d| *d == "other_device").count(),
        f.receipts("collision"),
    );
    assert_eq!(counts, (1, 0, 0));
}

#[test]
fn endpoint_revocation_is_terminal_and_stale_verification_cannot_restore_it() {
    let f = Fixture::new();
    let alice = f.identity("alice", "alice");
    let create = endpoint_command(
        "phone",
        &alice,
        "device_one",
        EndpointTransport::Telephone,
        "+12025550101",
    );
    let id = endpoint_id(
        f.store
            .execute_provisioning(&f.admin, create.clone())
            .unwrap(),
    );
    let revoke = ProvisioningCommand::RevokeEndpoint {
        operation_id: "revoke".into(),
        endpoint_id: id.clone(),
        expected_revision: 0,
    };
    let revoked = f
        .store
        .execute_provisioning(&f.admin, revoke.clone())
        .unwrap();
    assert_eq!(
        f.store.execute_provisioning(&f.admin, revoke).unwrap(),
        revoked
    );
    assert!(
        matches!(f.store.execute_provisioning(&f.admin,create).unwrap(),ProvisioningOutcome::Endpoint { verification_state,.. } if verification_state=="revoked")
    );
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "late".into(),
                    endpoint_id: id.clone(),
                    expected_revision: 1,
                    evidence_ref: "late_proof".into()
                }
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.endpoints()[&id]["secret_ref"], Value::Null);
    assert_eq!(f.endpoints()[&id]["revoked"], true);
    // An Endpoint revoked before the owner mounted is still only a row. Its
    // table refuses both changes itself.
    let dir = tempfile::tempdir().unwrap();
    let old = Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let old = Fixture::with_admin(dir, old);
    let import = |command| {
        old.store
            .import_provisioning_for_test(&old.admin, command)
            .unwrap()
    };
    let ProvisioningOutcome::Identity {
        identity_id: owner, ..
    } = import(identity_command("alice", "alice"))
    else {
        panic!("identity outcome")
    };
    let imported = endpoint_id(import(endpoint_command(
        "phone",
        &owner,
        "device_one",
        EndpointTransport::Telephone,
        "+12025550101",
    )));
    import(ProvisioningCommand::RevokeEndpoint {
        operation_id: "revoke".into(),
        endpoint_id: imported.clone(),
        expected_revision: 0,
    });
    for step in [
        RestoreRevokedEndpoint(&imported),
        RebindRevokedEndpoint(&imported),
    ] {
        let denied = old
            .store
            .apply_provisioning_fixture_for_test(&owner, step)
            .unwrap_err();
        assert_eq!(
            denied.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "{denied}"
        );
        assert!(
            denied
                .to_string()
                .contains("endpoint ownership is immutable"),
            "{denied}"
        );
    }
}

#[test]
fn identity_revocation_retires_credentials_devices_and_endpoints_and_denies_new_issue() {
    let f = Fixture::new();
    let alice = f.identity("alice", "alice");
    let issued = f
        .store
        .issue(
            &alice,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let id = endpoint_id(
        f.store
            .execute_provisioning(
                &f.admin,
                endpoint_command(
                    "phone",
                    &alice,
                    "device_one",
                    EndpointTransport::Telephone,
                    "+12025550101",
                ),
            )
            .unwrap(),
    );
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke_alice".into(),
                identity_id: alice.clone(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(f.store.authenticate(&issued.token).is_err());
    assert!(f.store.revalidate(&issued.id).is_err());
    assert!(f
        .store
        .issue(
            &alice,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600
        )
        .is_err());
    // Replaying creation answers with the current Endpoint.
    let current = f
        .store
        .execute_provisioning(
            &f.admin,
            endpoint_command(
                "phone",
                &alice,
                "device_one",
                EndpointTransport::Telephone,
                "+12025550101",
            ),
        )
        .unwrap();
    assert!(
        matches!(&current, ProvisioningOutcome::Endpoint { endpoint_id, verification_state, .. } if endpoint_id == &id && verification_state == "revoked"),
        "{current:?}"
    );
    // The Device has no reader of its own. A second revocation of its first
    // revision conflicts, which is the answer for a Device already revoked.
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::RevokeDevice {
                    operation_id: "device_again".into(),
                    device_id: "device_one".into(),
                    expected_revision: 0,
                },
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(f
        .store
        .execute_provisioning(
            &f.admin,
            endpoint_command(
                "new_phone",
                &alice,
                "new_device",
                EndpointTransport::Telephone,
                "+12025550102"
            )
        )
        .is_err());
}

#[test]
fn provisioning_rechecks_administrator_tenant_and_recipient_authority_on_replay() {
    let f = Fixture::after(|old| {
        old.apply_provisioning_fixture_for_test("id_history", OtherTenant)
            .unwrap()
    });
    let alice = f.identity("alice", "alice");
    let ordinary = f
        .store
        .issue(
            &alice,
            Scope::communications(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(
                &ordinary.id,
                identity_command("unauthorized", "private-alias")
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                endpoint_command(
                    "cross_tenant",
                    "id_other",
                    "device_other",
                    EndpointTransport::Telephone,
                    "+12025550105"
                )
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let create = identity_command("replay", "replay-contact");
    f.store
        .execute_provisioning(&f.admin, create.clone())
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .set_credential_operations_for_test(&admin, &f.owner, &f.admin, &["health".into()])
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, create)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn endpoint_provisioning_is_reusable_across_conversations_without_history_access() {
    let f = Fixture::after(|old| {
        old.apply_provisioning_fixture_for_test("id_history", EmptyConversations)
            .unwrap()
    });
    let alice = f.identity("alice", "alice");
    let endpoint = endpoint_id(
        f.store
            .execute_provisioning(
                &f.admin,
                endpoint_command(
                    "phone",
                    &alice,
                    "device_one",
                    EndpointTransport::Telephone,
                    "+12025550101",
                ),
            )
            .unwrap(),
    );
    let c = f.connection();
    let raw = c
        .execute("INSERT INTO conversations(id) VALUES('conv_one')", [])
        .unwrap_err();
    assert!(
        raw.to_string().contains("connect_store_writer_guard_v1"),
        "{raw}"
    );
    let mut participants = Vec::new();
    for (index, conversation) in ["conv_one", "conv_two"].into_iter().enumerate() {
        let outcome = f
            .store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::Participant {
                    operation_id: format!("member_{index}"),
                    conversation_id: conversation.into(),
                    identity_id: alice.clone(),
                    role: "agent".into(),
                },
            )
            .unwrap();
        if let ProvisioningOutcome::Participant { participant_id, .. } = outcome {
            participants.push(participant_id);
        }
    }
    assert_ne!(participants[0], participants[1]);
    let endpoints = f.endpoints();
    assert_eq!(endpoints.len(), 1);
    assert_eq!(endpoints[&endpoint]["device"]["identity"], *alice);
    let members = |identity: &str| {
        let old: u64 = c
            .query_row(
                "SELECT COUNT(*) FROM participants WHERE identity_id=?1",
                [identity],
                |r| r.get(0),
            )
            .unwrap();
        old + f
            .decisions()
            .iter()
            .filter(|d| {
                d["outcome"]["participant_id"].is_string()
                    && d["outcome"]["identity_id"] == identity
            })
            .count() as u64
    };
    assert_eq!(members(&alice), 2);
    assert_eq!(members(&f.owner), 0);
}

#[test]
fn invalid_addresses_plaintext_passwords_unknown_fields_and_forged_verification_are_refused() {
    let f = Fixture::new();
    let alice = f.identity("alice", "alice");
    for (transport, address) in [
        (EndpointTransport::Telephone, "not-a-phone"),
        (EndpointTransport::Telephone, "+02025550101"),
        (EndpointTransport::Sip, "sip:alice:password@example.test"),
        (
            EndpointTransport::Webrtc,
            "https://example.test/?secret=value",
        ),
        (EndpointTransport::Quic, "quic://missing-port.example"),
        (
            EndpointTransport::Webtransport,
            "https://user:password@example.test",
        ),
    ] {
        assert_eq!(
            f.store
                .execute_provisioning(
                    &f.admin,
                    endpoint_command("invalid", &alice, "device_one", transport, address)
                )
                .unwrap_err()
                .code,
            "invalid-request"
        );
    }
    let mut value = serde_json::to_value(endpoint_command(
        "forged",
        &alice,
        "device_one",
        EndpointTransport::Telephone,
        "+12025550101",
    ))
    .unwrap();
    value["verified"] = serde_json::Value::Bool(true);
    assert!(serde_json::from_value::<ProvisioningCommand>(value).is_err());
    assert!(f.endpoints().is_empty());
}

#[test]
fn concurrent_retries_share_one_identity_and_current_schema_reopens() {
    let f = Fixture::new();
    let threads = (0..4)
        .map(|_| {
            let store = f.store.clone();
            let admin = f.admin.clone();
            std::thread::spawn(move || {
                store
                    .execute_provisioning(&admin, identity_command("concurrent", "same-person"))
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let results = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect::<Vec<_>>();
    assert!(results.iter().all(|value| value == &results[0]));
    let reopened = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
    assert_eq!(
        reopened
            .execute_provisioning(&f.admin, identity_command("concurrent", "same-person"))
            .unwrap(),
        results[0]
    );
}

#[test]
fn expired_receipts_retain_digest_tombstones_and_cannot_execute_again() {
    let command = identity_command("tombstone", "once-only");
    // Only a receipt from before the owner mounted can have expired.
    let f = Fixture::imported(|old, admin, owner| {
        old.import_provisioning_for_test(admin, command.clone())
            .unwrap();
        old.apply_provisioning_fixture_for_test(owner, ExpireIdentityReceipt)
            .unwrap();
    });
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, command)
            .unwrap_err()
            .code,
        "gone"
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, identity_command("tombstone", "different-alias"))
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.people("once-only"), 1);
    assert_eq!(f.people("different-alias"), 0);
}

#[test]
fn previous_gate6_candidate_schema_is_refused_without_touching_existing_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("candidate19.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    drop(store);
    let c = Connection::open(&path).unwrap();
    c.pragma_update(None, "user_version", 19).unwrap();
    c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(c);
    let before = std::fs::read(&path).unwrap();
    assert!(
        matches!(Store::open_owned_for_test(&path,Limits::default()),Err(error) if error.code=="unsupported-schema")
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

fn credential_revoke(operation_id: &str, credential_id: &str) -> ProvisioningCommand {
    ProvisioningCommand::RevokeCredential {
        operation_id: operation_id.into(),
        credential_id: credential_id.into(),
    }
}
#[test]
fn credential_revocation_replays_one_receipt_and_conflicting_intent_has_no_effect() {
    use connect_protocol::transitions::OperationAction;
    let f = Fixture::new();
    let alice = f.identity("credential-alice", "credential-alice");
    let one = f
        .store
        .issue(
            &alice,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let two = f
        .store
        .issue(
            &alice,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let command = credential_revoke("credential-revoke", &one.id);
    let first = f
        .store
        .execute_provisioning(&f.admin, command.clone())
        .unwrap();
    assert!(
        matches!(&first,ProvisioningOutcome::Credential{credential_id,identity_id,revoked:true,..} if credential_id==&one.id && identity_id==&alice)
    );
    assert_eq!(
        f.store.authenticate(&one.token).unwrap_err().code,
        "unauthorized"
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, command.clone())
            .unwrap(),
        first
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, credential_revoke("credential-revoke", &two.id))
            .unwrap_err()
            .code,
        "conflict"
    );
    f.store.authenticate(&two.token).unwrap();
    let record = f
        .store
        .execute_operation_action(
            &f.admin,
            OperationAction::Get {
                operation_id: "credential-revoke".into(),
            },
        )
        .unwrap();
    assert_eq!(record.result, Some(serde_json::to_value(&first).unwrap()));
    let public = serde_json::to_string(&first).unwrap();
    assert!(!public.contains(&one.token));
    assert!(!public.contains("verifier"));
    assert!(!public.contains("operations"));
    assert_eq!(f.receipts("credential-revoke"), 1);
    // The same command recorded before the owner mounted, then expired.
    let mut expired = None;
    let old = Fixture::imported(|old, admin, owner| {
        let issued = old
            .issue(
                owner,
                Scope::messaging(vec![]),
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        let command = credential_revoke("credential-revoke", &issued.id);
        old.import_provisioning_for_test(admin, command.clone())
            .unwrap();
        old.apply_provisioning_fixture_for_test(owner, ExpireCredentialReceipt)
            .unwrap();
        expired = Some((command, issued.token));
    });
    let (command, token) = expired.unwrap();
    assert_eq!(
        old.store.authenticate(&token).unwrap_err().code,
        "unauthorized"
    );
    assert_eq!(
        old.store
            .execute_provisioning(&old.admin, command)
            .unwrap_err()
            .code,
        "gone"
    );
}
#[test]
fn credential_revocation_requires_current_tenant_recipient_admin_and_owner_on_replay() {
    use connect_protocol::transitions::OperationAction;
    let f = Fixture::after(|old| {
        old.apply_provisioning_fixture_for_test("id_history", ForeignCredentialTenant)
            .unwrap()
    });
    let alice = f.identity("credential-alice", "credential-alice");
    let target = f
        .store
        .issue(
            &alice,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let scoped = f
        .store
        .issue(
            &f.owner,
            Scope {
                operations: vec!["admin".into(), "operation.get".into()],
                recipients: vec![alice.clone()],
            },
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let command = credential_revoke("credential-scoped", &target.id);
    f.store
        .execute_provisioning(&scoped.id, command.clone())
        .unwrap();
    let c = f.connection();
    let raw = c
        .execute(
            "UPDATE credentials SET recipients='[]' WHERE id=?1",
            [&scoped.id],
        )
        .unwrap_err();
    assert!(
        raw.to_string().contains("connect_store_writer_guard_v1"),
        "{raw}"
    );
    f.store
        .apply_provisioning_fixture_for_test(&f.owner, DropRecipients(&scoped.id))
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(&scoped.id, command.clone())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_operation_action(
                &scoped.id,
                OperationAction::Get {
                    operation_id: "credential-scoped".into()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.store
        .apply_provisioning_fixture_for_test(&f.owner, DropAdmin(&scoped.id))
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(&scoped.id, command.clone())
            .unwrap_err()
            .code,
        "forbidden"
    );
    let foreign = f
        .store
        .issue(
            "id_credential_foreign",
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                credential_revoke("cross-tenant-credential", &foreign.id)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_provisioning(&foreign.id, command.clone())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_provisioning(
                &f.admin,
                credential_revoke("unknown-credential", "credential_missing")
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.store.authenticate(&foreign.token).unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.admin).unwrap();
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, command)
            .unwrap_err()
            .code,
        "unauthorized"
    );
}
#[test]
fn credential_revocation_self_revoke_commits_and_recovery_needs_current_replacement_authority() {
    let f = Fixture::new();
    let replacement = f
        .store
        .issue(
            &f.owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let command = credential_revoke("self-revocation", &f.admin);
    let result = f
        .store
        .execute_provisioning(&f.admin, command.clone())
        .unwrap();
    assert!(matches!(
        result,
        ProvisioningOutcome::Credential { revoked: true, .. }
    ));
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, command.clone())
            .unwrap_err()
            .code,
        "unauthorized"
    );
    assert_eq!(
        f.store
            .execute_provisioning(&replacement.id, command)
            .unwrap(),
        result
    );
}
#[test]
fn credential_revocation_reuses_owned_writer_and_busy_or_foreign_proofs_do_not_fall_back() {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    let f = Fixture::new();
    let alice = f.identity("credential-alice", "credential-alice");
    let target = f
        .store
        .issue(
            &alice,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let command = credential_revoke("credential-owned-proof", &target.id);
    let read = f
        .store
        .acquire_authority(
            &[AuthorityScope::identity(&alice, AuthorityMode::Read).unwrap()],
            &AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning_with_authority(&f.admin, command.clone(), &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin, command.clone())
            .unwrap_err()
            .code,
        "authority-busy"
    );
    f.store.authenticate(&target.token).unwrap();
    drop(read);
    let other = Fixture::new();
    let foreign = other
        .store
        .acquire_authority(
            &[AuthorityScope::identity(&alice, AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_provisioning_with_authority(&f.admin, command.clone(), &foreign)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let writer = f
        .store
        .acquire_authority(
            &[AuthorityScope::identity(&alice, AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    f.store
        .execute_provisioning_with_authority(&f.admin, command, &writer)
        .unwrap();
    assert_eq!(
        f.store.authenticate(&target.token).unwrap_err().code,
        "unauthorized"
    );
}
#[test]
fn queued_credential_revocation_rechecks_expired_actor_before_any_effect() {
    let f = Fixture::new();
    let alice = f.identity("credential-alice", "credential-alice");
    let target = f
        .store
        .issue(
            &alice,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    let writer = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
    let target_scope =
        connect_store::AuthorityScope::identity(&alice, connect_store::AuthorityMode::Read)
            .unwrap();
    let worker = writer
        .with_credential_expiry_for_test(&f.owner, &f.admin, || {
            let unheld = || {
                f.store
                    .try_raw_exclusive_authority_probe_for_test(&target_scope)
                    .unwrap()
            };
            assert!(unheld(), "expiry must leave the target writer free");
            let store = f.store.clone();
            let admin = f.admin.clone();
            let command = credential_revoke("expired-queued-revocation", &target.id);
            let worker = std::thread::spawn(move || store.execute_provisioning(&admin, command));
            // Only this worker can hold the target. Observe its actual file
            // lock before committing the actor expiry behind its admission.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
            while unheld() {
                assert!(
                    std::time::Instant::now() < deadline && !worker.is_finished(),
                    "no pending target writer"
                );
                std::thread::yield_now();
            }
            worker
        })
        .unwrap();
    assert_eq!(worker.join().unwrap().unwrap_err().code, "unauthorized");
    f.store.authenticate(&target.token).unwrap();
    assert_eq!(f.receipts("expired-queued-revocation"), 0);
}

#[test]
fn runtime_directory_serves_verified_facts_and_withdraws_exact_generations() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let mut installed = Vec::new();
    for (index, name) in ["alice", "bob"].iter().enumerate() {
        let identity = f.identity(name, name);
        let device = format!("device_{name}");
        let id = endpoint_id(
            f.store
                .execute_provisioning(
                    &f.admin,
                    endpoint_command(
                        &format!("create_{name}"),
                        &identity,
                        &device,
                        EndpointTransport::Quic,
                        &format!("quic://{name}.example:4433"),
                    ),
                )
                .unwrap(),
        );
        assert!(directory.verified(&id).is_none(), "unverified endpoint");
        let verify = ProvisioningCommand::VerifyEndpoint {
            operation_id: format!("verify_{name}"),
            endpoint_id: id.clone(),
            expected_revision: 0,
            evidence_ref: "proof_fixture".into(),
        };
        f.store.execute_provisioning(&f.admin, verify).unwrap();
        let endpoint = directory.verified(&id).unwrap();
        assert_eq!(endpoint.identity, identity);
        assert_eq!(endpoint.device, device);
        assert_eq!(endpoint.revision, 1);
        assert_eq!(endpoint.transport, EndpointTransport::Quic);
        assert_eq!(endpoint.id, id);
        assert!(directory.current(&endpoint));
        assert!(!endpoint.withdrawn());
        // A competing writer must not cause read-side SQL or invalidate an
        // unrelated current generation.
        let blocker = f.connection();
        blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
        assert!(directory.current(&endpoint));
        blocker.execute_batch("ROLLBACK").unwrap();
        assert_eq!(installed.len(), index);
        installed.push(endpoint);
    }
    let first = &installed[0];
    let second = &installed[1];
    assert!(directory.current(first));
    let revoke = |expected_revision| ProvisioningCommand::RevokeEndpoint {
        operation_id: "revoke_first".into(),
        endpoint_id: first.id.clone(),
        expected_revision,
    };
    assert!(f.store.execute_provisioning(&f.admin, revoke(0)).is_err());
    assert!(directory.current(first));
    f.store.execute_provisioning(&f.admin, revoke(1)).unwrap();
    assert!(!directory.current(first));
    assert!(first.withdrawn());
    assert!(!second.withdrawn());
    assert!(directory.verified(&first.id).is_none());
    assert!(directory.current(second));
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke_second_actor".into(),
                identity_id: second.identity.clone(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(!directory.current(second));
    assert!(second.withdrawn());
}
