#![allow(clippy::unwrap_used)]
use super::*;
use crate::{identity::direct::SIGNED_BINDING_READS, Scope};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use connect_protocol::{messages::*, provisioning::*, Limits, Operation, Outcome};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::{Duration, Instant};

struct Fixture {
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    admin: String,
    user: String,
    identity: String,
    endpoint: String,
    cid: String,
    request: PeerAuthorityRequest,
}
impl Fixture {
    fn new(key_seconds: i64) -> Self {
        let f = Self::with_scope(key_seconds, Scope::collaboration(vec!["*".into()]));
        f.store.load_runtime_memberships().unwrap();
        f
    }
    fn with_scope(key_seconds: i64, scope: Scope) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap(),
        );
        let identity = store.create_identity("owner").unwrap().id;
        let admin = store
            .issue(&identity, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let user = store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
        let ProvisioningOutcome::Endpoint {
            endpoint_id: endpoint,
            ..
        } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Endpoint {
                    operation_id: "device".into(),
                    identity_id: identity.clone(),
                    device: DeviceSpec {
                        id: "device".into(),
                        kind: "desktop".into(),
                        platform: "fixture".into(),
                    },
                    transport: EndpointTransport::Quic,
                    address: "quic://localhost:4444".into(),
                    capabilities: vec!["data".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!("expected the current endpoint")
        };
        let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::SigningKey {
                    operation_id: "key".into(),
                    identity_id: identity.clone(),
                    credential_id: user.clone(),
                    device_id: "device".into(),
                    key_id: "key".into(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                    not_before: crate::now() - 1,
                    expires_at: crate::now() + key_seconds,
                    expected_revision: None,
                },
            )
            .unwrap();
        let Outcome::Conversation(conversation) = store
            .execute(
                &user,
                &Operation::Create {
                    request_id: "conversation".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let request = PeerAuthorityRequest {
            credentials: vec![user.clone()],
            device: PeerDeviceClaim {
                id: "device".into(),
                kind: "desktop".into(),
                platform: "fixture".into(),
            },
            key_id: "key".into(),
            algorithm: "EdDSA".into(),
            command: PeerCommand::Data {
                conversation_id: conversation.id.clone(),
                command: PeerDataCommand::MessageSend,
            },
        };
        Self {
            _dir: dir,
            store,
            admin,
            user,
            identity,
            endpoint,
            cid: conversation.id,
            request,
        }
    }
    fn admit(&self, request: &PeerAuthorityRequest) -> Result<PeerAuthorityGuard> {
        self.store
            .admit_peer_authority(request, &AuthorityWait::new(Duration::from_secs(1)))
    }
    /// The room's revision as its owner holds it.
    fn revision(&self) -> u64 {
        crate::membership::journal::room(&self.store.connection().unwrap(), &self.cid)
            .unwrap()
            .revision
    }
    fn send(&self, proof: &PeerAuthorityGuard, id: &str) -> Result<Outcome> {
        self.store.send_message_as_with_peer(
            &self.user,
            id,
            &self.cid,
            None,
            MessageDraft::text(MessageAudience::all(), "held"),
            Some(proof),
        )
    }
}
#[test]
fn installed_key_uses_one_signed_binding_and_invalidates_the_exact_principal() {
    let f = Fixture::new(300);
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.identity]);
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    let assign = ProvisioningCommand::SigningKey {
        operation_id: "grant-key".into(),
        identity_id: f.identity.clone(),
        credential_id: f.user.clone(),
        device_id: "device".into(),
        key_id: "key-two".into(),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
        not_before: crate::now() - 1,
        expires_at: crate::now() + 200,
        expected_revision: None,
    };
    thread_local! {
        static BOOTSTRAP_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    BOOTSTRAP_READS.set(0);
    f.store.connection().unwrap().trace(Some(|sql| {
        if sql.contains("FROM credentials c JOIN identities i") {
            BOOTSTRAP_READS.set(BOOTSTRAP_READS.get() + 1);
        }
    }));
    f.store
        .execute_provisioning(&f.admin, assign.clone())
        .unwrap();
    f.store.execute_provisioning(&f.admin, assign).unwrap();
    f.store.connection().unwrap().trace(None);
    assert_eq!(BOOTSTRAP_READS.get(), 0);
    let tenant = f.store.credential_metadata(&f.user).unwrap().tenant_id;
    let resolve = |key: &str| {
        f.store
            .resolve_peer_signing_key(&f.user, &tenant, key, "EdDSA")
    };
    let connection = f.store.connection().unwrap();
    let bootstrap: usize = connection
        .query_row(
            "SELECT COUNT(*) FROM main.credential_signing_keys WHERE key_id='key-two'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let bindings = crate::operations::application::installed(&connection)
        .unwrap()
        .resources
        .keys_for(&f.user)
        .unwrap();
    let counts = (
        bootstrap,
        bindings.iter().filter(|key| key.id == "key-two").count(),
    );
    drop(connection);
    assert_eq!(counts, (0, 1));
    assert_eq!(
        resolve("key-two").unwrap().public_key,
        pair.public_key().as_ref()
    );
    assert!(f
        .store
        .resolve_peer_signing_key(&f.admin, &tenant, "key-two", "EdDSA")
        .is_err());
    let mut watch = f.request.clone();
    watch.command = PeerCommand::Binding;
    watch.key_id = "key-two".into();
    f.store.check_peer_authority(&watch).unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "revoke-grant".into(),
                key_id: "key-two".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(resolve("key-two").is_err());
    assert!(resolve("key").is_ok());
    assert_eq!(
        f.store.check_peer_authority(&watch).unwrap_err().code,
        "forbidden"
    );
    watch.key_id = "key".into();
    f.store.check_peer_authority(&watch).unwrap();
}
#[test]
fn signed_binding_reads_one_current_row_per_credential_and_honors_revocation() {
    thread_local! {
        static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn count(_: &str) {
        READS.set(READS.get() + 1);
    }

    let f = Fixture::new(300);
    let mut request = f.request.clone();
    request.command = PeerCommand::Binding;
    let mut connection = f.store.connection().unwrap();
    connection.trace(Some(count));
    READS.set(0);
    SIGNED_BINDING_READS.set(0);
    let (metadata, key, _, expires_at) = checked(&f.store, &connection, &request).unwrap();
    assert_eq!((SIGNED_BINDING_READS.get(), READS.get()), (1, 0));
    assert_eq!(metadata.actor.credential_id, f.user);
    assert_eq!(key.identity_id, f.identity);
    assert_eq!(key.device_id, request.device.id);
    assert_eq!(expires_at, metadata.actor.expires_at.min(key.expires_at));

    // Every credential must be bound to this signing key, even if both
    // grants name the same active identity.
    let mut second = request.clone();
    second.credentials.push(f.admin.clone());
    READS.set(0);
    SIGNED_BINDING_READS.set(0);
    assert_eq!(
        checked(&f.store, &connection, &second).err().unwrap().code,
        "forbidden"
    );
    assert_eq!((SIGNED_BINDING_READS.get(), READS.get()), (2, 0));
    connection.trace(None);
    drop(connection);

    assert!(f.admit(&request).unwrap().current());
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "revoke".into(),
                key_id: request.key_id.clone(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert_eq!(f.admit(&request).unwrap_err().code, "forbidden");
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.user)
        .unwrap();
    assert_eq!(f.admit(&request).unwrap_err().code, "unauthorized");
}

#[test]
fn peer_admission_requires_exact_current_device_key_credential_algorithm_and_resource() {
    let f = Fixture::new(300);
    let proof = f.admit(&f.request).unwrap();
    assert!(proof.current());
    assert_eq!(format!("{proof:?}"), "PeerAuthorityGuard(redacted)");
    drop(proof);
    let unbound = f
        .store
        .issue(&f.identity, Scope::operator(), crate::now() + 600)
        .unwrap();
    for n in 0..10 {
        let mut r = f.request.clone();
        match n {
            0 => r.device.id = "other".into(),
            1 => r.device.kind = "phone".into(),
            2 => r.device.platform = "other".into(),
            3 => r.key_id = "other".into(),
            4 => r.algorithm = "ES256".into(),
            5 => r.algorithm = "unknown".into(),
            6 => r.credentials = vec![unbound.id.clone()],
            7 => r.credentials.push(unbound.id.clone()),
            8 => {
                r.command = PeerCommand::Data {
                    conversation_id: "foreign".into(),
                    command: PeerDataCommand::MessageSend,
                }
            }
            _ => r.credentials.clear(),
        }
        assert!(f.admit(&r).is_err(), "claim permutation {n}");
    }
    let admin = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    assert_eq!(
        admin
            .admit_peer_authority(&f.request, &AuthorityWait::new(Duration::from_millis(10)))
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn signed_history_reuses_its_room_guard_and_one_fresh_binding_without_sql() {
    thread_local! {
        static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn count(_: &str) {
        STATEMENTS.set(STATEMENTS.get() + 1);
    }
    let f = Fixture::with_scope(300, Scope::operator());
    let _host = f.store.session_host_for_test();
    let mut request = f.request.clone();
    request.command = PeerCommand::Data {
        conversation_id: f.cid.clone(),
        command: PeerDataCommand::MessageHistory,
    };
    let mut history = f.admit(&request).unwrap();
    // Public metadata is not the admitted credential.
    history.metadata.actor.identity_id = "wrong-recipient".into();
    f.store.connection().unwrap().trace(Some(count));
    STATEMENTS.set(0);
    SIGNED_BINDING_READS.set(0);
    let read = |proof: &PeerAuthorityGuard| {
        f.store
            .message_history_with_peer(&f.user, &f.cid, &HistoryQuery::default(), Some(proof))
    };
    assert!(
        matches!(read(&history).unwrap(), Outcome::History { messages, .. } if messages.is_empty())
    );
    assert_eq!((SIGNED_BINDING_READS.get(), STATEMENTS.get()), (1, 0));
    assert!(history.limit_expiry(crate::now()).is_err());
    assert_eq!(read(&history).unwrap_err().code, "forbidden");
    assert_eq!(STATEMENTS.get(), 0);
    f.store.connection().unwrap().trace(None);
}

#[test]
fn peer_sql_rejects_foreign_root_wrong_credential_command_and_conversation_without_mutation() {
    let f = Fixture::new(300);
    let other = Fixture::new(300);
    let foreign = other.admit(&other.request).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(f.send(&foreign, "foreign").unwrap_err().code, "forbidden");
    let mut r = f.request.clone();
    r.command = PeerCommand::Data {
        conversation_id: f.cid.clone(),
        command: PeerDataCommand::MessageHistory,
    };
    let history = f.admit(&r).unwrap();
    assert_eq!(
        f.send(&history, "wrong-command").unwrap_err().code,
        "forbidden"
    );
    let send = f.admit(&f.request).unwrap();
    assert_eq!(
        f.store
            .message_history_with_peer(&f.user, &f.cid, &HistoryQuery::default(), Some(&send))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .send_message_as_with_peer(
                &f.admin,
                "wrong-credential",
                &f.cid,
                None,
                MessageDraft::text(MessageAudience::all(), "bad"),
                Some(&send)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .send_message_as_with_peer(
                &f.user,
                "wrong-cid",
                "another",
                None,
                MessageDraft::text(MessageAudience::all(), "bad"),
                Some(&send)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn peer_held_sql_completes_while_actual_key_retirement_waits_without_read_reentry() {
    let f = Fixture::new(300);
    let proof = f.admit(&f.request).unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let peer = Store::open_with_ownership(f.store.path(), Limits::default(), &owner).unwrap();
    let admin = f.admin.clone();
    let writer = std::thread::spawn(move || {
        peer.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "revoke".into(),
                key_id: "key".into(),
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
    );
    let start = Instant::now();
    assert!(f.send(&proof, "before-revoke").is_ok());
    assert!(start.elapsed() < Duration::from_millis(500));
    assert!(proof.current());
    drop(proof);
    writer.join().unwrap().unwrap();
    assert!(f.admit(&f.request).is_err());
    let Outcome::History { messages, .. } = f
        .store
        .message_history(&f.user, &f.cid, &HistoryQuery::default())
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(messages.len(), 1);
}
/// Everything any path could have saved: the signed facts, the
/// event log and the older message and operation rows.
fn recorded(c: &Connection) -> [u64; 4] {
    ["durable_journal_facts", "journal", "messages", "operations"].map(|table| {
        c.query_row(&format!("SELECT COUNT(*) FROM main.{table}"), [], |r| {
            r.get(0)
        })
        .unwrap()
    })
}

#[test]
fn peer_sql_wait_rechecks_real_key_expiry_before_any_durable_write() {
    let f = Fixture::new(10);
    let proof = f.admit(&f.request).unwrap();
    let expiry = proof.expires_at();
    let connection = f.store.connection().unwrap();
    let store = f.store.clone();
    let user = f.user.clone();
    let cid = f.cid.clone();
    let (entered, observed) = std::sync::mpsc::channel();
    let pending = std::thread::spawn(move || {
        entered.send(()).unwrap();
        store.send_message_as_with_peer(
            &user,
            "expired-sql",
            &cid,
            None,
            MessageDraft::text(MessageAudience::all(), "must roll back"),
            Some(&proof),
        )
    });
    observed.recv_timeout(Duration::from_secs(1)).unwrap();
    while crate::now() < expiry {
        std::thread::sleep(Duration::from_millis(5));
    }
    let before = recorded(&connection);
    drop(connection);
    assert_eq!(pending.join().unwrap().unwrap_err().code, "forbidden");
    assert_eq!(recorded(&f.store.connection().unwrap()), before);
}

#[test]
fn peer_proof_expiry_can_only_narrow_and_blocks_sql_after_its_validated_source_expires() {
    let f = Fixture::new(300);
    let mut proof = f.admit(&f.request).unwrap();
    let original = proof.expires_at();
    proof.limit_expiry(original + 100).unwrap();
    assert_eq!(proof.expires_at(), original);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let movement = crate::runtime_membership::Generation::default();
    let cutoff = crate::transitions::handoff_control::current;
    assert!(cutoff(original, Some(&proof), Some(&movement)).is_ok());
    assert!(cutoff(crate::now(), Some(&proof), None).is_err());
    crate::runtime_membership::Withdrawals::default().invalidate(&movement);
    assert!(cutoff(original, Some(&proof), Some(&movement)).is_err());
    // Recovery does not require fresh engagement, but still needs the
    // caller's narrower signed proof to be current at the commit cut.
    assert!(cutoff(original, Some(&proof), None).is_ok());
    assert!(proof.limit_expiry(crate::now()).is_err());
    assert!(!proof.current());
    assert!(cutoff(original, Some(&proof), None).is_err());
    assert_eq!(
        f.send(&proof, "expired-source").unwrap_err().code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn peer_key_lookup_distinguishes_unknown_key_from_storage_failure_without_admission() {
    let f = Fixture::new(300);
    let mut unknown = f.request.clone();
    unknown.key_id = "missing".into();
    assert_eq!(f.admit(&unknown).unwrap_err().code, "forbidden");
    drop(f.admit(&f.request).unwrap());
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    // The Session owner keeps the live keys. A broken owner directory must not
    // read as a key that does not exist, nor admit a key it cannot check.
    f.store
        .require_runtime_owner()
        .unwrap()
        .session_writer
        .get()
        .unwrap()
        .direct
        .break_for_test();
    assert_eq!(f.admit(&f.request).unwrap_err().code, "storage-unavailable");
    assert_eq!(f.admit(&unknown).unwrap_err().code, "storage-unavailable");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn conversation_peer_proof_binds_exact_create_close_and_list_without_reentry() {
    use connect_protocol::conversations::*;
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    // The room closes when idle, so the closed list below has a real member.
    let mut room = CreateRequest::persistent(vec![]);
    room.policy = ConversationPolicy::Ephemeral;
    room.idle_close_secs = Some(1);
    let started = crate::now();
    let clock = crate::test_clock::Clock::at(started);
    let operation = Operation::Create {
        request_id: "canonical-create".into(),
        request: room,
    };
    let mut req = f.request.clone();
    req.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: operation.clone(),
        candidate_cid: Some("server_candidate".into()),
    });
    let proof = f.admit(&req).unwrap();
    let outcome = f
        .store
        .execute_conversation_with_peer(&f.user, &operation, &proof)
        .unwrap();
    let Outcome::Conversation(created) = outcome else {
        panic!()
    };
    assert_eq!(created.id, "server_candidate");
    let changed = Operation::Create {
        request_id: "changed-id".into(),
        request: CreateRequest::persistent(vec![]),
    };
    assert_eq!(
        f.store
            .execute_conversation_with_peer(&f.user, &changed, &proof)
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(proof);
    req.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: operation.clone(),
        candidate_cid: Some("other_server_candidate".into()),
    });
    let proof = f.admit(&req).unwrap();
    assert_eq!(proof.creation_id.as_deref(), Some(created.id.as_str()));
    let Outcome::Conversation(replayed) = f
        .store
        .execute_conversation_with_peer(&f.user, &operation, &proof)
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(replayed.id, created.id);
    drop(proof);
    let close = Operation::Close {
        request_id: "canonical-close".into(),
        conversation_id: created.id.clone(),
        options: CloseOptions {
            expected_revision: Some(created.revision),
            reason: Some("complete".into()),
            reason_code: Some(9),
        },
    };
    req.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: close.clone(),
        candidate_cid: None,
    });
    let proof = f.admit(&req).unwrap();
    // The Conversation owner closes. The Store admits exactly the signed
    // command to it, once, and performs no close of its own.
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store.held_peer_enrollment(&proof, &f.user).unwrap();
    let mut other_reason = close.clone();
    if let Operation::Close { options, .. } = &mut other_reason {
        options.reason_code = Some(10);
    }
    for changed in [&other_reason, &changed] {
        assert_eq!(
            f.store
                .admit_conversation_close(&f.user, changed, Some(&proof))
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
    }
    {
        let (admission, view, _cut) = f
            .store
            .admit_conversation_close(&f.user, &close, Some(&proof))
            .unwrap();
        assert!(admission.current());
        assert_eq!(view.id, created.id);
        assert!(!view.closed);
    }
    assert!(f
        .store
        .admit_conversation_close(&f.user, &close, Some(&proof))
        .is_err());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(proof);
    clock.set(started + 2);
    assert_eq!(f.store.expire_idle_conversations(1).unwrap(), 1);
    let list = Operation::Conversations {
        query: ListQuery {
            filter: ListFilter {
                state: ConversationState::Closed,
                ..Default::default()
            },
            ..Default::default()
        },
    };
    req.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: list.clone(),
        candidate_cid: None,
    });
    let proof = f.admit(&req).unwrap();
    assert!(
        matches!(f.store.execute_conversation_with_peer(&f.user,&list,&proof).unwrap(),Outcome::Conversations(v) if v.conversations.len()==1)
    );
    assert_eq!(
        f.store
            .execute_conversation_with_peer(
                &f.user,
                &Operation::Conversations {
                    query: ListQuery::default()
                },
                &proof
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn conversation_create_source_expiring_behind_sql_wait_rolls_back_without_receipt() {
    use connect_protocol::conversations::CreateRequest;
    let f = Fixture::new(300);
    let operation = Operation::Create {
        request_id: "expired-create".into(),
        request: CreateRequest::persistent(vec![]),
    };
    let mut req = f.request.clone();
    req.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: operation.clone(),
        candidate_cid: Some("server_expiring_candidate".into()),
    });
    let mut proof = f.admit(&req).unwrap();
    proof.limit_expiry(crate::now() + 1).unwrap();
    let c = Connection::open(f.store.path()).unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let before = recorded(&c);
    let store = f.store.clone();
    let user = f.user.clone();
    let job =
        std::thread::spawn(move || store.execute_conversation_with_peer(&user, &operation, &proof));
    std::thread::sleep(Duration::from_millis(1200));
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(job.join().unwrap().unwrap_err().code, "forbidden");
    assert_eq!(recorded(&c), before);
}

#[test]
fn conversation_receipt_projection_retains_new_current_member_identity() {
    use connect_protocol::conversations::CreateRequest;
    let f = Fixture::new(300);
    let added = f.store.create_identity("added").unwrap().id;
    f.store
        .execute_membership(
            &f.admin,
            MembershipRequest {
                operation_id: "add-receipt-member".into(),
                conversation_id: f.cid.clone(),
                expected_revision: 0,
                change: MembershipAction::Add {
                    identity_id: added.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let operation = Operation::Create {
        request_id: "conversation".into(),
        request: CreateRequest::persistent(vec![]),
    };
    let mut req = f.request.clone();
    req.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: operation.clone(),
        candidate_cid: Some("unused_candidate".into()),
    });
    let proof = f.admit(&req).unwrap();
    assert!(f.store.authority_covers(
        &proof._scopes,
        &[AuthorityScope::identity(&added, AuthorityMode::Read).unwrap()]
    ));
    assert!(
        matches!(f.store.execute_conversation_with_peer(&f.user,&operation,&proof).unwrap(),Outcome::Conversation(v) if v.participants.iter().any(|p|p.identity_id==added))
    );
}

fn membership_add(f: &Fixture, id: &str) -> connect_protocol::membership::MembershipRequest {
    let target = f.store.create_identity("membership-target").unwrap().id;
    connect_protocol::membership::MembershipRequest {
        operation_id: id.into(),
        conversation_id: f.cid.clone(),
        expected_revision: f
            .store
            .membership_snapshot(&f.user, &f.cid)
            .unwrap()
            .revision,
        change: connect_protocol::membership::MembershipAction::Add {
            identity_id: target,
            kind: IdentityKind::Human,
            role: "guest".into(),
        },
    }
}
#[test]
fn membership_peer_proof_binds_every_field_credential_and_installation_without_mutation() {
    let f = Fixture::new(300);
    let other = Fixture::new(300);
    let change = membership_add(&f, "exact-membership");
    let mut req = f.request.clone();
    req.command = PeerCommand::Membership(change.clone());
    let proof = f.admit(&req).unwrap();
    let foreign = other.admit(&other.request).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for n in 0..8 {
        let mut changed = change.clone();
        match n {
            0 => changed.operation_id = "other".into(),
            1 => changed.conversation_id = "other".into(),
            2 => changed.expected_revision += 1,
            3 => {
                if let connect_protocol::membership::MembershipAction::Add { role, .. } =
                    &mut changed.change
                {
                    *role = "manager".into()
                }
            }
            4 => {
                if let connect_protocol::membership::MembershipAction::Add { identity_id, .. } =
                    &mut changed.change
                {
                    *identity_id = f.identity.clone()
                }
            }
            5 => {
                if let connect_protocol::membership::MembershipAction::Add { kind, .. } =
                    &mut changed.change
                {
                    *kind = IdentityKind::Ai
                }
            }
            _ => (),
        }
        let (credential, held) = match n {
            6 => (&f.admin, &proof),
            7 => (&f.user, &foreign),
            _ => (&f.user, &proof),
        };
        assert_eq!(
            f.store
                .execute_membership_with_peer(credential, changed, held)
                .unwrap_err()
                .code,
            "forbidden",
            "mutation {n}"
        );
    }
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let record = f
        .store
        .execute_membership_with_peer(&f.user, change, &proof)
        .unwrap();
    assert_eq!(record.operation_id, "exact-membership");
    assert_eq!(
        record.result.unwrap()["data"]["receipt"]["completion_boundary"],
        "local-mutation"
    );
}
#[test]
fn membership_peer_held_writer_finishes_before_queued_key_retirement_without_reentry() {
    let f = Fixture::new(300);
    let change = membership_add(&f, "membership-before-retire");
    let mut req = f.request.clone();
    req.command = PeerCommand::Membership(change.clone());
    let proof = f.admit(&req).unwrap();
    let store = f.store.clone();
    let admin = f.admin.clone();
    let writer = std::thread::spawn(move || {
        store.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "membership-key-retire".into(),
                key_id: "key".into(),
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
    );
    let start = Instant::now();
    assert!(f
        .store
        .execute_membership_with_peer(&f.user, change, &proof)
        .is_ok());
    assert!(start.elapsed() < Duration::from_millis(500));
    drop(proof);
    writer.join().unwrap().unwrap();
    assert!(f.admit(&req).is_err());
}
#[test]
fn membership_peer_source_expiring_behind_sql_wait_rolls_back_effect_receipt_and_journal() {
    let f = Fixture::new(300);
    let change = membership_add(&f, "expired-membership");
    let mut req = f.request.clone();
    req.command = PeerCommand::Membership(change.clone());
    let mut proof = f.admit(&req).unwrap();
    proof.limit_expiry(crate::now() + 1).unwrap();
    let c = Connection::open(f.store.path()).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let store = f.store.clone();
    let user = f.user.clone();
    let job = std::thread::spawn(move || store.execute_membership_with_peer(&user, change, &proof));
    std::thread::sleep(Duration::from_millis(1200));
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(job.join().unwrap().unwrap_err().code, "forbidden");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

fn subscription(f: &Fixture, seconds: u32) -> PeerSubscriptionCommand {
    PeerSubscriptionCommand {
        conversation_id: f.cid.clone(),
        query: connect_protocol::events::EventQuery {
            limit: Some(10),
            lease_seconds: Some(seconds),
            ..Default::default()
        },
        live: true,
        actor_epoch: None,
        ceiling: None,
    }
}
#[test]
fn subscription_peer_proof_binds_query_live_mode_and_snapshot_page_without_mutation() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let command = subscription(&f, 10);
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let proof = f.admit(&request).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for n in 0..7 {
        let mut changed = command.clone();
        match n {
            0 => changed.query.limit = Some(1),
            1 => changed.live = false,
            2 => changed.query.after = Some("other".into()),
            3 => changed.query.lease_seconds = Some(1),
            4 => changed.query.wait_ms = 1,
            5 => changed.conversation_id = "other".into(),
            _ => changed.actor_epoch = Some(("other".into(), 1)),
        }
        assert_eq!(
            f.store
                .conversation_events_with_peer(&f.user, &changed, &proof)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let (page, _) = f
        .store
        .start_peer_subscription(&f.user, &command, &proof)
        .unwrap();
    assert!(page.snapshot.is_some());
    drop(proof);
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(1),
    };
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    let page = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
        .unwrap();
    assert!(page.has_more);
    assert_eq!(
        f.store
            .conversation_snapshot_with_peer(
                &f.user,
                &f.cid,
                connect_protocol::events::SnapshotQuery {
                    page: page.next,
                    limit: Some(1)
                },
                Some(&proof)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn subscription_wait_holds_no_read_lock_but_prepared_page_holds_current_key_until_delivery_drop() {
    use connect_protocol::membership::*;
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let command = subscription(&f, 10);
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let proof = f.admit(&request).unwrap();
    let (_, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &proof)
        .unwrap();
    let source = source.unwrap();
    drop(proof);
    let snapshot = f.store.membership_snapshot(&f.user, &f.cid).unwrap();
    f.store
        .execute_membership(
            &f.user,
            MembershipRequest {
                operation_id: "change-between-pages".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::UpdateRole {
                    participant_id: snapshot.participants[0].participant_id.clone(),
                    role: "reviewer".into(),
                },
            },
        )
        .unwrap();
    let read = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert!(read.page.events.iter().any(|event|matches!(&event.data,connect_protocol::events::JournalData::Membership{role:Some(role),..} if role=="reviewer")));
    let store = f.store.clone();
    let admin = f.admin.clone();
    let writer = std::thread::spawn(move || {
        store.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "retire-after-page".into(),
                key_id: "key".into(),
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
    );
    assert!(!writer.is_finished());
    assert!(read.proof.current());
    drop(read);
    writer.join().unwrap().unwrap();
    assert_eq!(
        f.store
            .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_millis(50)))
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn subscription_source_is_installation_and_original_epoch_bound_and_expiry_produces_resync() {
    use connect_protocol::membership::*;
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let other = Fixture::new(300);
    let command = subscription(&f, 5);
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let proof = f.admit(&request).unwrap();
    let (_, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &proof)
        .unwrap();
    let source = source.unwrap();
    drop(proof);
    assert_eq!(
        other
            .store
            .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_millis(50)))
            .unwrap_err()
            .code,
        "forbidden"
    );
    while crate::now() < source.expires_at() {
        std::thread::sleep(Duration::from_millis(10));
    }
    let read = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert!(read.terminal && read.page.resync_required && read.page.snapshot.is_some());
    drop(read);
    let command = subscription(&f, 10);
    request.command = PeerCommand::Subscription(command.clone());
    let proof = f.admit(&request).unwrap();
    let (_, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &proof)
        .unwrap();
    let source = source.unwrap();
    drop(proof);
    let revision = f
        .store
        .membership_snapshot(&f.user, &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.user,
            MembershipRequest {
                operation_id: "leave-source-epoch".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: MembershipAction::Leave {},
            },
        )
        .unwrap();
    // The leaver was the only member, so nobody can read the revision.
    let revision = f.revision();
    f.store
        .execute_membership(
            &f.admin,
            MembershipRequest {
                operation_id: "new-source-epoch".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: MembershipAction::Add {
                    identity_id: f.identity.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    assert_eq!(
        f.store
            .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn subscription_prepared_message_keeps_departed_source_owner_fenced_without_reader_reentry() {
    use connect_protocol::membership::*;
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let bob = f.store.create_identity("departed-source").unwrap().id;
    let bob_key = f
        .store
        .issue(
            &bob,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 300,
        )
        .unwrap()
        .id;
    let state = f.store.membership_snapshot(&f.user, &f.cid).unwrap();
    f.store
        .execute_membership(
            &f.user,
            MembershipRequest {
                operation_id: "add-source-owner".into(),
                conversation_id: f.cid.clone(),
                expected_revision: state.revision,
                change: MembershipAction::Add {
                    identity_id: bob.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let mut command = subscription(&f, 30);
    command.query.limit = Some(1);
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let proof = f.admit(&request).unwrap();
    let (_, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &proof)
        .unwrap();
    let source = source.unwrap();
    drop(proof);
    f.store
        .execute(
            &bob_key,
            &Operation::Send {
                request_id: "departed-source-message".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text_all("source owner custody"),
            },
        )
        .unwrap();
    let state = f.store.membership_snapshot(&bob_key, &f.cid).unwrap();
    f.store
        .execute_membership(
            &bob_key,
            MembershipRequest {
                operation_id: "source-owner-leave".into(),
                conversation_id: f.cid.clone(),
                expected_revision: state.revision,
                change: MembershipAction::Leave {},
            },
        )
        .unwrap();
    let administrator = f
        .store
        .create_identity("source-retirement-admin")
        .unwrap()
        .id;
    let admin = f
        .store
        .issue(&administrator, Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    let read = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(read.page.events.len(), 1);
    assert!(matches!(
        read.page.events[0].data,
        connect_protocol::events::JournalData::Message(_)
    ));
    assert!(f.store.authority_covers(
        &read.proof._scopes,
        &[AuthorityScope::identity(&bob, AuthorityMode::Read).unwrap()]
    ));
    let store = f.store.clone();
    let id = bob.clone();
    let writer = std::thread::spawn(move || {
        store.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "retire-departed-source".into(),
                identity_id: id,
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&bob, AuthorityMode::Write).unwrap(),
    );
    let PeerCommand::Subscription(command) = &read.proof.request.command else {
        panic!()
    };
    let start = Instant::now();
    let projected = f
        .store
        .conversation_events_with_peer(&f.user, command, &read.proof)
        .unwrap();
    assert_eq!(projected.events[0].event_id, read.page.events[0].event_id);
    assert!(start.elapsed() < Duration::from_millis(500));
    assert!(!writer.is_finished());
    drop(read);
    writer.join().unwrap().unwrap();
    let after = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    // Sender retirement stops future actions; it does not retract immutable
    // messages from a recipient's original, still-current audience epoch.
    assert!(matches!(
        after.page.events[0].data,
        connect_protocol::events::JournalData::Message(_)
    ));
}

fn departed_reply_source(f: &Fixture) -> String {
    use connect_protocol::membership::*;
    let bob = f.store.create_identity("reply-source").unwrap().id;
    let bob_key = f
        .store
        .issue(
            &bob,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 300,
        )
        .unwrap()
        .id;
    let state = f.store.membership_snapshot(&f.user, &f.cid).unwrap();
    f.store
        .execute_membership(
            &f.user,
            MembershipRequest {
                operation_id: "add-reply-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: state.revision,
                change: MembershipAction::Add {
                    identity_id: bob.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let mut parent = MessageDraft::text_all("retained parent");
    parent.msg_id = Some("departed-parent".into());
    f.store
        .execute(
            &bob_key,
            &Operation::Send {
                request_id: "parent-send".into(),
                conversation_id: f.cid.clone(),
                message: parent,
            },
        )
        .unwrap();
    let state = f.store.membership_snapshot(&bob_key, &f.cid).unwrap();
    f.store
        .execute_membership(
            &bob_key,
            MembershipRequest {
                operation_id: "leave-reply-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: state.revision,
                change: MembershipAction::Leave {},
            },
        )
        .unwrap();
    bob
}

fn send_reply(f: &Fixture) {
    let mut reply = MessageDraft::text_all("new fact with a departed source");
    reply.in_reply_to_msg = Some("departed-parent".into());
    f.store
        .execute(
            &f.user,
            &Operation::Send {
                request_id: "reply-send".into(),
                conversation_id: f.cid.clone(),
                message: reply,
            },
        )
        .unwrap();
}

#[test]
fn subscription_source_growth_retries_same_cursor_without_upgrading_old_guard() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let bob = departed_reply_source(&f);
    let mut command = subscription(&f, 30);
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let initial = f.admit(&request).unwrap();
    let (page, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &initial)
        .unwrap();
    let source = source.unwrap();
    drop(initial);
    command.query.after = Some(page.cursor.clone());
    command.query.lease = page.lease.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let old = f.admit(&request).unwrap();
    let bob_scope = AuthorityScope::identity(&bob, AuthorityMode::Read).unwrap();
    assert!(!f.store.authority_covers(&old._scopes, &[bob_scope.clone()]));
    send_reply(&f);
    // Real journal growth after admission; the original cursor has not moved.
    assert_eq!(
        f.store
            .conversation_events_with_peer(&f.user, &command, &old)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(!f.store.authority_covers(&old._scopes, &[bob_scope.clone()]));
    drop(old);
    let read = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert!(f.store.authority_covers(&read.proof._scopes, &[bob_scope]));
    assert_eq!(read.next.expires_at(), source.expires_at());
    assert_eq!(read.page.events.len(), 1);
    let connect_protocol::events::JournalData::Message(value) = &read.page.events[0].data else {
        panic!()
    };
    assert_eq!(value.in_reply_to_msg.as_deref(), Some("departed-parent"));
    let native = f
        .store
        .conversation_events_with_authority(
            &f.user,
            &f.cid,
            command.query.clone(),
            &read.proof._scopes,
        )
        .unwrap();
    assert_eq!(native.events[0].event_id, read.page.events[0].event_id);
    drop(read);
    // Actual original-principal retirement is unauthorized, not retryable.
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.user)
        .unwrap();
    assert_eq!(
        f.store
            .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
            .unwrap_err()
            .code,
        "unauthorized"
    );
}

fn delegated_subscription(f: &Fixture) -> (PeerAuthorityRequest, PeerSubscriptionCommand) {
    f.store.load_runtime_memberships().unwrap();
    f.bind_admin();
    let mut command = subscription(f, 30);
    let first = f
        .store
        .conversation_events(&f.admin, &f.cid, command.query.clone())
        .unwrap();
    command.query.after = Some(first.cursor);
    let request = PeerAuthorityRequest {
        credentials: vec![f.admin.clone(), f.user.clone()],
        command: PeerCommand::Subscription(command.clone()),
        ..f.request.clone()
    };
    (request, command)
}

#[test]
fn delegated_subscription_keeps_the_earlier_credentials_departed_source_fenced() {
    // The final reader can receive messages but cannot include the reply's
    // operation in its snapshot. Only the first reader needs the old sender.
    let mut narrow_scope = Scope::collaboration(vec!["*".into()]);
    narrow_scope.operations.retain(|op| op != "operation.get");
    let f = Fixture::with_scope(300, narrow_scope);
    let _host = f.store.session_host_for_test();
    let bob = departed_reply_source(&f);
    let (request, command) = delegated_subscription(&f);
    let old = f.admit(&request).unwrap();
    let source = AuthorityScope::identity(&bob, AuthorityMode::Read).unwrap();
    assert!(!f
        .store
        .authority_covers(&old._scopes, std::slice::from_ref(&source)));
    send_reply(&f);
    // The first credential sees the reply. The last has a different
    // ceiling and must resync without the departed sender in its snapshot.
    assert_eq!(
        f.store
            .conversation_events_with_peer(&f.user, &command, &old)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(old);
    let mut single = request.clone();
    single.credentials.remove(0);
    let narrow = f.admit(&single).unwrap();
    assert!(!f
        .store
        .authority_covers(&narrow._scopes, std::slice::from_ref(&source)));
    drop(narrow);
    let fresh = f.admit(&request).unwrap();
    assert!(f.store.authority_covers(&fresh._scopes, &[source]));
    assert_snapshot_fixture_writer_is_fenced(
        &f,
        AuthorityScope::identity(&bob, AuthorityMode::Write).unwrap(),
    );
    let page = f
        .store
        .conversation_events_with_peer(&f.user, &command, &fresh)
        .unwrap();
    assert!(page.resync_required && page.events.is_empty() && page.snapshot.is_some());
}

#[test]
fn delegated_page_checks_each_binding_once_and_projects_only_the_other_credential() {
    thread_local! {
        static COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    }
    fn trace(sql: &str) {
        let (bindings, pages) = COUNTS.get();
        COUNTS.set((
            bindings + usize::from(sql.contains("LEFT JOIN issued_signing_bindings b")),
            pages
                + usize::from(
                    sql.contains("FROM durable_journal_deliveries d INDEXED BY journal_inbox"),
                ),
        ));
    }
    // Distinct signed credentials with equal ceilings can both read this prefix.
    let f = Fixture::with_scope(300, Scope::operator());
    let _host = f.store.session_host_for_test();
    let (request, command) = delegated_subscription(&f);
    f.store
        .execute(
            &f.user,
            &Operation::Send {
                request_id: "page-source".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text_all("one prefix"),
            },
        )
        .unwrap();
    let proof = f.admit(&request).unwrap();
    let mut c = f.store.connection().unwrap();
    c.trace(Some(trace));
    let tx = c.transaction().unwrap();
    COUNTS.set((0, 0));
    SIGNED_BINDING_READS.set(0);
    let actor = f
        .store
        .subscription_page_actor(&tx, &proof, &f.user, &command)
        .unwrap();
    assert_eq!(actor.credential_id, f.user);
    assert_eq!((SIGNED_BINDING_READS.get(), COUNTS.get()), (2, (0, 1)));
    // Outside the page executor both projections are required.
    COUNTS.set((0, 0));
    SIGNED_BINDING_READS.set(0);
    f.store
        .require_peer_subscription(&tx, &proof, &f.user, &command)
        .unwrap();
    assert_eq!((SIGNED_BINDING_READS.get(), COUNTS.get()), (2, (0, 2)));
    drop(tx);
    c.trace(None);
    drop(c);
    let page = f
        .store
        .conversation_events_with_peer(&f.user, &command, &proof)
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert!(!page.resync_required);
}

#[test]
fn signed_snapshot_uses_the_two_current_signed_bindings_for_one_capture() {
    thread_local! {
        static COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    }
    fn trace(sql: &str) {
        let (signed, bearer) = COUNTS.get();
        if sql.contains("LEFT JOIN issued_signing_bindings b") {
            COUNTS.set((signed + 1, bearer));
        } else if sql.contains("SELECT c.id,c.identity_id,c.operations,c.recipients,c.expires_at,")
        {
            COUNTS.set((signed, bearer + 1));
        }
    }
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(1),
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    // This fixture owns its reader pool. Only the authorized page runs
    // inside this trace interval, after discovery and guard acquisition.
    f.store
        .snapshot_reader
        .take(None)
        .unwrap()
        .trace(Some(trace));
    COUNTS.set((0, 0));
    SIGNED_BINDING_READS.set(0);
    let before = crate::events::snapshot_capture_count();
    let page = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&proof))
        .unwrap();
    let reads = COUNTS.get();
    f.store.snapshot_reader.take(None).unwrap().trace(None);
    assert_eq!((SIGNED_BINDING_READS.get(), reads), (2, (0, 0)));
    assert_eq!(crate::events::snapshot_capture_count() - before, 1);
    assert!(page.has_more && page.next.is_some());
}

#[test]
fn signed_subscription_refuses_a_changed_resync_without_advancing_its_cursor() {
    let (f, original) = runtime_replacement::setup();
    let _host = f.store.session_host_for_test();
    let mut command = subscription(&f, 30);
    command.conversation_id = original.conversation.clone();
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let proof = f.admit(&request).unwrap();
    let (_, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &proof)
        .unwrap();
    let source = source.unwrap();
    drop(proof);

    // Advance the real retention floor beyond the signed cursor. This
    // forces a resync without sleeping or editing the sealed request.
    let cutoff = crate::now() - 31 * 86400;
    {
        let writer = f
            .store
            .try_acquire_authority(&[AuthorityScope::conversation(
                &original.conversation,
                AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        crate::journal_append::append(
            &c,
            crate::journal_append::JournalRow {
                observed_at: Some(cutoff - 1),
                ..crate::journal_append::JournalRow::new(
                    "signed-retention-gap",
                    &f.identity,
                    &original.conversation,
                    "conversation_changed",
                )
            },
        )
        .unwrap();
    }
    assert_eq!(f.store.prune_conversation_journal(cutoff, 1).unwrap(), 1);
    let wait = AuthorityWait::new(Duration::from_secs(1));
    let before = crate::events::snapshot_capture_count();
    let publisher = f.store.clone();
    let error = crate::events::snapshot_test_probe::with_before_validation(
        move || {
            publisher
                .withdraw_runtime_roster(&original.session)
                .unwrap()
        },
        || f.store.read_peer_subscription(&source, &wait),
    )
    .unwrap_err();
    assert_eq!(error.code, "authority-busy");
    assert_eq!(crate::events::snapshot_capture_count() - before, 1);

    let retry = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert!(retry.terminal && retry.page.resync_required);
    assert!(retry.page.snapshot.is_some() && retry.page.events.is_empty());
    assert_eq!(crate::events::snapshot_capture_count() - before, 2);
}

#[cfg(feature = "test-support")]
#[test]
fn signed_session_update_lease_does_not_revive_after_a_same_epoch_rejoin() {
    let (f, original) = runtime_replacement::setup();
    let _host = f.store.session_host_for_test();
    let mut command = subscription(&f, 30);
    command.conversation_id = original.conversation.clone();
    let mut request = f.request.clone();
    request.command = PeerCommand::Subscription(command.clone());
    let initial = f.admit(&request).unwrap();
    let (_, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &initial)
        .unwrap();
    let source = source.unwrap();
    assert_eq!(
        source.pilot_membership(),
        Some((original.participant.as_str(), original.epoch))
    );
    f.store
        .check_session_update_member(&source, &original.session, &initial)
        .unwrap();
    drop(initial);

    let next = runtime_replacement::roster(&f, &original, 2);
    let mut absent = runtime_replacement::roster(&f, &original, 3);
    absent
        .members
        .iter_mut()
        .find(|entry| entry.member.participant_id == original.participant)
        .unwrap()
        .state = "left".into();
    let admit = || {
        f.store.session_update_authority(
            &source,
            &original.session,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
    };
    let queued = admit().unwrap();
    assert!(queued.current());
    f.store.withdraw_runtime_roster(&original.session).unwrap();
    assert!(!queued.current());
    assert_eq!(admit().unwrap_err().code, "forbidden");

    f.store.publish_runtime_roster(next).unwrap();
    assert!(!queued.current());
    let fresh = admit().unwrap();
    assert!(fresh.current());
    f.store.publish_runtime_roster(absent).unwrap();
    assert!(!fresh.current());
    assert_eq!(admit().unwrap_err().code, "forbidden");
}

mod operation_delivery;
mod read_receipts;
mod runtime_replacement;

mod session_control;
mod session_decisions;

#[test]
fn single_credential_snapshot_checks_current_projection_without_duplicate_source_captures() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(100),
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let captures = || {
        let before = crate::events::snapshot_capture_count();
        let proof = f.admit(&request).unwrap();
        let page = f
            .store
            .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
            .unwrap();
        assert!(!page.items.is_empty());
        crate::events::snapshot_capture_count() - before
    };
    // Count the whole admission plus execution: source planning must not
    // render the topology on any of the admission rechecks.
    assert_eq!(captures(), 1);
}
#[test]
fn multi_credential_snapshot_keeps_each_credentials_projection_revalidation() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    f.bind_admin();
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(100),
    };
    let mut request = f.request.clone();
    request.credentials = vec![f.admin.clone(), f.user.clone()];
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let captures = || {
        let before = crate::events::snapshot_capture_count();
        let proof = f.admit(&request).unwrap();
        let page = f
            .store
            .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
            .unwrap();
        assert!(!page.items.is_empty());
        crate::events::snapshot_capture_count() - before
    };
    // Each credential retains its current source validation, without rendering
    // the full topology. The race cases below verify both credentials separately.
    assert_eq!(captures(), 1);
}
// A live Snapshot Reader is never bypassed or replaced with a fabricated
// proof. Its exclusion is tested first; the mutation follows its drop.
fn assert_snapshot_fixture_writer_is_fenced(f: &Fixture, scope: AuthorityScope) {
    assert!(matches!(f.store.try_acquire_authority(&[scope]),
        Err(error) if error.code == "authority-busy"));
}
#[test]
fn snapshot_source_shortcut_cannot_replace_projection_coverage_or_current_key_checks() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(100),
    };
    let mut binding = f.request.clone();
    binding.command = PeerCommand::Binding;
    let mut proof = f.admit(&binding).unwrap();
    // A source-only proof is not a projection grant, even with an otherwise
    // correctly named snapshot request. Simulate an invalid internal caller.
    proof.request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    assert_eq!(
        f.store
            .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(proof);
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    assert_snapshot_fixture_writer_is_fenced(
        &f,
        AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
    );
    assert!(proof.current());
    drop(proof);
    // A conflicting key mutation cannot coexist with the admitted Reader.
    // After that actual Reader drains, revoke through the real public command;
    // current admission must reject the original key, never reuse its old proof.
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "snapshot-current-key-revoke".into(),
                key_id: "key".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert_eq!(f.admit(&request).err().unwrap().code, "forbidden");
}

#[test]
fn snapshot_planning_rechecks_each_credential_after_admission() {
    for credential_index in 0..2 {
        for change in ["revoke", "expire", "narrow"] {
            let f = Fixture::new(300);
            let _host = f.store.session_host_for_test();
            let query = connect_protocol::events::SnapshotQuery {
                page: None,
                limit: Some(100),
            };
            let mut request = f.request.clone();
            request.command = PeerCommand::Snapshot {
                conversation_id: f.cid.clone(),
                query: query.clone(),
            };
            request.credentials = vec![f.admin.clone(), f.user.clone()];
            f.bind_admin();
            // Not one of the two under test, so it survives every change.
            let operator = f
                .store
                .issue(&f.identity, Scope::operator(), crate::now() + 600)
                .unwrap()
                .id;
            let operator = f.store.revalidate(&operator).unwrap();
            let proof = f.admit(&request).unwrap();
            assert_snapshot_fixture_writer_is_fenced(
                &f,
                AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
            );
            assert!(proof.current());
            drop(proof);
            // No credential write is possible while that original Reader is
            // held. The real command below changes the committed grant, and
            // BOTH selected credentials are checked on fresh admission.
            let credential = &request.credentials[credential_index];
            match change {
                "revoke" => f.store.revoke(&operator, credential).unwrap(),
                // No command moves an expiry; only the fixture can.
                "expire" => f
                    .store
                    .with_credential_expiry_for_test(&f.identity, credential, || ())
                    .unwrap(),
                _ => f
                    .store
                    .set_credential_operations_for_test(&operator, &f.identity, credential, &[])
                    .unwrap(),
            }
            let error = f.admit(&request).err().unwrap();
            assert!(
                matches!(error.code.as_str(), "forbidden" | "unauthorized"),
                "credential {credential_index} {change}: {}",
                error.code
            );
            // Only the changed grant refuses; the other one alone still reads.
            request.credentials.remove(credential_index);
            f.admit(&request).unwrap();
        }
    }
}

#[test]
fn snapshot_new_source_after_admission_requires_its_current_fence() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let new_identity = f.store.create_identity("new-snapshot-source").unwrap().id;
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(100),
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    // Actual authority exclusion makes topology growth impossible under the
    // old footprint. Drain that original Reader before the public Add.
    assert_snapshot_fixture_writer_is_fenced(
        &f,
        AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
    );
    drop(proof);
    f.store
        .execute_membership(
            &f.admin,
            MembershipRequest {
                operation_id: "new-snapshot-participant".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.user, &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::Add {
                    identity_id: new_identity.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let fresh = f.admit(&request).unwrap();
    assert!(f.store.authority_covers(
        &fresh._scopes,
        &[AuthorityScope::identity(&new_identity, AuthorityMode::Read).unwrap()]
    ));
    let page = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&fresh))
        .unwrap();
    assert!(page.items.iter().any(|item| matches!(item,
        connect_protocol::events::SnapshotItem::Participant(member)
            if member.identity_id == new_identity)));
}

#[test]
fn snapshot_retired_source_after_admission_is_not_returned() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let retired_identity = f
        .store
        .create_identity("retired-snapshot-source")
        .unwrap()
        .id;
    f.store
        .execute_membership(
            &f.admin,
            MembershipRequest {
                operation_id: "retiring-snapshot-participant-add".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.user, &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::Add {
                    identity_id: retired_identity.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(100),
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    assert_snapshot_fixture_writer_is_fenced(
        &f,
        AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
    );
    drop(proof);
    let membership = f.store.membership_snapshot(&f.user, &f.cid).unwrap();
    let retired_participant = membership
        .participants
        .iter()
        .find(|p| p.identity_id == retired_identity)
        .unwrap()
        .participant_id
        .clone();
    f.store
        .execute_membership(
            &f.admin,
            MembershipRequest {
                operation_id: "retiring-snapshot-participant-remove".into(),
                conversation_id: f.cid.clone(),
                expected_revision: membership.revision,
                change: MembershipAction::Remove {
                    participant_id: retired_participant,
                    reason: None,
                },
            },
        )
        .unwrap();
    let proof = f.admit(&request).unwrap();
    let page = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&proof))
        .unwrap();
    assert!(!page.items.iter().any(|item| matches!(item,
        connect_protocol::events::SnapshotItem::Participant(member)
            if member.identity_id == retired_identity)));
}

#[test]
fn snapshot_page_planning_reuses_only_the_exact_frozen_page() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let first = f
        .store
        .conversation_snapshot(
            &f.user,
            &f.cid,
            connect_protocol::events::SnapshotQuery {
                page: None,
                limit: Some(1),
            },
        )
        .unwrap();
    let query = connect_protocol::events::SnapshotQuery {
        page: Some(first.next.clone().unwrap()),
        limit: Some(1),
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let before = crate::events::snapshot_capture_count();
    let proof = f.admit(&request).unwrap();
    let page = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&proof))
        .unwrap();
    assert_eq!(crate::events::snapshot_capture_count(), before);
    assert_eq!(page.snapshot_id, first.snapshot_id);
    assert_eq!(page.cursor, first.cursor);
    assert!(matches!(page.items.as_slice(),
        [connect_protocol::events::SnapshotItem::Participant(member)]
            if member.identity_id == f.identity));
}

#[test]
fn authorized_snapshot_completes_while_primary_sql_unit_is_owned_elsewhere() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let query = connect_protocol::events::SnapshotQuery::default();
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    let baseline = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
        .unwrap();
    assert!(!baseline.items.is_empty());
    let (finished, observed) = std::sync::mpsc::sync_channel(1);
    let primary = f.store.connection().unwrap();
    let primary_changes = primary.total_changes();
    let (completed_while_owned, primary_unchanged, result) = std::thread::scope(|workers| {
        let attempt = workers.spawn(|| {
            let result =
                f.store
                    .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&proof));
            let _ = finished.send(());
            result
        });
        let completed = observed.recv_timeout(Duration::from_secs(1)).is_ok();
        // Always release/join the original call before the intended old failure.
        let primary_unchanged = primary.total_changes() == primary_changes;
        drop(primary);
        (completed, primary_unchanged, attempt.join().unwrap())
    });
    let result = result.unwrap();
    assert!(primary_unchanged);
    assert!(proof.current());
    assert_eq!(result.conversation_id, baseline.conversation_id);
    assert_eq!(result.revision, baseline.revision);
    assert_eq!(result.items, baseline.items);
    assert!(
        completed_while_owned,
        "a valid public snapshot waited on the unrelated primary SQL mutex"
    );
}

#[test]
fn four_current_snapshot_transactions_are_independent_and_saturation_preserves_original_wait() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let query = connect_protocol::events::SnapshotQuery::default();
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    let baseline = f
        .store
        .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
        .unwrap();
    {
        let reader = f.store.snapshot_reader.take(None).unwrap();
        let error = reader
            .execute_batch("CREATE TABLE snapshot_reader_must_never_write(value INTEGER)")
            .unwrap_err();
        assert!(
            matches!(error, rusqlite::Error::SqliteFailure(code, _) if code.code == rusqlite::ErrorCode::ReadOnly)
        );
    }
    let (entered, observed) = std::sync::mpsc::channel();
    let mut releases = Vec::new();
    let (entered_count, saturated, expired_code, cancelled_code, results, no_peer_result) =
        std::thread::scope(|workers| {
            let mut attempts = Vec::new();
            for _ in 0..4 {
                let entered = entered.clone();
                let (release, resumed) = std::sync::mpsc::sync_channel(1);
                releases.push(release);
                let query = query.clone();
                let f = &f;
                let proof = &proof;
                attempts.push(workers.spawn(move || {
                    crate::events::snapshot_test_probe::with_checkpoint(
                        move || {
                            let _ = entered.send(());
                            let _ = resumed.recv_timeout(Duration::from_secs(3));
                        },
                        || {
                            f.store.conversation_snapshot_with_peer(
                                &f.user,
                                &f.cid,
                                query,
                                Some(proof),
                            )
                        },
                    )
                }));
            }
            let mut entered_count = 0;
            for _ in 0..4 {
                if observed.recv_timeout(Duration::from_secs(1)).is_ok() {
                    entered_count += 1;
                } else {
                    break;
                }
            }
            let saturated = if entered_count == 4 {
                Some(f.store.conversation_snapshot_with_peer(
                    &f.user,
                    &f.cid,
                    query.clone(),
                    Some(&proof),
                ))
            } else {
                None
            };
            // All four original SQL owners are visibly parked. These calls
            // exercise actual expiry/cancellation before any owner is released.
            let (expired_code, cancelled_code) = if entered_count == 4 {
                let wait = crate::AuthorityWait::new(Duration::from_millis(20));
                let expired = f
                    .store
                    .snapshot_reader
                    .take(Some(&wait))
                    .err()
                    .map(|error| error.code);
                let cancelled = crate::AuthorityWait::new(Duration::from_secs(1));
                cancelled.cancel();
                let cancelled = f
                    .store
                    .snapshot_reader
                    .take(Some(&cancelled))
                    .err()
                    .map(|error| error.code);
                (expired, cancelled)
            } else {
                (None, None)
            };
            let no_peer = if entered_count == 4 {
                let query = query.clone();
                let f = &f;
                Some(workers.spawn(move || f.store.conversation_snapshot(&f.user, &f.cid, query)))
            } else {
                None
            };
            // Release actual owners even if setup was incomplete. The no-peer
            // caller retains its original AuthorityWait; release renews no budget.
            std::thread::sleep(Duration::from_millis(20));
            for release in &releases {
                let _ = release.send(());
            }
            let results = attempts
                .into_iter()
                .map(|owner| owner.join().unwrap())
                .collect::<Vec<_>>();
            let no_peer_result = no_peer.map(|owner| owner.join().unwrap());
            (
                entered_count,
                saturated,
                expired_code,
                cancelled_code,
                results,
                no_peer_result,
            )
        });
    // Preserve every returned worker error before the setup-count oracle.
    // This is numeric/status evidence, not inferred from a missing checkpoint.
    for (index, result) in results.iter().enumerate() {
        eprintln!(
            "snapshot-pool returned index={index} ok={} code={}",
            result.is_ok(),
            result
                .as_ref()
                .err()
                .map(|error| error.code.as_str())
                .unwrap_or("ok")
        );
    }
    assert_eq!(
        entered_count, 4,
        "four genuine authorized snapshot transactions must coexist"
    );
    assert!(matches!(saturated, Some(Err(ref error)) if error.code == "authority-busy"));
    assert_eq!(expired_code.as_deref(), Some("authority-busy"));
    assert_eq!(cancelled_code.as_deref(), Some("cancelled"));
    for result in results {
        assert_eq!(result.unwrap().items, baseline.items);
    }
    assert_eq!(no_peer_result.unwrap().unwrap().items, baseline.items);
    assert!(proof.current());
}

#[test]
fn borrowed_runtime_snapshot_cannot_complete_or_page_after_actual_owner_retires() {
    let f = Fixture::new(300);
    let _host = f.store.session_host_for_test();
    let owner = f.store.require_runtime_owner().unwrap();
    let borrowed = Store::open_with_ownership(f.store.path(), Limits::default(), &owner).unwrap();
    let query = connect_protocol::events::SnapshotQuery {
        page: None,
        limit: Some(1),
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: query.clone(),
    };
    let proof = f.admit(&request).unwrap();
    let baseline = borrowed
        .conversation_snapshot_with_peer(&f.user, &f.cid, query.clone(), Some(&proof))
        .unwrap();
    let next = baseline
        .next
        .clone()
        .expect("actual snapshot must have a second page");
    let (entered, observed) = std::sync::mpsc::sync_channel(1);
    let (release, resumed) = std::sync::mpsc::sync_channel(1);
    let (entered_actual_snapshot, result) = std::thread::scope(|workers| {
        let attempt = workers.spawn(|| {
            crate::events::snapshot_test_probe::with_checkpoint(
                move || {
                    let _ = entered.send(());
                    let _ = resumed.recv_timeout(Duration::from_secs(2));
                },
                || {
                    borrowed.conversation_snapshot_with_peer(
                        &f.user,
                        &f.cid,
                        query.clone(),
                        Some(&proof),
                    )
                },
            )
        });
        let entered_actual_snapshot = observed.recv_timeout(Duration::from_secs(1)).is_ok();
        if entered_actual_snapshot {
            owner.retire();
        }
        // Release/join the SAME authorized SQL snapshot before every oracle.
        let _ = release.send(());
        (entered_actual_snapshot, attempt.join().unwrap())
    });
    assert!(entered_actual_snapshot);
    assert!(matches!(result, Err(ref error) if error.code == "forbidden"));
    assert_eq!(
        borrowed
            .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&proof))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        borrowed
            .conversation_snapshot(
                &f.user,
                &f.cid,
                connect_protocol::events::SnapshotQuery {
                    page: Some(next),
                    limit: Some(1)
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn signed_page_admission_refuses_new_sources_until_the_same_request_is_resubmitted() {
    thread_local! {
        static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        if sql.contains("LEFT JOIN issued_signing_bindings b") {
            READS.set(READS.get() + 1);
        }
    }

    for resume in [false, true] {
        let f = Fixture::new(300);
        let _host = f.store.session_host_for_test();
        let mut request = f.request.clone();
        request.command = if resume {
            let mut command = subscription(&f, 30);
            let first = f
                .store
                .conversation_events(&f.user, &f.cid, command.query.clone())
                .unwrap();
            command.query.after = Some(first.cursor);
            command.query.lease = first.lease;
            PeerCommand::Subscription(command)
        } else {
            PeerCommand::Snapshot {
                conversation_id: f.cid.clone(),
                query: Default::default(),
            }
        };
        let newcomer = f.store.create_identity("new-page-source").unwrap().id;
        let change = Operation::Membership {
            request: MembershipRequest {
                operation_id: "add-page-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.user, &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::Add {
                    identity_id: newcomer.clone(),
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        };
        // Commit a real membership change only once the signed reader has
        // discovered its sources and is blocked on this exact writer.
        let writer = f
            .store
            .operation_authority(&f.admin, &change, None)
            .unwrap();
        let store = f.store.clone();
        let admin = f.admin.clone();
        let before = crate::events::snapshot_capture_count();
        f.store.connection().unwrap().trace(Some(trace));
        READS.set(0);
        SIGNED_BINDING_READS.set(0);
        let refused = crate::authority_fences::with_waited_lock_probe(
            move || {
                store
                    .execute_authority_mutation(&admin, &change, &writer)
                    .unwrap();
            },
            || f.admit(&request),
        );
        f.store.connection().unwrap().trace(None);
        assert_eq!(refused.unwrap_err(), crate::events::admission::changed());
        assert_eq!(
            (SIGNED_BINDING_READS.get(), READS.get()),
            (2, 0),
            "discovery and one signed recheck"
        );
        assert_eq!(crate::events::snapshot_capture_count(), before);

        let fresh = f.admit(&request).unwrap();
        assert!(f.store.authority_covers(
            &fresh._scopes,
            &[AuthorityScope::identity(&newcomer, AuthorityMode::Read).unwrap()]
        ));
        match request.command {
            PeerCommand::Snapshot { query, .. } => {
                let page = f
                    .store
                    .conversation_snapshot_with_peer(&f.user, &f.cid, query, Some(&fresh))
                    .unwrap();
                assert!(page.items.iter().any(|item| matches!(item,
                    connect_protocol::events::SnapshotItem::Participant(member)
                        if member.identity_id == newcomer)));
            }
            PeerCommand::Subscription(command) => {
                let page = f
                    .store
                    .conversation_events_with_peer(&f.user, &command, &fresh)
                    .unwrap();
                assert!(!page.resync_required && !page.events.is_empty());
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn delegated_live_resumes_only_with_the_delivering_credentials_lease() {
    let f = Fixture::with_scope(300, Scope::operator());
    let _host = f.store.session_host_for_test();
    let (request, command) = delegated_subscription(&f);
    let other = f
        .store
        .conversation_events(&f.admin, &f.cid, command.query.clone())
        .unwrap();
    let initial = f.admit(&request).unwrap();
    let (first, source) = f
        .store
        .start_peer_subscription(&f.user, &command, &initial)
        .unwrap();
    let source = source.unwrap();
    drop(initial);
    let mut foreign = request.clone();
    let PeerCommand::Subscription(changed) = &mut foreign.command else {
        unreachable!()
    };
    changed.query.after = Some(first.cursor);
    changed.query.lease = Some(other.lease.unwrap());
    assert!(matches!(f.admit(&foreign), Err(e) if e.code == "forbidden"));
    f.store
        .execute(
            &f.user,
            &Operation::Send {
                request_id: "fresh-delegated".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text_all("next page"),
            },
        )
        .unwrap();
    let next = f
        .store
        .read_peer_subscription(&source, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert!(!next.terminal && !next.page.resync_required);
    assert_eq!(next.page.events.len(), 1);
    assert!(next.proof.current());
    let continuation = next.next.clone();
    drop(next);
    let empty = f
        .store
        .read_peer_subscription(&continuation, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert!(!empty.terminal && empty.page.events.is_empty());
}

impl Fixture {
    /// Binding the second credential must publish the same key through the
    /// live provisioning writer. A historical row cannot grant authority.
    fn bind_admin(&self) {
        let tenant = self
            .store
            .credential_metadata(&self.user)
            .unwrap()
            .tenant_id;
        let key = self
            .store
            .resolve_peer_signing_key(&self.user, &tenant, "key", "EdDSA")
            .unwrap();
        let grant = ProvisioningCommand::SigningKey {
            operation_id: "bind-administrator".into(),
            identity_id: key.identity_id,
            credential_id: self.admin.clone(),
            device_id: key.device_id,
            key_id: "key".into(),
            algorithm: key.algorithm,
            public_key: URL_SAFE_NO_PAD.encode(key.public_key),
            not_before: key.not_before,
            expires_at: key.expires_at,
            expected_revision: Some(0),
        };
        let result = self.store.execute_provisioning(&self.admin, grant).unwrap();
        assert!(matches!(
            result,
            ProvisioningOutcome::SigningKey {
                revision: 1,
                revoked: false,
                ..
            }
        ));
        assert!(self
            .store
            .resolve_peer_signing_key(&self.admin, &tenant, "key", "EdDSA")
            .is_ok());
    }
}

#[test]
fn installed_peer_device_inspection_refuses_unknown_and_revoked_claims_without_sql() {
    thread_local! {
        static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    let f = Fixture::new(300);
    let inspect = |credential: &str, device: &PeerDeviceClaim| {
        f.store
            .connection()
            .unwrap()
            .trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
        STATEMENTS.set(0);
        let result = f.store.inspect_peer_device(credential, device);
        f.store.connection().unwrap().trace(None);
        assert_eq!(STATEMENTS.get(), 0);
        result
    };
    let device = &f.request.device;
    let valid = inspect(&f.user, device).unwrap();
    assert_eq!(valid.actor.identity_id, f.identity);
    assert_eq!(valid.actor.credential_id, f.user);
    for field in 0..3 {
        let mut wrong = device.clone();
        match field {
            0 => wrong.id = "missing-device".into(),
            1 => wrong.kind = "other".into(),
            _ => wrong.platform = "other".into(),
        }
        assert!(inspect(&f.user, &wrong).is_err_and(|e| e.code == "forbidden"));
    }
    let foreign = f.store.create_identity("another").unwrap().id;
    let sibling = f
        .store
        .issue(&foreign, Scope::operator(), crate::now() + 300)
        .unwrap();
    assert!(inspect(&sibling.id, device).is_err_and(|e| e.code == "forbidden"));
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeDevice {
                operation_id: "withdraw-device".into(),
                device_id: device.id.clone(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(inspect(&f.user, device).is_err());
    assert!(f.admit(&f.request).is_err());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &sibling.id)
        .unwrap();
    assert!(inspect(&sibling.id, device).is_err_and(|e| e.code == "unauthorized"));
}
