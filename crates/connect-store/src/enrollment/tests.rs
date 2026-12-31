#![allow(clippy::unwrap_used)]
use super::*;
use crate::changed_rows::Changed as _;
use crate::{authority_facts::retired_history, Scope, SCHEMA_VERSION};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use p256::ecdsa::signature::{RandomizedSigner, Signer};

#[derive(Clone)]
enum Key {
    Ed(ed25519_dalek::SigningKey),
    P256(p256::ecdsa::SigningKey),
}
impl Key {
    fn new(algorithm: SigningAlgorithm) -> Self {
        match algorithm {
            SigningAlgorithm::EdDSA => Self::Ed(ed25519_dalek::SigningKey::from_bytes(&[7; 32])),
            SigningAlgorithm::ES256 => {
                Self::P256(p256::ecdsa::SigningKey::from_slice(&[8; 32]).unwrap())
            }
        }
    }
    fn public(&self) -> String {
        URL_SAFE_NO_PAD.encode(match self {
            Self::Ed(k) => k.verifying_key().to_bytes().to_vec(),
            Self::P256(k) => k
                .verifying_key()
                .to_encoded_point(false)
                .as_bytes()
                .to_vec(),
        })
    }
    fn sign(&self, message: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode(match self {
            Self::Ed(k) => k.sign(message).to_bytes().to_vec(),
            Self::P256(k) => {
                let s: p256::ecdsa::Signature = k.sign_with_rng(&mut rand::rngs::OsRng, message);
                s.to_bytes().to_vec()
            }
        })
    }
}
struct Fixture {
    dir: tempfile::TempDir,
    store: Arc<Store>,
    admin: Actor,
    key: Key,
    request: EnrollmentRequest,
}
impl Fixture {
    fn new(algorithm: SigningAlgorithm, transport: EnrollmentTransport) -> Self {
        Self::setup(algorithm, transport, true)
    }
    fn setup(algorithm: SigningAlgorithm, transport: EnrollmentTransport, installed: bool) -> Self {
        Self::over(algorithm, transport, installed, |_| ())
    }
    /// `earlier` writes what the installation held before its owner opened it.
    fn over(
        algorithm: SigningAlgorithm,
        transport: EnrollmentTransport,
        installed: bool,
        earlier: impl FnOnce(&Store),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
        earlier(&store);
        let store = Arc::new(if installed {
            store.owned_for_test().unwrap()
        } else {
            // Import the original physical route before the first live grant.
            store
                .session_capacity(crate::runtime_transition_journal())
                .unwrap();
            store
        });
        let owner = store.create_identity("backend").unwrap().id;
        let target = store.create_identity("client").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let admin = store
            .authenticate(
                &store
                    .issue(&owner, Scope::operator(), crate::now() + 7200)
                    .unwrap()
                    .token,
            )
            .unwrap();
        let key = Key::new(algorithm);
        let browser = transport != EnrollmentTransport::Quic;
        let request = EnrollmentRequest {
            operation_id: "approve-original".into(),
            completion_operation_id: "claim-original".into(),
            identity_id: target,
            device: DeviceSpec {
                id: "device-original".into(),
                kind: if browser { "browser" } else { "desktop" }.into(),
                platform: "synthetic".into(),
            },
            key_id: "key-original".into(),
            algorithm,
            public_key: key.public(),
            transport,
            endpoint_address: if browser {
                "https://device.fixture.invalid/client"
            } else {
                "quic://device.fixture.invalid:4443"
            }
            .into(),
            capabilities: vec!["control".into(), "data".into()],
            browser_origin: browser.then(|| "https://app.fixture.invalid".into()),
            operations: vec!["send".into(), "operation.get".into()],
            recipients: vec![peer],
            credential_expires_at: crate::now() + 600,
            challenge_expires_at: crate::now() + 300,
        };
        Self {
            dir,
            store,
            admin,
            key,
            request,
        }
    }
    fn reopen(&mut self) {
        let path = self.store.path().to_owned();
        // Release the installation before its successor opens it.
        self.store = Arc::new(Store::open_administration(&path, Default::default()).unwrap());
        self.store = Arc::new(Store::open_owned_for_test(&path, Default::default()).unwrap());
    }
    fn offer(&self) -> EnrollmentOffer {
        self.store
            .approve_enrollment(&self.admin.credential_id, self.request.clone())
            .unwrap()
            .outcome()
            .unwrap()
            .clone()
    }
    fn claim(&self, offer: &EnrollmentOffer) -> EnrollmentClaim {
        EnrollmentClaim {
            operation_id: offer.request.completion_operation_id.clone(),
            enrollment_id: offer.enrollment_id.clone(),
            identity_id: offer.request.identity_id.clone(),
            device_id: offer.request.device.id.clone(),
            endpoint_id: offer.endpoint_id.clone(),
            key_id: offer.request.key_id.clone(),
            transport: offer.request.transport,
            browser_origin: offer.request.browser_origin.clone(),
            challenge: offer.challenge.clone(),
            signature: self.key.sign(&offer.proof_message().unwrap()),
        }
    }
    fn complete(&self, offer: &EnrollmentOffer) -> EnrollmentCredential {
        self.store
            .claim_enrollment(self.claim(offer), offer.request.browser_origin.as_deref())
            .unwrap()
            .outcome()
            .unwrap()
            .clone()
    }
    /// What the mounted owner has issued. With an owner no enrollment writes a
    /// row, so an unchanged row count proves nothing.
    fn counts(&self) -> (u64, u64, u64, u64, u64, u64) {
        let index =
            crate::operations::application::installed(&self.store.connection().unwrap()).unwrap();
        let (devices, endpoints, keys, bindings) = index.resources.counts_for_test();
        (
            index.credentials.count_for_test(),
            devices,
            endpoints,
            keys,
            bindings,
            index.count_for_test(),
        )
    }
    /// The enrollment as the owner holds it.
    fn row(&self, id: &str) -> Row {
        load(&self.store.connection().unwrap(), id).unwrap()
    }
    /// Change one copied installation behind its owner's back, then try to
    /// serve it. The same copy must open when nothing was changed.
    fn opens_after(&self, name: &str, change: impl FnOnce(&Connection)) -> Result<Store> {
        let copy = self.dir.path().join(name);
        self.store.backup(&copy).unwrap();
        let c = Connection::open(&copy).unwrap();
        change(&c);
        drop(c);
        Store::open_owned_for_test(&copy, Default::default())
    }
    fn rows(&self) -> (u64, u64, u64, u64, u64, u64) {
        self.store.connection().unwrap().query_row("SELECT (SELECT COUNT(*) FROM credentials),(SELECT COUNT(*) FROM devices),(SELECT COUNT(*) FROM endpoints),(SELECT COUNT(*) FROM peer_signing_keys),(SELECT COUNT(*) FROM credential_signing_keys),(SELECT COUNT(*) FROM operations)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).unwrap()
    }
}

#[test]
fn both_algorithms_and_all_transports_issue_one_bound_credential_and_recover_original() {
    for algorithm in [SigningAlgorithm::EdDSA, SigningAlgorithm::ES256] {
        for transport in [
            EnrollmentTransport::Quic,
            EnrollmentTransport::Webtransport,
            EnrollmentTransport::WssWebrtc,
        ] {
            let mut f = Fixture::new(algorithm, transport);
            let before = f.counts();
            let offer = f.offer();
            let approved = f.counts();
            assert_eq!(
                (approved.0, approved.1, approved.2, approved.3, approved.4),
                (before.0, before.1, before.2, before.3, before.4)
            );
            assert_eq!(approved.5, before.5 + 2);
            assert_eq!(f.offer(), offer);
            let value = f.complete(&offer);
            let count = f.counts();
            assert_eq!(
                count,
                (
                    before.0 + 1,
                    before.1 + 1,
                    before.2 + 1,
                    before.3 + 1,
                    before.4 + 1,
                    before.5 + 2
                )
            );
            let actor = f.store.authenticate(&value.credential.credential).unwrap();
            assert_eq!(actor.identity_id, f.request.identity_id);
            assert!(actor.permits("send"));
            assert!(!actor.permits("admin"));
            assert!(!actor.permits("credential.delegate"));
            assert_eq!(actor.expires_at, f.request.credential_expires_at);
            let key = f
                .store
                .resolve_peer_signing_key(
                    &actor.credential_id,
                    "tnt_default",
                    &f.request.key_id,
                    algorithm.as_str(),
                )
                .unwrap();
            assert_eq!(key.device_id, f.request.device.id);
            let binding = f
                .store
                .enrollment_credential_binding(&actor.credential_id)
                .unwrap()
                .unwrap();
            assert_eq!(binding.transport, transport);
            assert_eq!(binding.browser_origin, f.request.browser_origin);
            // The next installation of the same file recovers the original too.
            f.reopen();
            let recovered = f
                .store
                .claim_enrollment(f.claim(&offer), offer.request.browser_origin.as_deref())
                .unwrap();
            assert_eq!(recovered.outcome().unwrap(), &value);
            drop(recovered);
            assert_eq!(f.counts(), count);
            let c = f.store.connection().unwrap();
            let facts = c
                .prepare("SELECT CAST(body AS TEXT) FROM durable_journal_facts")
                .unwrap()
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            drop(c);
            // Approval, acceptance and completion each name this enrollment.
            assert_eq!(
                facts
                    .iter()
                    .filter(|text| text.contains(&offer.enrollment_id))
                    .count(),
                3
            );
            for text in facts {
                assert!(!text.contains(&offer.challenge));
                assert!(!text.contains(&value.credential.credential));
            }
            assert_eq!(format!("{value:?}"), "EnrollmentCredential(redacted)");
        }
    }
}

#[test]
fn stolen_challenge_without_device_key_exhausts_bounded_attempts_without_grant() {
    for algorithm in [SigningAlgorithm::EdDSA, SigningAlgorithm::ES256] {
        let f = Fixture::new(algorithm, EnrollmentTransport::Quic);
        let offer = f.offer();
        let before = f.counts();
        let mut stolen = f.claim(&offer);
        stolen.signature = URL_SAFE_NO_PAD.encode([0; 64]);
        for attempt in 1..=5 {
            assert!(f.store.claim_enrollment(stolen.clone(), None).is_err());
            let Row {
                state, attempts, ..
            } = f.row(&offer.enrollment_id);
            assert_eq!(attempts, attempt);
            assert_eq!(state, if attempt == 5 { "exhausted" } else { "pending" });
            assert_eq!(f.counts(), before);
        }
        assert!(f.store.claim_enrollment(f.claim(&offer), None).is_err());
        assert_eq!(f.counts(), before);
    }
}

#[test]
fn changed_targets_origin_or_logical_ids_cannot_claim_or_mutate_attempts() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::WssWebrtc);
    let offer = f.offer();
    let good = f.claim(&offer);
    let before = f.counts();
    for field in 0..8 {
        let mut bad = good.clone();
        match field {
            0 => bad.operation_id = "replacement".into(),
            1 => bad.endpoint_id = "foreign".into(),
            2 => bad.device_id = "foreign".into(),
            3 => bad.identity_id = "foreign".into(),
            4 => bad.key_id = "foreign".into(),
            5 => bad.transport = EnrollmentTransport::Webtransport,
            6 => bad.challenge = "b".repeat(64),
            _ => bad.browser_origin = Some("https://other.fixture.invalid".into()),
        };
        assert!(f
            .store
            .claim_enrollment(bad, offer.request.browser_origin.as_deref())
            .is_err());
        assert_eq!(f.counts(), before);
    }
    for origin in [None, Some("null"), Some("https://other.fixture.invalid")] {
        assert!(f.store.claim_enrollment(good.clone(), origin).is_err());
    }
    assert_eq!(f.row(&offer.enrollment_id).attempts, 0);
    f.complete(&offer);
}

#[test]
fn foreign_device_and_resource_collisions_roll_back_every_grant_row() {
    for approved_first in [false, true] {
        let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
        let foreign = f.store.create_identity("foreign").unwrap();
        let offer = approved_first.then(|| f.offer());
        f.store
            .execute_provisioning(
                &f.admin.credential_id,
                ProvisioningCommand::Endpoint {
                    operation_id: "foreign-device".into(),
                    identity_id: foreign.id,
                    device: f.request.device.clone(),
                    transport: EndpointTransport::Quic,
                    address: "quic://foreign.fixture.invalid:4444".into(),
                    capabilities: vec!["control".into()],
                    secret_ref: None,
                },
            )
            .unwrap();
        let before = f.counts();
        let Some(offer) = offer else {
            // The owner already knows whose device this is.
            assert_eq!(
                f.store
                    .approve_enrollment(&f.admin.credential_id, f.request.clone())
                    .unwrap_err()
                    .code,
                "conflict"
            );
            assert_eq!(f.counts(), before);
            continue;
        };
        assert_eq!(
            f.store
                .claim_enrollment(f.claim(&offer), None)
                .unwrap_err()
                .code,
            "conflict"
        );
        assert_eq!(f.counts(), before);
        let row = f.row(&offer.enrollment_id);
        assert_eq!((row.state.as_str(), row.attempts), ("pending", 0));
        assert!(row.credential.is_none());
    }
}

#[test]
fn approval_rechecks_issuer_scope_tenant_key_validity_and_original_namespace() {
    // No command creates a person in a second tenant. One comes only from rows
    // an installation already had when its owner first imported them.
    let f = Fixture::over(
        SigningAlgorithm::EdDSA,
        EnrollmentTransport::Quic,
        true,
        |store| {
            let id = store.create_identity("foreign-tenant-client").unwrap().id;
            let scope = AuthorityScope::identity(&id, AuthorityMode::Write).unwrap();
            let held = store.try_acquire_authority(&[scope]).unwrap();
            let c = store.connection_with_authority(&held).unwrap();
            c.execute("INSERT INTO tenants(id) VALUES('tnt_other')", [])
                .changed();
            c.execute(
                "UPDATE identities SET tenant_id='tnt_other' WHERE id=?1",
                [&id],
            )
            .changed();
        },
    );
    let foreign = crate::operations::application::installed(&f.store.connection().unwrap())
        .unwrap()
        .identities
        .person_for_test("foreign-tenant-client");
    assert_eq!(foreign.tenant_id, "tnt_other");
    let before = f.counts();
    for algorithm in [SigningAlgorithm::EdDSA, SigningAlgorithm::ES256] {
        let mut request = f.request.clone();
        request.algorithm = algorithm;
        request.public_key = URL_SAFE_NO_PAD.encode(if algorithm == SigningAlgorithm::EdDSA {
            vec![0; 32]
        } else {
            vec![4; 65]
        });
        assert!(f
            .store
            .approve_enrollment(&f.admin.credential_id, request)
            .is_err());
        assert_eq!(f.counts(), before);
    }
    let limited = f
        .store
        .issue(
            &f.admin.identity_id,
            Scope {
                operations: vec!["admin".into(), "send".into()],
                recipients: vec![f.request.identity_id.clone()],
            },
            crate::now() + 3600,
        )
        .unwrap();
    assert!(f
        .store
        .approve_enrollment(&limited.id, f.request.clone())
        .is_err());
    let mut cross_tenant = f.request.clone();
    cross_tenant.identity_id = foreign.id;
    let count = f.counts();
    assert!(f
        .store
        .approve_enrollment(&f.admin.credential_id, cross_tenant)
        .is_err());
    assert_eq!(f.counts(), count);
    let offer = f.offer();
    let after = f.counts();
    let other = f
        .store
        .issue(&f.admin.identity_id, Scope::operator(), crate::now() + 3600)
        .unwrap();
    let count = f.counts();
    assert_eq!(
        f.store
            .approve_enrollment(&other.id, f.request.clone())
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.counts(), count);
    let mut changed = f.request.clone();
    changed.credential_expires_at += 1;
    assert_eq!(
        f.store
            .approve_enrollment(&f.admin.credential_id, changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let ordinary = issue_request(&f.request);
    assert_eq!(
        f.store
            .issue_scoped_credential(&f.admin.credential_id, ordinary)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.counts().5, after.5);
    f.complete(&offer);
}

#[test]
fn expiry_refuses_new_claim_but_completed_original_can_recover_without_extending_expiry() {
    let mut f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    f.request.challenge_expires_at = crate::now() + 1;
    let offer = f.offer();
    let before = f.counts();
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        f.store
            .claim_enrollment(f.claim(&offer), None)
            .unwrap_err()
            .code,
        "gone"
    );
    assert_eq!(f.counts(), before);
    let mut f = Fixture::new(SigningAlgorithm::ES256, EnrollmentTransport::Quic);
    f.request.challenge_expires_at = crate::now() + 2;
    let offer = f.offer();
    let value = f.complete(&offer);
    let count = f.counts();
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(f.complete(&offer), value);
    assert_eq!(f.counts(), count);
}

#[test]
fn pending_and_completed_revocation_are_terminal_and_replay_is_current() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let offer = f.offer();
    let result = f
        .store
        .revoke_enrollment(
            &f.admin.credential_id,
            &offer.enrollment_id,
            "revoke-pending",
        )
        .unwrap()
        .outcome()
        .unwrap()
        .clone();
    assert!(result.credential_id.is_none());
    assert!(f.store.claim_enrollment(f.claim(&offer), None).is_err());
    assert_eq!(
        f.store
            .revoke_enrollment(
                &f.admin.credential_id,
                &offer.enrollment_id,
                "revoke-pending"
            )
            .unwrap()
            .outcome()
            .unwrap(),
        &result
    );
    let f = Fixture::new(SigningAlgorithm::ES256, EnrollmentTransport::WssWebrtc);
    let offer = f.offer();
    let value = f.complete(&offer);
    let revoked = f
        .store
        .revoke_enrollment(
            &f.admin.credential_id,
            &offer.enrollment_id,
            "revoke-completed",
        )
        .unwrap()
        .outcome()
        .unwrap()
        .clone();
    assert_eq!(
        revoked.credential_id.as_ref(),
        Some(&value.credential.credential_id)
    );
    assert!(f.store.authenticate(&value.credential.credential).is_err());
    assert!(f
        .store
        .claim_enrollment(f.claim(&offer), offer.request.browser_origin.as_deref())
        .is_err());
    assert!(f
        .store
        .enrollment_credential_binding(&value.credential.credential_id)
        .is_err());
    assert_eq!(
        f.store
            .revoke_enrollment(
                &f.admin.credential_id,
                &offer.enrollment_id,
                "revoke-completed"
            )
            .unwrap()
            .outcome()
            .unwrap(),
        &revoked
    );
}

/// Exercise the offer-specific lookup against the same current enrollment
/// metadata as the signed path, independently of Session eligibility.
fn offer_key(f: &Fixture, credential: &str, key: &str, algorithm: SigningAlgorithm) -> Result<()> {
    let device = crate::PeerDeviceClaim {
        id: f.request.device.id.clone(),
        kind: f.request.device.kind.clone(),
        platform: f.request.device.platform.clone(),
    };
    let c = f.store.connection()?;
    crate::authority_facts::steady(&c, |tx| {
        crate::peer_credentials::signed_credential(
            tx,
            credential,
            None,
            &device,
            key,
            algorithm.as_str(),
        )?;
        Ok(())
    })
}

#[test]
fn rotation_reuses_exact_endpoint_and_old_retirement_preserves_the_new_binding() {
    let mut f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let first = f.offer();
    let old = f.complete(&first);
    let old_id = &old.credential.credential_id;
    offer_key(&f, old_id, &first.request.key_id, first.request.algorithm).unwrap();
    f.request.operation_id = "approve-rotation".into();
    f.request.completion_operation_id = "claim-rotation".into();
    f.request.key_id = "key-rotation".into();
    f.key = Key::P256(p256::ecdsa::SigningKey::from_slice(&[11; 32]).unwrap());
    f.request.algorithm = SigningAlgorithm::ES256;
    f.request.public_key = f.key.public();
    let next = f.offer();
    assert_eq!(first.endpoint_id, next.endpoint_id);
    let new = f.complete(&next);
    assert_ne!(old.credential.credential, new.credential.credential);
    let new_id = &new.credential.credential_id;
    offer_key(&f, new_id, &next.request.key_id, next.request.algorithm).unwrap();
    assert!(offer_key(&f, new_id, &first.request.key_id, first.request.algorithm).is_err());
    assert!(offer_key(&f, old_id, &next.request.key_id, next.request.algorithm).is_err());
    f.store
        .revoke_enrollment(
            &f.admin.credential_id,
            &first.enrollment_id,
            "retire-original",
        )
        .unwrap();
    assert!(f.store.authenticate(&old.credential.credential).is_err());
    assert!(f.store.authenticate(&new.credential.credential).is_ok());
    assert!(offer_key(&f, old_id, &first.request.key_id, first.request.algorithm).is_err());
    offer_key(&f, new_id, &next.request.key_id, next.request.algorithm).unwrap();
    assert!(f
        .store
        .enrollment_credential_binding(&new.credential.credential_id)
        .unwrap()
        .is_some());
    assert_eq!(f.complete(&next), new);
    let check = |f: &Fixture| {
        assert_eq!(f.rows().2, 0, "rotation cannot recreate a legacy endpoint");
        let c = f.store.connection().unwrap();
        let index = crate::operations::application::installed(&c).unwrap();
        let rows = index
            .resources
            .participant_endpoints(&f.request.identity_id, 2)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, next.endpoint_id);
        assert_eq!(rows[0].device.spec.id, next.request.device.id);
    };
    check(&f);
    drop(f.store);
    f.store = Arc::new(
        Store::open_owned_for_test(&f.dir.path().join("state.sqlite3"), Default::default())
            .unwrap(),
    );
    check(&f);
    assert!(offer_key(&f, old_id, &first.request.key_id, first.request.algorithm).is_err());
    offer_key(&f, new_id, &next.request.key_id, next.request.algorithm).unwrap();
    assert_eq!(f.complete(&next), new);
}

#[test]
fn original_recovery_refuses_revoked_issuer_child_key_endpoint_and_tombstone() {
    for resource in ["issuer", "credential", "key", "endpoint", "tombstone"] {
        // Receipts expire only in history recorded before the owner was
        // installed; the other cases withdraw live, owner-issued state.
        let f = Fixture::setup(
            SigningAlgorithm::EdDSA,
            EnrollmentTransport::Quic,
            resource != "tombstone",
        );
        let issue = || {
            let offer = f.offer();
            let value = f.complete(&offer);
            (offer, value)
        };
        let (offer, value) = if resource == "tombstone" {
            retired_history::import(issue)
        } else {
            issue()
        };
        let mut _mounted = None;
        match resource {
            "issuer" => {
                f.store.revoke(&f.admin, &f.admin.credential_id).unwrap();
            }
            "credential" => {
                f.store
                    .revoke(&f.admin, &value.credential.credential_id)
                    .unwrap();
            }
            "key" => {
                f.store
                    .execute_provisioning(
                        &f.admin.credential_id,
                        ProvisioningCommand::RevokeSigningKey {
                            operation_id: "revoke-key".into(),
                            key_id: f.request.key_id.clone(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "endpoint" => {
                f.store
                    .execute_provisioning(
                        &f.admin.credential_id,
                        ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-endpoint".into(),
                            endpoint_id: offer.endpoint_id.clone(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            _ => {
                // This exact enrollment completion is issuer-owned and its
                // credential metadata is read under the enrolled subject too.
                let writer = f
                    .store
                    .acquire_authority(
                        &[
                            AuthorityScope::identity(&f.admin.identity_id, AuthorityMode::Write)
                                .unwrap(),
                            AuthorityScope::identity(&f.request.identity_id, AuthorityMode::Write)
                                .unwrap(),
                        ],
                        &AuthorityWait::new(Duration::from_secs(1)),
                    )
                    .unwrap();
                let c = f.store.connection_with_authority(&writer).unwrap();
                c.execute("UPDATE operations SET tombstoned=1,intent_json=NULL,result_json=NULL WHERE owner_id=?1 AND operation_id=?2",params![f.admin.identity_id,f.request.completion_operation_id]).changed();
                drop(c);
                drop(writer);
                _mounted = Some(crate::artifacts::bind_test_writer(
                    &f.store,
                    &[&f.admin.identity_id, &f.request.identity_id],
                ));
                assert!(f.store.has_session_journal());
                assert_eq!(
                    f.store
                        .claim_enrollment(f.claim(&offer), None)
                        .unwrap_err()
                        .code,
                    "gone"
                );
            }
        }
        let before = f.counts();
        assert!(
            f.store.claim_enrollment(f.claim(&offer), None).is_err(),
            "{resource}"
        );
        assert!(
            f.store
                .approve_enrollment(&f.admin.credential_id, f.request.clone())
                .is_err(),
            "{resource}"
        );
        assert_eq!(f.counts(), before);
    }
}

#[test]
fn protected_delivery_fence_excludes_revocation_until_owner_drops() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let offer = f.offer();
    let owned = f.store.claim_enrollment(f.claim(&offer), None).unwrap();
    let credential = owned.outcome().unwrap().credential.clone();
    let store = f.store.clone();
    let admin = f.admin.clone();
    let id = credential.credential_id.clone();
    let (sent, received) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        sent.send(store.revoke(&admin, &id)).unwrap();
    });
    assert!(received.recv_timeout(Duration::from_millis(150)).is_err());
    assert!(owned.current());
    assert!(f.store.authenticate(&credential.credential).is_ok());
    drop(owned);
    received
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    worker.join().unwrap();
    assert!(f.store.authenticate(&credential.credential).is_err());
}

#[test]
fn snapshot_includes_enrollment_and_unsupported_schema_is_never_implicitly_upgraded() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let before = f
        .store
        .backup(&f.dir.path().join("before.sqlite3"))
        .unwrap();
    let offer = f.offer();
    let approved = f
        .store
        .backup(&f.dir.path().join("approved.sqlite3"))
        .unwrap();
    assert_eq!(approved.schema, SCHEMA_VERSION);
    assert_ne!(before.digest, approved.digest);
    let value = f.complete(&offer);
    let completed = f
        .store
        .backup(&f.dir.path().join("completed.sqlite3"))
        .unwrap();
    assert_ne!(completed.digest, approved.digest);
    assert_eq!(
        Store::inspect_snapshot(&f.dir.path().join("completed.sqlite3")).unwrap(),
        completed
    );
    // The request and the decision are sealed. A copy changed in either is not
    // served; the same copy without a change is.
    f.opens_after("unchanged.sqlite3", |_| ()).unwrap();
    for (name, change) in [
        (
            "request.sqlite3",
            "json_set(CAST(body AS TEXT),'$.enrollment.approval_row.request.operations','[]')",
        ),
        (
            "decision.sqlite3",
            "json_set(CAST(body AS TEXT),'$.enrollment.approval_row.state','completed')",
        ),
    ] {
        let opened = f.opens_after(name, |c| {
            assert_eq!(
                c.execute(
                    &format!(
                        "UPDATE durable_journal_facts SET body=CAST({change} AS BLOB)
                         WHERE json_extract(CAST(body AS TEXT),
                            '$.enrollment.approval_row.id')=?1"
                    ),
                    [&offer.enrollment_id],
                )
                .unwrap(),
                1
            );
        });
        assert!(opened.is_err(), "{name}");
    }
    assert_eq!(f.complete(&offer), value);
    let copy = f.dir.path().join("old.sqlite3");
    f.store.backup(&copy).unwrap();
    let c = Connection::open(&copy).unwrap();
    c.pragma_update(None, "user_version", 114).unwrap();
    drop(c);
    assert!(Store::open_administration(&copy, Default::default()).is_err());
    assert_eq!(
        Connection::open(&copy)
            .unwrap()
            .pragma_query_value::<u32, _>(None, "user_version", |r| r.get(0))
            .unwrap(),
        114
    );
}

#[test]
fn bounded_pending_and_receipt_capacity_refuse_without_partial_approval() {
    let mut f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    for i in 0..32 {
        f.request.operation_id = format!("approve-{i}");
        f.request.completion_operation_id = format!("claim-{i}");
        f.request.key_id = format!("key-{i}");
        f.offer();
    }
    let before = f.counts();
    f.request.operation_id = "approve-overflow".into();
    f.request.completion_operation_id = "claim-overflow".into();
    f.request.key_id = "key-overflow".into();
    assert_eq!(
        f.store
            .approve_enrollment(&f.admin.credential_id, f.request.clone())
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(f.counts(), before);
    let mut limited = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    Arc::get_mut(&mut limited.store)
        .unwrap()
        .limits
        .operation_receipts = 1;
    let before = limited.counts();
    assert_eq!(
        limited
            .store
            .approve_enrollment(&limited.admin.credential_id, limited.request.clone())
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(limited.counts(), before);
    let c = limited.store.connection().unwrap();
    let index = crate::operations::application::installed(&c).unwrap();
    assert!(!index
        .enrollment_rows
        .reserved(&limited.request.key_id)
        .unwrap());
}

#[test]
fn late_key_collision_rolls_back_the_new_credential_after_endpoint_reuse() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    f.store
        .execute_provisioning(
            &f.admin.credential_id,
            ProvisioningCommand::Endpoint {
                operation_id: "prepare-device".into(),
                identity_id: f.request.identity_id.clone(),
                device: f.request.device.clone(),
                transport: EndpointTransport::Quic,
                address: f.request.endpoint_address.clone(),
                capabilities: f.request.capabilities.clone(),
                secret_ref: None,
            },
        )
        .unwrap();
    let offer = f.offer();
    let other = f
        .store
        .issue(
            &f.request.identity_id,
            Scope::messaging(f.request.recipients.clone()),
            crate::now() + 600,
        )
        .unwrap();
    let key = |operation: &str| ProvisioningCommand::SigningKey {
        operation_id: operation.into(),
        identity_id: f.request.identity_id.clone(),
        credential_id: other.id.clone(),
        device_id: f.request.device.id.clone(),
        key_id: f.request.key_id.clone(),
        algorithm: f.request.algorithm,
        public_key: f.request.public_key.clone(),
        not_before: crate::now(),
        expires_at: f.request.credential_expires_at,
        expected_revision: None,
    };
    let before = f.counts();
    // The approval reserves the key's name, so the collision is refused when
    // the other key arrives, not when the enrollment is claimed.
    assert_eq!(
        f.store
            .execute_provisioning(&f.admin.credential_id, key("late-key"))
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.counts(), before);
    assert!(f.row(&offer.enrollment_id).credential.is_none());
    let value = f.complete(&offer);
    let after = f.counts();
    // The endpoint and device already existed.
    assert_eq!(
        after,
        (
            before.0 + 1,
            before.1,
            before.2,
            before.3 + 1,
            before.4 + 1,
            before.5
        )
    );
    let resolve = |credential: &str| {
        f.store.resolve_peer_signing_key(
            credential,
            "tnt_default",
            &f.request.key_id,
            f.request.algorithm.as_str(),
        )
    };
    assert!(resolve(&value.credential.credential_id).is_ok());
    assert!(resolve(&other.id).is_err());

    // A key that exists first refuses the approval, with nothing issued.
    let g = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let first = g.offer();
    g.complete(&first);
    let mut again = g.request.clone();
    again.operation_id = "approve-same-key".into();
    again.completion_operation_id = "claim-same-key".into();
    let before = g.counts();
    assert_eq!(
        g.store
            .approve_enrollment(&g.admin.credential_id, again)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(g.counts(), before);
}

#[test]
fn enrolled_metadata_origin_and_exact_key_remain_current_after_endpoint_revocation() {
    for algorithm in [SigningAlgorithm::EdDSA, SigningAlgorithm::ES256] {
        let f = Fixture::new(algorithm, EnrollmentTransport::Webtransport);
        let issued = f.complete(&f.offer());
        let id = &issued.credential.credential_id;
        let origin = f.request.browser_origin.as_deref();
        f.store.credential_metadata(id).unwrap();
        f.store
            .check_enrollment_http_bearer(&issued.credential.credential, origin)
            .unwrap();
        for wrong in [None, Some("https://other.fixture.invalid")] {
            assert!(f
                .store
                .check_enrollment_http_bearer(&issued.credential.credential, wrong)
                .is_err());
        }
        assert!(f
            .store
            .check_unbound_enrollment_bearer(&issued.credential.credential)
            .is_err());
        let control = f
            .store
            .issue(&f.admin.identity_id, Scope::operator(), crate::now() + 600)
            .unwrap();
        f.store
            .check_unbound_enrollment_bearer(&control.token)
            .unwrap();
        f.store
            .execute_provisioning(
                &f.admin.credential_id,
                ProvisioningCommand::SigningKey {
                    operation_id: "attach-other-key".into(),
                    identity_id: f.request.identity_id.clone(),
                    credential_id: id.clone(),
                    device_id: f.request.device.id.clone(),
                    key_id: "other-active-key".into(),
                    algorithm,
                    public_key: f.key.public(),
                    not_before: crate::now() - 1,
                    expires_at: issued.credential.expires_at,
                    expected_revision: None,
                },
            )
            .unwrap();
        let tenant = f.store.credential_metadata(id).unwrap().tenant_id;
        offer_key(&f, id, &f.request.key_id, algorithm).unwrap();
        assert_eq!(
            offer_key(&f, id, "other-active-key", algorithm)
                .unwrap_err()
                .code,
            "forbidden"
        );
        f.store
            .resolve_peer_signing_key(id, &tenant, &f.request.key_id, algorithm.as_str())
            .unwrap();
        assert!(f
            .store
            .resolve_peer_signing_key(id, &tenant, "other-active-key", algorithm.as_str())
            .is_err());
        let mut peer = crate::PeerAuthorityRequest {
            credentials: vec![id.clone()],
            device: crate::PeerDeviceClaim {
                id: f.request.device.id.clone(),
                kind: f.request.device.kind.clone(),
                platform: f.request.device.platform.clone(),
            },
            key_id: f.request.key_id.clone(),
            algorithm: algorithm.as_str().into(),
            command: crate::PeerCommand::Binding,
        };
        drop(
            f.store
                .admit_peer_authority(&peer, &crate::AuthorityWait::new(Duration::from_secs(2)))
                .unwrap(),
        );
        peer.key_id = "other-active-key".into();
        assert!(f
            .store
            .admit_peer_authority(&peer, &crate::AuthorityWait::new(Duration::from_secs(2)))
            .is_err());
        f.store.credential_metadata(id).unwrap();
        f.store
            .execute_provisioning(
                &f.admin.credential_id,
                ProvisioningCommand::RevokeEndpoint {
                    operation_id: "revoke-enrolled-endpoint".into(),
                    endpoint_id: issued.endpoint_id,
                    expected_revision: 0,
                },
            )
            .unwrap();
        assert!(f.store.credential_metadata(id).is_err());
        assert!(f
            .store
            .check_enrollment_http_bearer(&issued.credential.credential, origin)
            .is_err());
    }
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let issued = f.complete(&f.offer());
    f.store
        .check_enrollment_http_bearer(&issued.credential.credential, None)
        .unwrap();
    assert!(f
        .store
        .check_enrollment_http_bearer(
            &issued.credential.credential,
            Some("https://app.fixture.invalid")
        )
        .is_err());
}

#[test]
fn native_task_bearer_cannot_bypass_the_enrolled_parent_origin_ceiling() {
    use connect_protocol::{tasks::*, Operation, Outcome};
    let mut f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Webtransport);
    f.request.operations = vec![
        "create".into(),
        "send".into(),
        "task_create".into(),
        "task_grant".into(),
    ];
    let issued = f.complete(&f.offer());
    let id = &issued.credential.credential_id;
    let peer = f.request.recipients[0].clone();
    let Outcome::Conversation(room) = f
        .store
        .execute(
            id,
            &Operation::Create {
                request_id: "task-room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    peer.clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!("room");
    };
    let task = f
        .store
        .execute_task(
            id,
            &TaskRequest::new(TaskCommand::Create {
                request_id: "origin-task".into(),
                definition: TaskDefinition {
                    conversation_id: room.id,
                    scope: TaskScope {
                        sms_enrollments: vec![],
                        operations: vec![TaskPermission::Send],
                        recipients: vec![peer],
                    },
                    expires_at: crate::now() + 120,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap();
    let TaskOutcome::Record(task) = task else {
        panic!("task");
    };
    let grant = f
        .store
        .issue_local_task_grant(
            id,
            "origin-grant",
            &GrantDefinition {
                task_id: task.id,
                binding: InvocationBinding {
                    kind: InvocationKind::Native,
                    adapter: "fixture".into(),
                    external_id: "origin".into(),
                },
                operations: vec![TaskPermission::Send],
                expires_at: crate::now() + 60,
            },
        )
        .unwrap();
    f.store
        .check_enrollment_http_bearer(grant.expose_secret(), f.request.browser_origin.as_deref())
        .unwrap();
    for wrong in [None, Some("https://other.fixture.invalid")] {
        assert_eq!(
            f.store
                .check_enrollment_http_bearer(grant.expose_secret(), wrong)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    assert!(f
        .store
        .check_unbound_enrollment_bearer(grant.expose_secret())
        .is_err());
    // A grant that is no longer current is a missing credential, whatever
    // the Origin, and reads exactly like a grant that never existed.
    f.store.revoke_task_grant(id, &grant.grant.id).unwrap();
    let unknown = format!(
        "ctg1.00000000-0000-4000-8000-000000000000.{}",
        "00".repeat(32)
    );
    for origin in [
        f.request.browser_origin.as_deref(),
        None,
        Some("https://other.fixture.invalid"),
    ] {
        let revoked = f
            .store
            .check_enrollment_http_bearer(grant.expose_secret(), origin)
            .unwrap_err();
        assert_eq!(revoked.code, "unauthorized");
        assert_eq!(
            revoked,
            f.store
                .check_enrollment_http_bearer(&unknown, origin)
                .unwrap_err()
        );
    }
}

#[test]
fn pending_approval_birth_preserves_read_then_claim_releases_writer_before_delivery() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let scope = AuthorityScope::identity(&f.request.identity_id, AuthorityMode::Read).unwrap();
    let read = f.store.try_acquire_authority(&[scope.clone()]).unwrap();
    let approved = f
        .store
        .approve_enrollment(&f.admin.credential_id, f.request.clone())
        .unwrap();
    assert!(!f
        .store
        .authority_covers(&approved._authority, &[scope.write_scope()]));
    let offer = approved.outcome().unwrap().clone();
    drop(approved);
    let claim = f.claim(&offer);
    let store = f.store.clone();
    let owner = std::thread::spawn(move || store.claim_enrollment(claim, None));
    crate::authority_fences::test_wait_for_writer(&f.store, &scope.write_scope());
    assert!(read.covers(&[scope.clone()]));
    drop(read);
    let delivered = owner.join().unwrap().unwrap();
    assert!(f
        .store
        .authority_covers(&delivered._authority, &[scope.clone()]));
    assert!(!f
        .store
        .authority_covers(&delivered._authority, &[scope.write_scope()]));
    assert!(
        f.store.try_acquire_authority(&[scope.clone()]).is_ok(),
        "response may retain Read, never the mutation Writer"
    );
    let original = delivered.outcome().unwrap().clone();
    let before = f.counts();
    // Recovery while the first physical response is still owned must stay Read.
    let replay = f.store.claim_enrollment(f.claim(&offer), None).unwrap();
    assert_eq!(replay.outcome().unwrap(), &original);
    assert_eq!(f.counts(), before);
}

#[test]
fn committed_enrollment_survives_failed_reply_read_without_reissue_or_validity_renewal() {
    let f = Fixture::new(SigningAlgorithm::ES256, EnrollmentTransport::WssWebrtc);
    let offer = f.offer();
    let value = f.complete(&offer);
    let before = f.counts();
    let write = AuthorityScope::identity(&f.request.identity_id, AuthorityMode::Write).unwrap();
    let writer = f.store.try_acquire_authority(&[write]).unwrap();
    let error = f
        .store
        .enrollment_credential_delivery(
            &offer.enrollment_id,
            &value,
            value.credential.expires_at,
            &AuthorityWait::new(Duration::from_millis(1)),
        )
        .unwrap_err();
    assert_eq!(error.code, "authority-busy");
    drop(writer);
    assert_eq!(f.counts(), before);
    let recovered = f
        .store
        .enrollment_credential_delivery(
            &offer.enrollment_id,
            &value,
            value.credential.expires_at,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(recovered.outcome().unwrap(), &value);
    assert!(recovered.expires_at() <= value.credential.expires_at);
    drop(recovered);
    f.store
        .revoke(&f.admin, &value.credential.credential_id)
        .unwrap();
    assert!(f
        .store
        .enrollment_credential_delivery(
            &offer.enrollment_id,
            &value,
            value.credential.expires_at,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_err());
    let c = f.store.connection().unwrap();
    let record = crate::operations::application::find(
        &c,
        "tnt_default",
        &f.admin.identity_id,
        &f.request.completion_operation_id,
    )
    .unwrap()
    .unwrap();
    let original = crate::operations::application::row(&c, &record)
        .unwrap()
        .unwrap()
        .record;
    assert_eq!(
        original.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(
        original.result.unwrap()["credential_id"],
        value.credential.credential_id
    );
    drop(c);
    assert_eq!(f.counts(), before);
}

#[test]
fn pending_enrollment_birth_cannot_bind_existing_credential_or_forge_completed_origin() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let offer = f.offer();
    let before = f.counts();
    // The pending birth is sealed: nobody can write an existing credential into
    // it, or a second approval over it, and then have the copy served.
    f.opens_after("unchanged.sqlite3", |_| ()).unwrap();
    let forged = f.opens_after("completed.sqlite3", |c| {
        c.execute(
            "UPDATE durable_journal_facts SET body=CAST(json_set(CAST(body AS TEXT),
                '$.enrollment.decision',json(?2)) AS BLOB)
             WHERE json_extract(CAST(body AS TEXT),'$.enrollment.enrollment_id')=?1
               AND json_extract(CAST(body AS TEXT),'$.enrollment.decision')='accepted'",
            params![
                offer.enrollment_id,
                serde_json::json!({"completed":{"credential":f.admin.credential_id,
                    "device":f.request.device.id,"key":f.request.key_id}})
                .to_string()
            ],
        )
        .changed();
    });
    assert!(forged.is_err());
    let replaced = f.opens_after("replaced.sqlite3", |c| {
        c.execute(
            "INSERT INTO durable_journal_facts
             SELECT (SELECT max(seq)+1 FROM durable_journal_facts),tenant_k,conversation_k,
                session_k,subject_kind,subject_k,revision,kind,format_version,occurred_ms,actor_k,
                'approve-again',digest,(SELECT max(seq)+1 FROM durable_journal_facts),attempt_seq,
                terminal,body,ordinary_anchor FROM durable_journal_facts
             WHERE json_extract(CAST(body AS TEXT),'$.enrollment.approval_row.id')=?1",
            [&offer.enrollment_id],
        )
        .changed();
    });
    assert!(replaced.is_err());
    assert_eq!(f.counts(), before);
    let value = f.complete(&offer);
    let held = f
        .store
        .revoke_enrollment(
            &f.admin.credential_id,
            &offer.enrollment_id,
            "revoke-with-read-delivery",
        )
        .unwrap();
    let target = AuthorityScope::identity(&f.request.identity_id, AuthorityMode::Read).unwrap();
    assert!(f
        .store
        .authority_covers(&held._authority, &[target.clone()]));
    assert!(!f
        .store
        .authority_covers(&held._authority, &[target.write_scope()]));
    assert!(f.store.try_acquire_authority(&[target]).is_ok());
    assert_eq!(
        held.outcome().unwrap().credential_id.as_ref(),
        Some(&value.credential.credential_id)
    );
}

#[test]
fn human_consent_issuance_and_issuer_revocation_drain_exact_subject_readers() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let child = f.store.create_identity("delegated-subject").unwrap().id;
    // Consent authority comes only from legitimate human/operator issuance;
    // Enrollment intentionally cannot grant credential.delegate.
    let issuer = f.admin.credential_id.clone();
    let request = connect_protocol::user_delegation::UserDelegationRequest {
        operation_id: "original-human-consent".into(),
        identity_id: child.clone(),
        operations: vec!["send".into(), "operation.get".into()],
        recipients: vec![f.request.recipients[0].clone()],
        expires_at: f.request.credential_expires_at,
    };
    let issuer_scope = AuthorityScope::identity(&f.admin.identity_id, AuthorityMode::Read).unwrap();
    let issuer_read = f
        .store
        .try_acquire_authority(&[issuer_scope.clone()])
        .unwrap();
    let store = f.store.clone();
    let issuer_for_worker = issuer.clone();
    let original_request = request.clone();
    let (entered, waiting) = std::sync::mpsc::channel();
    let owner = std::thread::spawn(move || {
        crate::authority_fences::with_waited_lock_probe(
            move || {
                let _ = entered.send(());
            },
            || store.issue_user_delegation(&issuer_for_worker, original_request),
        )
    });
    let waited = waiting.recv_timeout(Duration::from_millis(500)).is_ok();
    let blocked = !owner.is_finished();
    drop(issuer_read);
    let issued = owner.join().unwrap();
    assert!(
        waited && blocked,
        "real consent must acquire issuer Write before SQL"
    );
    let issued = issued.unwrap();
    // No authority guard escapes this API; replay recovers the original receipt.
    assert!(f.store.try_acquire_authority(&[issuer_scope]).is_ok());
    let replay = f.store.issue_user_delegation(&issuer, request).unwrap();
    assert_eq!(replay.credential.id, issued.credential.id);
    assert_eq!(replay.credential.token, issued.credential.token);
    assert_eq!(replay.expires_at, issued.expires_at);
    assert!(f.store.authenticate(&issued.credential.token).is_ok());

    let child_scope = AuthorityScope::identity(&child, AuthorityMode::Read).unwrap();
    let child_read = f
        .store
        .try_acquire_authority(&[child_scope.clone()])
        .unwrap();
    let store = f.store.clone();
    let admin = f.admin.clone();
    let original_issuer = issuer.clone();
    let (entered, waiting) = std::sync::mpsc::channel();
    let owner = std::thread::spawn(move || {
        crate::authority_fences::with_waited_lock_probe(
            move || {
                let _ = entered.send(());
            },
            || store.revoke(&admin, &original_issuer),
        )
    });
    let waited = waiting.recv_timeout(Duration::from_millis(500)).is_ok();
    let blocked = !owner.is_finished();
    drop(child_read);
    let revoked = owner.join().unwrap();
    assert!(
        waited && blocked,
        "issuer revocation must drain actual delegated-subject IO"
    );
    revoked.unwrap();
    assert!(f.store.try_acquire_authority(&[child_scope]).is_ok());
    assert!(f.store.authenticate(&issued.credential.token).is_err());
    assert!(f.store.revalidate(&issuer).is_err());
    let count = crate::operations::application::installed(&f.store.connection().unwrap())
        .unwrap()
        .credentials
        .delegation_count()
        .unwrap();
    assert_eq!(
        count, 1,
        "original consent is never replayed as another grant"
    );
}

#[test]
fn enrollment_cannot_create_a_delegating_issuer_and_revokes_only_its_original_credential() {
    let mut f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let before = f.counts();
    f.request.operations.push("credential.delegate".into());
    let error = f
        .store
        .approve_enrollment(&f.admin.credential_id, f.request.clone())
        .unwrap_err();
    assert_eq!(error.code, "invalid-request");
    assert_eq!(
        f.counts(),
        before,
        "unsupported delegation approval must not create partial state"
    );
    f.request
        .operations
        .retain(|operation| operation != "credential.delegate");
    let offer = f.offer();
    let enrolled = f.complete(&offer);
    let child = f.store.create_identity("unrelated-subject").unwrap().id;
    let request = connect_protocol::user_delegation::UserDelegationRequest {
        operation_id: "enrollment-cannot-consent".into(),
        identity_id: child.clone(),
        operations: vec!["send".into()],
        recipients: f.request.recipients.clone(),
        expires_at: f.request.credential_expires_at,
    };
    let error = f
        .store
        .issue_user_delegation(&enrolled.credential.credential_id, request)
        .unwrap_err();
    assert_eq!(error.code, "forbidden");
    let child_scope = AuthorityScope::identity(&child, AuthorityMode::Read).unwrap();
    let unrelated = f
        .store
        .try_acquire_authority(&[child_scope.clone()])
        .unwrap();
    let revoked = f
        .store
        .revoke_enrollment(
            &f.admin.credential_id,
            &offer.enrollment_id,
            "revoke-nondelegating-enrollment",
        )
        .unwrap();
    assert!(revoked.outcome().unwrap().revoked);
    assert!(!f
        .store
        .authority_covers(&revoked._authority, &[child_scope]));
    drop(unrelated);
    drop(revoked);
    assert!(f
        .store
        .authenticate(&enrolled.credential.credential)
        .is_err());
    let count = crate::operations::application::installed(&f.store.connection().unwrap())
        .unwrap()
        .credentials
        .delegation_count()
        .unwrap();
    assert_eq!(
        count, 0,
        "no valid enrolled issuer can create this descendant"
    );
}

mod held_peer;

#[test]
fn installed_approval_and_completion_keep_originals_in_the_journal() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Webtransport);
    let _writer = crate::artifacts::bind_test_writer(
        &f.store,
        &[&f.admin.identity_id, &f.request.identity_id],
    );
    let receipts = || {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM durable_journal_facts WHERE subject_kind=?1",
                [connect_durable::session_journal::SUBJECT_PROVISIONING],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    let before = f.rows();
    let start = receipts();
    let offer = f.offer();
    assert_eq!(receipts(), start + 2);
    assert_eq!(f.offer().enrollment_id, offer.enrollment_id);
    let first = f.complete(&offer);
    assert_eq!(receipts(), start + 3);
    let issued = f.rows();
    assert_eq!(
        issued, before,
        "installed enrollment may only append journal facts"
    );
    let no_rows = || {
        f.store
            .connection()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM client_enrollments", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(no_rows(), 0);
    let replay = f.complete(&offer);
    assert_eq!(
        replay.credential.credential_id,
        first.credential.credential_id
    );
    assert_eq!(f.rows(), issued);
    assert_eq!(receipts(), start + 3);
    let token = &first.credential.credential;
    let owner = f.store.require_runtime_owner().unwrap();
    let pin = || {
        let (metadata, _) = f.store.admit_http_credential(token).unwrap();
        f.store
            .resolve_peer_signing_key(
                &metadata.actor.credential_id,
                "tnt_default",
                &f.request.key_id,
                f.request.algorithm.as_str(),
            )
            .unwrap();
        crate::peer_authority::credential_witness::session_http(&owner, &metadata).unwrap()
    };
    let directory = f.store.endpoint_directory().unwrap();
    assert!(directory.verified(&offer.endpoint_id).is_none());
    thread_local! {
        static BOOTSTRAP_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    BOOTSTRAP_READS.set(0);
    f.store.connection().unwrap().trace(Some(|sql| {
        if sql.contains("FROM credentials c JOIN identities i") {
            BOOTSTRAP_READS.set(BOOTSTRAP_READS.get() + 1);
        }
    }));
    let old = pin();
    f.store
        .execute_provisioning(
            &f.admin.credential_id,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-installed-endpoint".into(),
                endpoint_id: offer.endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "verified-enrollment".into(),
            },
        )
        .unwrap();
    f.store.connection().unwrap().trace(None);
    assert_eq!(BOOTSTRAP_READS.get(), 0);
    assert!(!old.current_in(&f.store));
    assert!(directory.verified(&offer.endpoint_id).is_some());
    let fresh = pin();
    assert!(fresh.current_in(&f.store));
    let revoke = || {
        f.store
            .revoke_enrollment(
                &f.admin.credential_id,
                &offer.enrollment_id,
                "installed-revoke",
            )
            .unwrap()
    };
    assert!(revoke().outcome().unwrap().revoked);
    assert!(!fresh.current_in(&f.store));
    assert!(revoke().outcome().unwrap().revoked);
    assert!(f.store.authenticate(&first.credential.credential).is_err());
    assert!(f
        .store
        .claim_enrollment(f.claim(&offer), offer.request.browser_origin.as_deref())
        .is_err());
    assert_eq!(receipts(), start + 5);
    assert_eq!(f.rows(), before);
    assert_eq!(no_rows(), 0);
}

#[test]
fn installed_child_preserves_enrollment_origin_and_immediate_key_loss() {
    for cold in [false, true] {
        let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Webtransport);
        let offer = f.offer();
        let bind = || {
            crate::artifacts::bind_test_writer(
                &f.store,
                &[&f.admin.identity_id, &f.request.identity_id],
            )
        };
        let (_writer, value) = if cold {
            let value = f.complete(&offer);
            (bind(), value)
        } else {
            let writer = bind();
            (writer, f.complete(&offer))
        };
        let token = &value.credential.credential;
        let id = &value.credential.credential_id;
        let live = crate::identity::direct::Directory::metadata(
            &f.store.connection().unwrap(),
            id,
            crate::now(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            live.enrollment.as_ref().unwrap().enrollment_id,
            offer.enrollment_id
        );
        let (metadata, ordinary) = f.store.admit_http_credential(token).unwrap();
        assert!(ordinary.is_none());
        assert_eq!(metadata.enrollment, live.enrollment);
        assert!(f
            .store
            .check_enrollment_http_bearer(token, offer.request.browser_origin.as_deref())
            .is_ok());
        assert!(f
            .store
            .check_enrollment_http_bearer(token, Some("https://elsewhere.invalid"))
            .is_err());
        let owner = f.store.require_runtime_owner().unwrap();
        let witness =
            crate::peer_authority::credential_witness::session_http(&owner, &metadata).unwrap();
        f.store
            .execute_provisioning(
                &f.admin.credential_id,
                ProvisioningCommand::RevokeSigningKey {
                    operation_id: "revoke-installed-key".into(),
                    key_id: f.request.key_id.clone(),
                    expected_revision: 0,
                },
            )
            .unwrap();
        assert!(!witness.current_in(&f.store));
        assert!(f.store.authenticate(token).is_err());
        assert!(f.store.admit_http_credential(token).is_err());
        assert!(crate::identity::lookup::task_issuer(
            &f.store.connection().unwrap(),
            id,
            crate::now()
        )
        .is_err());
    }
}

#[test]
fn installed_bad_claims_exhaust_one_original_without_creating_sql_parents() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let _writer = crate::artifacts::bind_test_writer(
        &f.store,
        &[&f.admin.identity_id, &f.request.identity_id],
    );
    let initial = f.rows();
    let offer = f.offer();
    let mut stolen = f.claim(&offer);
    stolen.signature = URL_SAFE_NO_PAD.encode([0; 64]);
    for attempt in 1..=5 {
        assert!(f.store.claim_enrollment(stolen.clone(), None).is_err());
        let c = f.store.connection().unwrap();
        let row = load(&c, &offer.enrollment_id).unwrap();
        assert_eq!(row.attempts, attempt);
        assert_eq!(row.state, if attempt < 5 { "pending" } else { "exhausted" });
        assert_eq!(
            c.query_row("SELECT count(*) FROM client_enrollments", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
    }
    assert!(f.store.claim_enrollment(f.claim(&offer), None).is_err());
    assert_eq!(initial, f.rows());
}

#[test]
fn enrollment_without_an_owner_is_refused_and_records_nothing() {
    let f = Fixture::setup(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic, false);
    let snapshot = || Store::inspect_snapshot(f.store.path()).unwrap();
    let refused = |result: Result<()>, before: &_| {
        assert_eq!(result.unwrap_err().code, "authority-unavailable");
        assert_eq!(&snapshot(), before);
    };
    let admin = &f.admin.credential_id;
    let before = snapshot();
    let approved = f.store.approve_enrollment(admin, f.request.clone());
    refused(approved.map(|_| ()), &before);

    // An offer from an earlier installation cannot be spent, burned by a bad
    // proof, or revoked until an owner is mounted.
    let offer = retired_history::import(|| f.offer());
    let before = snapshot();
    refused(
        f.store.claim_enrollment(f.claim(&offer), None).map(|_| ()),
        &before,
    );
    let mut forged = f.claim(&offer);
    forged.signature = Key::new(SigningAlgorithm::EdDSA).sign(b"another message");
    refused(f.store.claim_enrollment(forged, None).map(|_| ()), &before);
    let revoked = f
        .store
        .revoke_enrollment(admin, &offer.enrollment_id, "revoke-early");
    refused(revoked.map(|_| ()), &before);

    let _writer = crate::artifacts::bind_test_writer(
        &f.store,
        &[&f.admin.identity_id, &f.request.identity_id],
    );
    let child = f.complete(&offer).credential;
    assert!(f.store.authenticate(&child.credential).is_ok());
    f.store
        .revoke_enrollment(admin, &offer.enrollment_id, "revoke-early")
        .unwrap();
    assert!(f.store.authenticate(&child.credential).is_err());
}

/// A restart rebuilds the live credentials from the originals, both those
/// imported from before the owner was mounted and those the owner issued.
#[test]
fn restart_never_restores_an_enrolled_credential_of_a_revoked_endpoint_or_device() {
    for issued_by_owner in [false, true] {
        for revoked in [None, Some("endpoint"), Some("device")] {
            let case = format!("{revoked:?}, issued by owner: {issued_by_owner}");
            let mut f = Fixture::setup(
                SigningAlgorithm::EdDSA,
                EnrollmentTransport::Quic,
                issued_by_owner,
            );
            let issue = || {
                let offer = f.offer();
                let child = f.complete(&offer).credential;
                (offer, child)
            };
            let (offer, child) = if issued_by_owner {
                issue()
            } else {
                retired_history::import(issue)
            };
            f.reopen();
            assert!(f.store.authenticate(&child.credential).is_ok(), "{case}");
            if let Some(resource) = revoked {
                let command = if resource == "endpoint" {
                    ProvisioningCommand::RevokeEndpoint {
                        operation_id: "revoke-before-restart".into(),
                        endpoint_id: offer.endpoint_id.clone(),
                        expected_revision: 0,
                    }
                } else {
                    ProvisioningCommand::RevokeDevice {
                        operation_id: "revoke-before-restart".into(),
                        device_id: f.request.device.id.clone(),
                        expected_revision: 0,
                    }
                };
                f.store
                    .execute_provisioning(&f.admin.credential_id, command)
                    .unwrap();
            }
            f.reopen();
            let restored = crate::identity::direct::Directory::admission(
                &f.store.connection().unwrap(),
                &child.credential_id,
                crate::now(),
            )
            .unwrap();
            assert_eq!(restored.is_some(), revoked.is_none(), "{case}");
            assert_eq!(
                f.store.authenticate(&child.credential).is_ok(),
                revoked.is_none(),
                "{case}"
            );
        }
    }
}

#[test]
fn installed_rotation_uses_the_exact_bootstrap_route_and_denies_after_identity_loss() {
    let f = Fixture::setup(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic, false);
    assert!(!f.store.has_session_journal());
    let target = &f.request.identity_id;
    let old = f
        .store
        .issue(target, Scope::operator(), crate::now() + 600)
        .unwrap();
    let withdrawn = f
        .store
        .issue(target, Scope::operator(), crate::now() + 600)
        .unwrap();
    let parent = f
        .store
        .import_provisioning_for_test(
            &f.admin.credential_id,
            ProvisioningCommand::Endpoint {
                operation_id: "bootstrap-route".into(),
                identity_id: target.clone(),
                device: f.request.device.clone(),
                transport: EndpointTransport::Quic,
                address: f.request.endpoint_address.clone(),
                capabilities: f.request.capabilities.clone(),
                secret_ref: None,
            },
        )
        .unwrap();
    let connect_protocol::provisioning::ProvisioningOutcome::Endpoint { endpoint_id, .. } = parent
    else {
        panic!("expected endpoint")
    };
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.admin.identity_id, target]);
    let before = f.rows();
    f.store.revoke(&f.admin, &withdrawn.id).unwrap();
    f.store.revoke(&f.admin, &withdrawn.id).unwrap();
    assert!(f.store.authenticate(&withdrawn.token).is_err());
    let mut crossed = f.request.clone();
    crossed.device.platform = "other".into();
    assert!(f
        .store
        .approve_enrollment(&f.admin.credential_id, crossed)
        .is_err());
    let offer = f.offer();
    assert_eq!(offer.endpoint_id, endpoint_id);
    let child = f.complete(&offer);
    assert!(f.store.authenticate(&child.credential.credential).is_ok());
    assert!(f.store.authenticate(&old.token).is_ok());
    let revoke = || {
        f.store
            .execute_provisioning(
                &f.admin.credential_id,
                ProvisioningCommand::RevokeIdentity {
                    operation_id: "withdraw-bootstrap".into(),
                    identity_id: target.clone(),
                    expected_revision: 0,
                },
            )
            .unwrap()
    };
    let revoked = revoke();
    assert_eq!(revoke(), revoked);
    assert!(f.store.authenticate(&child.credential.credential).is_err());
    assert!(f.store.authenticate(&old.token).is_err());
    assert!(f.store.claim_enrollment(f.claim(&offer), None).is_err());
    assert_eq!(f.rows(), before);
    let c = f.store.connection().unwrap();
    let physical: (bool, bool, bool, String) = c
        .query_row(
            "SELECT i.revoked,c.revoked,d.revoked,e.verification_state FROM main.identities i
         JOIN main.credentials c ON c.identity_id=i.id JOIN main.devices d ON d.identity_id=i.id
         JOIN main.endpoints e ON e.device_id=d.id WHERE c.id=?1 AND e.id=?2",
            params![old.id, endpoint_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(physical, (false, false, false, "unverified".into()));
}

#[test]
fn installed_enrollment_history_binds_only_the_verified_child_at_the_attempt() {
    use crate::identity::History;
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Webtransport);
    let child = &f.request.identity_id;
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.admin.identity_id, child]);
    crate::identity::test_installation(f.store.path());
    let offer = f.offer();
    let result = f.complete(&offer);
    let id = &result.credential.credential_id;
    let latest = |c: &Connection| {
        c.query_row("SELECT max(seq) FROM durable_journal_facts", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    let completed = {
        let c = f.store.connection().unwrap();
        let seq = latest(&c);
        // The live directory already contains the grant. It cannot be used
        // as evidence for an earlier launch at the replay boundary.
        assert_eq!(
            crate::identity::grants::owner(&c, id).unwrap().as_ref(),
            Some(child)
        );
        let mut history = History::default();
        assert!(!history.matches_credential(&c, seq, id, child).unwrap());
        assert!(history.matches_credential(&c, seq + 1, id, child).unwrap());
        assert!(!history
            .matches_credential(&c, seq + 1, id, &f.admin.identity_id)
            .unwrap());
        seq
    };
    assert!(Store::inspect_file_credential(f.store.path(), &result.credential.credential).is_err());
    f.store
        .revoke_enrollment(
            &f.admin.credential_id,
            &offer.enrollment_id,
            "history-revoke",
        )
        .unwrap();
    let db = f.store.path().to_owned();
    drop(f.store);
    drop(writer);
    let c = Connection::open(db).unwrap();
    let revoked = latest(&c);
    assert!(revoked > completed);
    let mut history = History::default();
    assert!(history.matches_credential(&c, revoked, id, child).unwrap());
    assert!(!history
        .matches_credential(&c, revoked + 1, id, child)
        .unwrap());

    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET body=CAST(json_set(CAST(body AS TEXT),
         '$.enrollment.issued.identity', ?2) AS BLOB) WHERE seq=?1",
            params![completed, f.admin.identity_id],
        )
        .unwrap(),
        1
    );
    assert!(History::default().before(&c, completed + 1).is_err());
}

#[test]
fn mounted_approval_misses_and_retired_key_names_stay_in_the_runtime() {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    thread_local! { static LEGACY: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    {
        let mut c = f.store.connection().unwrap();
        c.trace(Some(|sql| {
            let sql = sql.trim_start().to_ascii_lowercase();
            if sql.starts_with("select")
                && (sql.contains("from client_enrollments")
                    || sql.contains("from peer_signing_keys")
                    || sql.contains("from operations where tenant_id"))
            {
                LEGACY.set(LEGACY.get() + 1);
            }
        }));
        LEGACY.set(0);
        assert!(matches!(load(&c,"missing"), Err(e) if e.code=="forbidden"));
    }
    let offer = f.offer();
    assert_eq!(f.offer().enrollment_id, offer.enrollment_id);
    f.store
        .revoke_enrollment(
            &f.admin.credential_id,
            &offer.enrollment_id,
            "withdraw-once",
        )
        .unwrap();
    let mut second = f.request.clone();
    second.operation_id = "second".into();
    second.completion_operation_id = "second-complete".into();
    assert_eq!(
        f.store
            .approve_enrollment(&f.admin.credential_id, second.clone())
            .unwrap_err()
            .code,
        "conflict"
    );
    second.key_id = "other-key".into();
    second.completion_operation_id = f.request.operation_id.clone();
    assert_eq!(
        f.store
            .approve_enrollment(&f.admin.credential_id, second)
            .unwrap_err()
            .code,
        "conflict"
    );
    f.store.connection().unwrap().trace(None);
    assert_eq!(LEGACY.get(), 0);
}

#[test]
fn endpoint_verification_never_rebinds_a_crossing_credential_withdrawal() {
    use crate::identity::direct::Directory;
    use crate::media_authorization::established::Key;
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Webtransport);
    let _writer = crate::artifacts::bind_test_writer(
        &f.store,
        &[&f.admin.identity_id, &f.request.identity_id],
    );
    let offer = f.offer();
    let child = f.complete(&offer);
    let (meta, _) = f
        .store
        .admit_http_credential(&child.credential.credential)
        .unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let old = crate::peer_authority::credential_witness::session_http(&owner, &meta).unwrap();
    assert!(old.current_in(&f.store));
    let staged = Directory::verifying_endpoint(
        &f.store.connection().unwrap(),
        &meta.actor.identity_id,
        &offer.endpoint_id,
    )
    .unwrap();

    // Invalidate the credential epoch while its directory entry is still
    // present. The separate endpoint commit must never renew that epoch.
    let changed = [Key::new("credential", &meta.actor.credential_id, None)]
        .into_iter()
        .collect();
    owner
        .credential_generations
        .invalidate(&changed, &Default::default(), &Default::default())
        .unwrap();
    assert!(!old.current_in(&f.store));
    f.store
        .execute_provisioning(
            &f.admin.credential_id,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-after-withdrawal".into(),
                endpoint_id: offer.endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "physical-ownership".into(),
            },
        )
        .unwrap();
    Directory::verified_endpoint(&f.store.connection().unwrap(), &offer.endpoint_id, staged)
        .unwrap();
    assert!(f
        .store
        .endpoint_directory()
        .unwrap()
        .verified(&offer.endpoint_id)
        .is_some());
    assert!(f
        .store
        .admit_http_credential(&child.credential.credential)
        .is_err());
}
