//! Signed owner target against actual activated source credentials. No
//! replacement is prepared, committed or looked up through the old tables.
use super::*;
use crate::{NativeMediaOrigin, PeerAuthorityRequest, RuntimeReplacement, RuntimeTarget};
use connect_protocol::connection_control::PreparedConnection;
use std::sync::Arc;

mod publication;

const CORE: &str = "replace-target-exact";

/// What a device needs to take over a call: it always hears it.
fn listener() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    scope
}

struct Scene {
    f: Fixture,
    source: Arc<NativeMediaOrigin>,
    retained: Arc<NativeMediaOrigin>,
    original: RuntimeReplacement,
    request: PeerAuthorityRequest,
    connection: PreparedConnection,
}

impl Scene {
    fn new() -> Self {
        Self::with_scope(listener())
    }

    fn with_scope(scope: Scope) -> Self {
        let (f, controller, endpoint, command, origins) = fixture_with_sources();
        let source = origins[0].clone();
        let retained = origins[1].clone();
        Self::from_parts(
            f,
            source,
            retained,
            scope,
            (controller, endpoint, command.operation_id),
            1,
        )
    }

    fn from_parts(
        f: Fixture,
        source: Arc<NativeMediaOrigin>,
        retained: Arc<NativeMediaOrigin>,
        scope: Scope,
        (controller, endpoint, operation): (String, String, String),
        retained_actor: usize,
    ) -> Self {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        use ring::signature::{Ed25519KeyPair, KeyPair};
        let key = format!("target-signing-key-{}", source.generation());
        let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let other = f
            .store
            .revalidate(&f.keys[retained_actor])
            .unwrap()
            .identity_id;
        // The fixture provisions the owner's real durable keys; use them.
        let durable_keys = f.store.identity_durable_keys(&owner).unwrap().keys.unwrap();
        let target = f.store.issue(&owner, scope, crate::now() + 600).unwrap();
        let generation = f
            .store
            .endpoint_directory()
            .unwrap()
            .verified(&endpoint)
            .unwrap();
        let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("successor-key-{}", source.generation()),
                    identity_id: owner.clone(),
                    credential_id: target.id.clone(),
                    device_id: generation.device.clone(),
                    key_id: key.clone(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                    not_before: crate::now() - 1,
                    expires_at: crate::now() + 600,
                    expected_revision: None,
                },
            )
            .unwrap();
        let original = RuntimeReplacement {
            tenant: generation.tenant.clone(),
            owner: owner.clone(),
            durable_keys,
            operation,
            record: "operation-record".into(),
            conversation: f.cid.clone(),
            session: source.session_id().into(),
            source: source.connection_id().into(),
            retained: retained.connection_id().into(),
            candidate: None,
            participant: source.participant_id().into(),
            epoch: source.membership_epoch(),
            initiator: owner,
            retained_owner: other,
            target: Some(RuntimeTarget {
                endpoint: endpoint.clone(),
                runtime_connection_id: CORE.into(),
                endpoint_revision: generation.revision,
                device: generation.device.clone(),
                route_owner: generation.route_owner.clone(),
                transport: generation.transport.clone(),
                generation: Some(generation.clone()),
                controller,
                controller_witness: None,
                expires_at: crate::now() + 90,
            }),
        };
        let mut intent = f.request(0, "owner-target").intent;
        intent.operation_id = original.operation.clone();
        intent.connection_id = format!("replacement_{}", original.record);
        intent.offer["replacement_preparation"] = json!({"profile":"connect-replacement-preparation-v1","operation_record_id":original.record});
        let connection = PreparedConnection {
            connection_id: intent.connection_id.clone(),
            conversation_id: f.cid.clone(),
            session_id: source.session_id().into(),
            participant_id: source.participant_id().into(),
            membership_epoch: source.membership_epoch(),
            endpoint_id: endpoint,
            generation: source.generation() + 1,
            revision: 1,
            state: "preparing".into(),
        };
        let request = PeerAuthorityRequest {
            credentials: vec![target.id],
            device: crate::PeerDeviceClaim {
                id: generation.device.clone(),
                kind: generation.device_kind.clone(),
                platform: generation.device_platform.clone(),
            },
            key_id: key,
            algorithm: "EdDSA".into(),
            command: crate::PeerCommand::NativeConnectionOffer(intent),
        };
        f.store.load_runtime_memberships().unwrap();
        Self {
            f,
            source,
            retained,
            original,
            request,
            connection,
        }
    }

    fn admit(&self) -> crate::PeerAuthorityGuard {
        self.f
            .store
            .admit_runtime_peer(
                &self.request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
                &self.original,
            )
            .unwrap()
    }

    /// The Session owner's published roster, for a change it must publish.
    fn roster(&self) -> crate::RuntimeRoster {
        self.f
            ._session_host
            .as_ref()
            .unwrap()
            .roster_before_removal(&self.f.keys[0], &self.f.cid, &self.original.session)
    }

    /// Change one person's Session role with the normal Session command.
    fn role(&self, operation: &str, participant: &str, role: &str) {
        use connect_protocol::session_control::{Action, Request};
        let store = &self.f.store;
        let session = &self.original.session;
        let revision = store
            .session_view(&self.f.keys[1], &self.f.cid, session)
            .unwrap()
            .topology_revision;
        let next = store
            .run_routed_session_command(
                &self.f.keys[0],
                Request {
                    operation_id: operation.into(),
                    conversation_id: self.f.cid.clone(),
                    session_id: session.clone(),
                    by_participant: None,
                    expected_revision: Some(revision),
                    action: Action::Role {
                        participant_id: participant.into(),
                        role: role.into(),
                    },
                },
            )
            .unwrap()
            .topology_revision;
        assert!(next > revision);
    }

    fn revoke(&self, id: &str) {
        let admin = self.f.store.revalidate(&self.f.admin).unwrap();
        self.f.store.revoke(&admin, id).unwrap();
    }
}

/// Install a private target using the same signed publication and authority
/// checks as public successors. The retained leg belongs to fixture member 2.
pub(super) async fn private(
    f: Fixture,
    source: Arc<NativeMediaOrigin>,
    retained: Arc<NativeMediaOrigin>,
    seal: &crate::NativePrivateConsultationSeal,
    parent: &str,
) -> (Fixture, Arc<NativeMediaOrigin>, PeerAuthorityRequest) {
    let controller = key(&f);
    let name = if source.runtime_successor_current().is_none() {
        "replacement"
    } else {
        "replacement-2"
    };
    let endpoint = endpoint(&f, vec!["audio".into()], name);
    let operation = format!("replace-private-{}", source.generation());
    let mut s = Scene::from_parts(
        f,
        source,
        retained,
        listener(),
        (controller, endpoint, operation),
        2,
    );
    s.original.target.as_mut().unwrap().runtime_connection_id =
        format!("{CORE}-{}", s.connection.generation);
    let origin = publication::confirm_private(&mut s, seal, parent).await;
    (s.f, origin, s.request)
}

/// The refusal names only the missing permission: the same scene with it is
/// admitted by every other test here.
#[test]
fn a_target_without_its_own_listen_permission_is_refused() {
    let scene = Scene::with_scope(Scope::collaboration(vec!["*".into()]));
    let refused = scene.f.store.admit_runtime_peer(
        &scene.request,
        &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        &scene.original,
    );
    assert_eq!(refused.err().unwrap().code, "forbidden");
}

#[test]
fn revocation_wakes_only_the_matching_installation_and_is_latched() {
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Wake, Waker};
    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let counter = Arc::new(Count::default());
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let scene = Scene::new();
    let unrelated = Scene::new();
    let grant = scene
        .f
        .store
        .runtime_target_witness(&scene.admit())
        .unwrap();
    let mut waiting = Box::pin(grant.invalidated());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    unrelated.revoke(&unrelated.original.target.as_ref().unwrap().controller);
    assert!(grant.current());
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    scene.revoke(&scene.original.target.as_ref().unwrap().controller);
    assert!(
        counter.0.load(Ordering::SeqCst) > 0,
        "exact waiter was not woken"
    );
    assert!(!grant.current());
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
    let mut late = Box::pin(grant.invalidated());
    assert!(
        late.as_mut().poll(&mut cx).is_ready(),
        "missed the earlier revocation"
    );
}

#[test]
fn only_the_exact_signed_admission_can_project_the_owner_successor_without_sql() {
    let scene = Scene::new();
    let store = &scene.f.store;
    let count = || {
        [
            "operations",
            "operation_effects",
            "native_replacements",
            "connections",
            "journal",
        ]
        .map(|table| scene.f.count(table))
    };
    let before = count();
    let proof = scene.admit();
    let released = proof.retained_custody_probe_for_test();
    let session = proof.runtime_session_witness().unwrap();
    let credentials = store.runtime_target_witness(&proof).unwrap();
    drop(proof);
    assert!(!released());
    let other = scene.admit();
    let other_credentials = store.runtime_target_witness(&other).unwrap();
    drop(other);
    let foreign = Fixture::new();
    let held = store.connection().unwrap();
    let make = |source: &NativeMediaOrigin,
                credentials: &crate::RuntimeCredentialWitness,
                plan: &PreparedConnection,
                core: &str| {
        store.runtime_successor_origin(source, credentials, &session, plan, core)
    };
    let c = &scene.connection;
    assert!(foreign
        .store
        .runtime_successor_origin(&scene.source, &credentials, &session, c, CORE)
        .is_err());
    assert!(make(&scene.source, &other_credentials, c, CORE).is_err());
    assert!(make(&scene.retained, &credentials, c, CORE).is_err());
    assert!(make(&scene.source, &credentials, c, "unreserved").is_err());
    for changed in [
        PreparedConnection {
            connection_id: "wrong".into(),
            ..c.clone()
        },
        PreparedConnection {
            conversation_id: "wrong".into(),
            ..c.clone()
        },
        PreparedConnection {
            session_id: "wrong".into(),
            ..c.clone()
        },
        PreparedConnection {
            participant_id: "wrong".into(),
            ..c.clone()
        },
        PreparedConnection {
            endpoint_id: "wrong".into(),
            ..c.clone()
        },
        PreparedConnection {
            membership_epoch: c.membership_epoch + 1,
            ..c.clone()
        },
        PreparedConnection {
            generation: c.generation + 1,
            ..c.clone()
        },
        PreparedConnection {
            revision: c.revision + 1,
            ..c.clone()
        },
        PreparedConnection {
            state: "active".into(),
            ..c.clone()
        },
    ] {
        assert!(make(&scene.source, &credentials, &changed, CORE).is_err());
    }
    let next = make(&scene.source, &credentials, c, CORE).unwrap();
    assert_eq!(next.offer_record_id(), scene.original.record);
    assert_eq!(next.runtime_connection_id(), CORE);
    assert_eq!(next.connection_id(), c.connection_id);
    assert_eq!(next.participant_id(), c.participant_id);
    assert_eq!(next.membership_epoch(), c.membership_epoch);
    assert_eq!(next.generation(), c.generation);
    assert_eq!(next.runtime_successor_current(), Some(true));
    assert_eq!(scene.source.runtime_successor_current(), None);
    let target = scene.original.target.as_ref().unwrap();
    let owner = &scene.original.initiator;
    assert!(next.runtime_successor_endpoint(owner, &c.endpoint_id, &target.device));
    assert!(!next.runtime_successor_endpoint("other", &c.endpoint_id, &target.device));
    assert!(!next.runtime_successor_endpoint(owner, "other", &target.device));
    assert!(!next.runtime_successor_endpoint(owner, &c.endpoint_id, "other"));
    drop(held);
    assert_eq!(count(), before);
    // Both are required before publication. Existing activated media
    // independently retains its own target generation afterwards.
    scene.revoke(&scene.original.target.as_ref().unwrap().controller);
    assert!(!credentials.current());
    assert!(make(&scene.source, &credentials, c, CORE).is_err());
    assert_eq!(next.runtime_successor_current(), Some(true));
    scene.revoke(&scene.request.credentials[0]);
    assert_eq!(next.runtime_successor_current(), Some(false));
}

#[test]
fn an_installed_origin_tracks_session_endpoint_key_and_installation_retirement() {
    for cause in [
        "session",
        "endpoint",
        "key",
        "owner",
        "expiry",
        "controller-expiry",
    ] {
        let mut scene = Scene::new();
        let short = crate::now() + 2;
        if cause == "controller-expiry" {
            scene.original.target.as_mut().unwrap().expires_at = short;
        }
        let mut proof = scene.admit();
        if cause == "expiry" {
            proof.limit_expiry(short).unwrap();
        }
        let store = &scene.f.store;
        let session = proof.runtime_session_witness().unwrap();
        let credentials = store.runtime_target_witness(&proof).unwrap();
        let next = store
            .runtime_successor_origin(
                &scene.source,
                &credentials,
                &session,
                &scene.connection,
                CORE,
            )
            .unwrap();
        drop(proof);
        assert_eq!(next.runtime_successor_current(), Some(true));
        match cause {
            "endpoint" => {
                store
                    .execute_provisioning(
                        &scene.f.admin,
                        ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-successor".into(),
                            endpoint_id: scene.connection.endpoint_id.clone(),
                            expected_revision: scene
                                .original
                                .target
                                .as_ref()
                                .unwrap()
                                .endpoint_revision,
                        },
                    )
                    .unwrap();
            }
            "key" => {
                store
                    .execute_provisioning(
                        &scene.f.admin,
                        ProvisioningCommand::RevokeSigningKey {
                            operation_id: "revoke-signing-key".into(),
                            key_id: scene.request.key_id.clone(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "session" => {
                let c = scene.f.change_fixture();
                assert_eq!(c.execute("UPDATE session_participants SET role='listener' WHERE session_id=?1 AND participant_id=?2",
                    params![scene.original.session,scene.original.participant]).unwrap(),1);
            }
            "owner" => store.require_runtime_owner().unwrap().retire(),
            _ => {
                let remaining = short * 1000 - chrono::Utc::now().timestamp_millis();
                if remaining > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(remaining as u64 + 1));
                }
                assert!(!credentials.current() && !session.current());
            }
        }
        assert_eq!(
            next.runtime_successor_current(),
            Some(cause == "controller-expiry"),
            "{cause}"
        );
    }
}

mod controller;

#[test]
fn a_generated_public_name_never_implies_an_explicit_candidate_claim() {
    let mut scene = Scene::new();
    assert!(!scene.source.runtime_claimed_candidate());
    for claimed in [false, true] {
        scene.original.candidate = claimed.then(|| scene.connection.connection_id.clone());
        let proof = scene.admit();
        let store = &scene.f.store;
        let next = store
            .runtime_successor_origin(
                &scene.source,
                &store.runtime_target_witness(&proof).unwrap(),
                &proof.runtime_session_witness().unwrap(),
                &scene.connection,
                CORE,
            )
            .unwrap();
        assert_eq!(next.runtime_claimed_candidate(), claimed);
    }
}

mod candidate;
