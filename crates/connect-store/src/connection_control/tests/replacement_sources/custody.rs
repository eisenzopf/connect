//! Controlled preparation custody only. Observations here are fixture facts,
//! never qualification of actual Core tickets, allocated media or phone calls.
use super::*;
use crate::{
    NativeReplacementOrigin, NativeReplacementPreparationAttempt,
    NativeReplacementPreparationLease, ReplacementConfirmation, ReplacementPreparationRequest,
};

pub(super) fn request() -> ReplacementPreparationRequest {
    ReplacementPreparationRequest {
        candidate_connection_id: "replacement-next".into(),
        participant_revision: 1,
        timeout_seconds: 60,
        telephone_policy: None,
        confirmation: ReplacementConfirmation::MediaOnly,
    }
}
pub(super) fn setup() -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementOrigin,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    setup_with_capabilities(vec!["audio".into()])
}
pub(super) fn setup_with_capabilities(
    capabilities: Vec<String>,
) -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementOrigin,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    let (f, key, _, command, sources) = fixture_with_source_capabilities(capabilities);
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_replacement_origin(&key, command.clone())
        .unwrap();
    (f, key, command, origin, sources)
}
pub(super) fn prepare(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[std::sync::Arc<crate::NativeMediaOrigin>],
) -> NativeReplacementPreparationLease {
    let read = f
        .store
        .try_native_replacement_preparation_read(
            origin,
            &crate::NativeReplacementSourceOrigin::Native(sources[0].clone()),
            &sources[1],
        )
        .unwrap();
    f.store
        .prepare_native_replacement(read, request())
        .unwrap()
        .unwrap()
}
pub(super) fn begin(
    f: &Fixture,
    lease: NativeReplacementPreparationLease,
) -> NativeReplacementPreparationAttempt {
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_replacement_preparation(&lease, read)
        .unwrap();
    drop(read);
    attempt
}
pub(super) fn cancel(f: &Fixture, key: &str, command: &TransitionCommand) {
    f.store
        .execute_operation_action(
            key,
            OperationAction::Cancel {
                operation_id: "cancel-replacement".into(),
                target_operation_id: command.operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
}

#[test]
fn replacement_reserved_candidate_refuses_ordinary_native_preparation_before_and_after_cancel() {
    let (f, key, command, origin, sources) = setup();
    let lease = prepare(&f, &origin, &sources);
    let plan = lease.plan().unwrap();
    let target = plan["expected_preparation"]["endpoint"].as_str().unwrap();
    let mut native = f.request(0, "ordinary-native").intent;
    native.connection_id = request().candidate_connection_id;
    native.operation_id = "cannot-adopt-reserved-replacement".into();
    native.expected_revision = Some(0);
    let reserved =
        connect_protocol::connection_control::PrepareRequest::new(native.clone(), target.into());
    let result = f.store.execute(
        &key,
        &connect_protocol::Operation::ConnectionPrepare {
            request: reserved.clone(),
        },
    );
    assert_eq!(result.unwrap_err().code, "conflict");
    cancel(&f, &key, &command);
    let result = f.store.execute(
        &key,
        &connect_protocol::Operation::ConnectionPrepare { request: reserved },
    );
    assert_eq!(result.unwrap_err().code, "conflict");
    assert_eq!(f.count("connections"), 2);
    assert_eq!(f.count("native_replacements"), 1);
}

#[derive(Default)]
struct MountedReplacement(std::sync::Mutex<Vec<TransitionCommand>>);
impl crate::RuntimeReplacementAdmission for MountedReplacement {
    fn admit(
        &self,
        meta: &crate::CredentialMetadata,
        command: TransitionCommand,
        expiry: Option<i64>,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> connect_protocol::Result<connect_protocol::transitions::OperationRecord> {
        assert!(meta.actor.permits("connection.replace"));
        assert!(expiry.is_none() && peer.is_none());
        self.0.lock().unwrap().push(command);
        Err(connect_protocol::Error::new(
            "authority-busy",
            "Mounted owner refused this move",
        ))
    }
}

// Supersedes mounting_the_session_owner_invalidates_an_existing_standalone_read.
// The command must now be refused *before* creation of a standalone read.
// Even an imported Conversation needs the writer to provision either endpoint.
#[test]
fn writer_before_replacement_mount_refuses_standalone_work_and_preserves_the_pair() {
    let (f, command, sources) = Fixture::pending_replacement_pair();
    let key = key(&f);
    let state = || {
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.setup_steps(),
            f.count("durable_journal_facts"),
        )
    };
    let before = state();
    assert!(f.store.has_session_journal());
    assert!(f
        .store
        .admit_transition_command(&key, command.clone())
        .is_err_and(|e| e.code == "unavailable"));
    assert!(f
        .store
        .native_replacement_origin(&key, command.clone())
        .is_err_and(|e| e.code == "unavailable"));
    assert_eq!(state(), before);
    let mounted = std::sync::Arc::new(MountedReplacement::default());
    f.store
        .install_replacement_admission(mounted.clone())
        .unwrap();
    assert!(f
        .store
        .native_replacement_origin(&key, command.clone())
        .is_err_and(|e| e.code == "forbidden"));
    assert!(mounted.0.lock().unwrap().is_empty());
    assert!(f
        .store
        .admit_transition_command(&key, command.clone())
        .is_err_and(|e| e.code == "authority-busy"));
    assert!(mounted.0.lock().unwrap().as_slice() == [command]);
    assert_eq!(state(), before);
    for origin in sources {
        assert!(f.store.try_native_connection_current(&origin).unwrap());
    }
}

// Supersedes mounting_the_session_owner_bars_an_already_reserved_preparation_from_starting.
// The activation guard is the last standalone reservation available before
// installation. Hold it while a competing mount starts, then try to reacquire
// the very same guard used by begin_native_replacement_preparation.
#[test]
fn replacement_mount_serializes_with_the_last_standalone_reservation_and_bars_reentry() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    store.import_prior_room_for_test("prior-room", &alice, &bob);
    let owner = store.require_runtime_owner().unwrap();
    // Keep a second handle across the mount. Both handles must resolve
    // through this exact installation even if opened before publication.
    let sibling = Store::open_with_ownership(store.path(), store.limits.clone(), &owner).unwrap();
    let old_owner = sibling.require_runtime_owner().unwrap();
    assert!(std::sync::Arc::ptr_eq(&owner, &old_owner));
    assert!(sibling.replacement_route().unwrap().is_none());
    let reservation = owner.standalone_replacement().unwrap();
    let route = std::sync::Arc::new(MountedReplacement::default());
    std::thread::scope(|scope| {
        let (contended, ready) = std::sync::mpsc::sync_channel(0);
        let mounting = &store;
        let target = route.clone();
        let pending = scope.spawn(move || {
            mounting.install_replacement_route(target, || contended.send(()).unwrap())
        });
        // This signal can only be sent after a failed lock acquisition.
        ready
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        assert!(store.replacement_route().unwrap().is_none());
        assert!(owner
            .standalone_replacement()
            .is_err_and(|e| e.code == "authority-busy"));
        drop(reservation);
        pending.join().unwrap().unwrap();
    });
    let installed = store.replacement_route().unwrap().unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &installed,
        &sibling.replacement_route().unwrap().unwrap()
    ));
    assert!(old_owner
        .standalone_replacement()
        .is_err_and(|e| e.code == "forbidden"));
    assert!(owner
        .standalone_replacement()
        .is_err_and(|e| e.code == "forbidden"));
    assert!(route.0.lock().unwrap().is_empty());
    assert_eq!(stored(&store, "native_replacement_steps"), 0);
}
