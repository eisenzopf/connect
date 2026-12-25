//! Controlled Store facts only; these tests perform no Core IO or callback.
use super::*;
use crate::changed_rows::Changed as _;
use connect_protocol::transitions::{OperationAction, TransitionCommand, TransitionIntent};

// Explicitly adversarial file-owner access only. Ordinary fixture setup uses
// Fixture::change_fixture and the real coordinated Writer. This private test
// helper keeps immutable triggers and foreign keys. It deliberately bypasses
// writer admission AND installed-route notifications to model file tampering
// outside the supported Store protocol. These tests qualify fresh control
// projection reads, never installed media revocation or supported mutation.
fn uncooperative_file_owner_at(f: &Fixture, database: &std::path::Path) -> rusqlite::Connection {
    // Prove the ordinary registered Store still refuses uncoordinated DML.
    let rejected = {
        let mut c = f.store.connection().unwrap();
        let tx = c.transaction().unwrap();
        // A same-value UPDATE may be a legitimate no-op. Exercise an actual
        // changed row, then roll back even if this negative assertion fails.
        // Sessions are owned by the Rust runtime; a Session connection row
        // carries the same coordinated-mutation guard.
        let result = tx.execute(
            "UPDATE connections SET revision=revision+1 WHERE session_id='session'",
            [],
        );
        tx.rollback().unwrap();
        result.unwrap_err()
    };
    assert!(
        matches!(rejected, rusqlite::Error::SqliteFailure(_, Some(ref message))
        if message == "Coordinated Store mutation required")
    );
    let external = rusqlite::Connection::open(database).unwrap();
    Store::configure(&external, false).unwrap();
    // A distinct inactive boundary state prevents any external handle from
    // borrowing the primary SQL Unit's proof or same-transaction phase permit.
    let state = crate::authority_writer_boundary::State::new(&f.store.media_authorization);
    state.register(&external).unwrap();
    external
        .create_scalar_function(
            crate::authority_writer_boundary::FUNCTION,
            2,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |context| {
                let _: String = context.get(0)?;
                let _: Option<String> = context.get(1)?;
                Ok(1_i64)
            },
        )
        .unwrap();
    // The writer bypass above must not accidentally bypass the independent
    // installation-owner requirement. Exercise a real changed value before
    // installing the explicit file-tampering fault, and always roll it back.
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    let rejected = external.execute(
        "UPDATE credentials SET revoked=1-revoked WHERE id=?1",
        [&f.keys[0]],
    );
    external.execute_batch("ROLLBACK").unwrap();
    assert!(
        matches!(rejected, Err(rusqlite::Error::SqliteFailure(_, Some(ref message)))
        if message == "Current installation owner is required for authority changes"),
        "raw external DML must require an installed owner before fault injection: {rejected:?}"
    );
    // This external file owner is intentionally not a coordinated writer.
    // Suppress only the notification functions which would otherwise reject
    // its missing owner. The primary Store and its actual route registry are
    // untouched; original packet/control recheck assertions stay mandatory.
    for (function, arity) in [
        ("connect_store_established_route_change_v1", 3),
        ("connect_store_established_rtp_change_v1", 5),
        ("connect_store_pending_insert_route_change_v1", 3),
        ("connect_store_pending_insert_rtp_change_v1", 5),
        ("connect_store_established_insert_outcome_v1", 1),
    ] {
        external
            .create_scalar_function(
                function,
                arity,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                |_| Ok(1_i64),
            )
            .unwrap();
    }
    assert_eq!(
        external
            .query_row("PRAGMA foreign_keys", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        1
    );
    external
}

impl Fixture {
    // The Session is owned by the Rust runtime; read its current topology
    // revision from the runtime view rather than the retired SQL table.
    fn topology_revision(&self, sid: &str) -> u64 {
        self.store
            .session_view(&self.keys[0], &self.cid, sid)
            .unwrap()
            .topology_revision
    }
}
fn key(f: &Fixture) -> String {
    key_of(f, 0)
}
fn key_of(f: &Fixture, member: usize) -> String {
    let owner = f.store.revalidate(&f.keys[member]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "connection.replace".into(),
        "operation.cancel".into(),
        "operation.execute".into(),
    ]);
    f.store.issue(&owner, scope, crate::now() + 600).unwrap().id
}
fn endpoint(f: &Fixture, capabilities: Vec<String>, name: &str) -> String {
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("provision-{name}"),
                identity_id: identity.clone(),
                device: DeviceSpec {
                    id: format!("device-{name}"),
                    kind: "desktop".into(),
                    platform: "isolated-store-fixture".into(),
                },
                transport: EndpointTransport::Quic,
                address: format!(
                    "quic://localhost:{}",
                    if name == "replacement" { 4555 } else { 4556 }
                ),
                capabilities,
                secret_ref: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    verify_endpoint(&f.store, &f.admin, &endpoint_id);
    endpoint_id
}
fn fixture_with_sources() -> (
    Fixture,
    String,
    String,
    TransitionCommand,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    fixture_with_source_capabilities(vec!["audio".into()])
}
fn fixture_with_source_capabilities(
    capabilities: Vec<String>,
) -> (
    Fixture,
    String,
    String,
    TransitionCommand,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    let f = Fixture::new();
    let old = consultation_reads::ready(&f, 0);
    let remote = consultation_reads::ready(&f, 1);
    // Replacement begins only in active engagement (ORCH-REPLACE).
    f.engage_session();
    let target = endpoint(&f, capabilities, "replacement");
    let key = key(&f);
    let command = TransitionCommand {
        operation_id: "move-native-endpoint".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(old.connection_id().into()),
        expected_revision: 3,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(target.clone()),
            candidate_connid: None,
            retained_connid: remote.connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    (f, key, target, command, vec![old, remote])
}
fn fixture() -> (Fixture, String, String, TransitionCommand) {
    let (f, key, target, command, _) = fixture_with_sources();
    (f, key, target, command)
}
#[test]
fn replacement_source_refuses_same_foreign_unverified_and_non_audio_endpoint_selection() {
    for change in ["same", "foreign", "unverified", "non-audio"] {
        let (f, key, target, mut command) = fixture();
        if let TransitionIntent::Replace { endpoint_id, .. } = &mut command.intent {
            match change {
                "same" => *endpoint_id = Some(f.endpoints[0].clone()),
                "foreign" => *endpoint_id = Some(f.endpoints[1].clone()),
                "unverified" => {
                    f.change_fixture()
                        .execute(
                            "UPDATE endpoints SET verification_state='unverified' WHERE id=?1",
                            [&target],
                        )
                        .changed();
                }
                "non-audio" => *endpoint_id = Some(endpoint(&f, vec!["video".into()], "non-audio")),
                _ => unreachable!(),
            }
        }
        let before = f.count("operation_effects");
        let result = f
            .store
            .admit_transition_command(&key, command.clone())
            .and_then(|_| f.store.native_replacement_origin(&key, command));
        assert!(result.is_err(), "{change}");
        assert_eq!(f.count("operation_effects"), before);
    }
}
#[test]
fn replacement_candidate_metadata_is_pinned_to_its_original_endpoint_and_does_not_prove_media() {
    let (f, key, target, mut command) = fixture();
    let mut request = f.request(0, "replacement-candidate");
    request.endpoint_id = target.clone();
    f.apply(0, request.clone()).unwrap();
    // Controlled local observation for durable admission only. No native
    // candidate allocation, Core reservation, answer or duplex IO exists.
    f.change_fixture()
        .execute(
            "UPDATE connections SET observed_runtime_id=?2 WHERE id=?1",
            params![request.intent.connection_id, f.store.runtime_epoch()],
        )
        .changed();
    if let TransitionIntent::Replace {
        endpoint_id,
        candidate_connid,
        ..
    } = &mut command.intent
    {
        *endpoint_id = None;
        *candidate_connid = Some(request.intent.connection_id.clone());
    }
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f.store.native_replacement_origin(&key, command).unwrap();
    let context = f.store.native_replacement_context(&origin).unwrap();
    assert_eq!(context.target_endpoint_id, target);
    assert_eq!(
        context.candidate_connection_id,
        Some(request.intent.connection_id.clone())
    );
    let other = endpoint(&f, vec!["audio".into()], "different-target");
    assert!(f
        .store
        .connection()
        .unwrap()
        .execute(
            "UPDATE connections SET endpoint_id=?2 WHERE id=?1",
            params![request.intent.connection_id, other],
        )
        .is_err());
    assert_eq!(
        f.store.native_replacement_context(&origin).unwrap(),
        context
    );
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "revoke-candidate-endpoint".into(),
                endpoint_id: target,
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(f.store.native_replacement_context(&origin).is_err());
}

#[test]
fn replacement_metadata_preserves_an_observer_role_without_promoting_or_changing_defaults() {
    let (f, key, _, command) = fixture();
    let original_default: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT role FROM participants WHERE participant_id=?1",
            [&f.pids[0]],
            |r| r.get(0),
        )
        .unwrap();
    f.change_fixture().execute("UPDATE session_participants SET role='observer' WHERE session_id='session' AND participant_id=?1",[&f.pids[0]]).changed();
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f.store.native_replacement_origin(&key, command).unwrap();
    let context = f.store.native_replacement_context(&origin).unwrap();
    assert_eq!(context.role, "observer");
    let default_role: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT role FROM participants WHERE participant_id=?1",
            [&f.pids[0]],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(default_role, original_default);
}

mod candidate;
#[path = "replacement_sources/custody.rs"]
mod custody;

mod allocation;
mod appearance;
mod owner_cleanup;
mod runtime_successor;

mod start;

mod commit;

mod telephone;

mod public_video_ledger;

mod video_restore;
