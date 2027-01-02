//! Controlled ledger source states test authorization, never physical readiness.
//! The production server suite owns real native resource/admission evidence.
use super::*;
use crate::{AuthorityWait, PeerAuthorityRequest, PeerCommand};
use connect_protocol::native_streams::{Command, Intent};
use std::time::Duration;
mod connection_lease;
mod dtmf_gateways;
mod established_route;
mod flow_facts;
mod media_clock;
mod media_snapshot;
mod private_scope;
pub(super) mod received_dtmf;
pub(super) mod signal_fixture;
pub(super) use signal_fixture::provision_keys;
pub(crate) use signal_fixture::TaskSessionHost;
pub(super) use sip_signal::answered;
mod sip_signal;
mod subscription_bookkeeping;

fn parent(granted: bool, completed: bool) -> (Fixture, PeerAuthorityRequest, String) {
    parent_scoped(granted, completed, false)
}
fn parent_scoped(
    granted: bool,
    completed: bool,
    end: bool,
) -> (Fixture, PeerAuthorityRequest, String) {
    parent_media(granted, completed, end, false)
}
fn parent_media(
    granted: bool,
    completed: bool,
    end: bool,
    data: bool,
) -> (Fixture, PeerAuthorityRequest, String) {
    parent_permissions(granted, completed, end, data, true)
}
fn parent_permissions(
    granted: bool,
    completed: bool,
    end: bool,
    data: bool,
    send: bool,
) -> (Fixture, PeerAuthorityRequest, String) {
    let (f, request, record, _) = parent_permissions_origin(granted, completed, end, data, send);
    (f, request, record)
}
/// The next roster of the fixture's Session, as its owner would publish it.
/// Every call starts from the accepted Session, so a later change repeats the
/// earlier ones it keeps.
fn next_roster(
    f: &Fixture,
    change: impl FnOnce(&mut crate::RuntimeRoster),
) -> crate::RuntimeRoster {
    let mut roster = f
        ._session_host
        .as_ref()
        .unwrap()
        .roster_before_removal(&f.keys[0], &f.cid, "session");
    let current = f.runtime_session();
    roster.session.revision = current.session.revision + 1;
    roster.session.topology_revision = current.session.topology_revision + 1;
    change(&mut roster);
    roster
}
fn publish_session(f: &Fixture, change: impl FnOnce(&mut crate::RuntimeRoster)) {
    let roster = next_roster(f, change);
    f.store.publish_runtime_roster(roster).unwrap();
}
/// What this participant accepted.
fn accepted<'a>(roster: &'a mut crate::RuntimeRoster, participant: &str) -> &'a mut Value {
    roster
        .members
        .iter_mut()
        .find(|m| m.member.participant_id == participant)
        .unwrap()
        .accepted
        .as_mut()
        .unwrap()
}
fn parent_permissions_origin(
    granted: bool,
    completed: bool,
    end: bool,
    data: bool,
    send: bool,
) -> (
    Fixture,
    PeerAuthorityRequest,
    String,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    parent_permissions_origin_extra(granted, completed, end, data, send, &[])
}
fn parent_permissions_origin_extra(
    granted: bool,
    completed: bool,
    end: bool,
    data: bool,
    send: bool,
    extra: &[&str],
) -> (
    Fixture,
    PeerAuthorityRequest,
    String,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    parent_permissions_origin_filtered(granted, completed, end, data, send, extra, &[])
}
fn parent_permissions_origin_filtered(
    granted: bool,
    completed: bool,
    end: bool,
    data: bool,
    send: bool,
    extra: &[&str],
    excluded: &[&str],
) -> (
    Fixture,
    PeerAuthorityRequest,
    String,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    parent_permissions_origin_filtered_media(
        granted, completed, end, data, send, extra, excluded, false,
    )
}
fn parent_permissions_origin_filtered_media(
    granted: bool,
    completed: bool,
    end: bool,
    data: bool,
    send: bool,
    extra: &[&str],
    excluded: &[&str],
    audio_data: bool,
) -> (
    Fixture,
    PeerAuthorityRequest,
    String,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    // Controlled source metadata, like the controlled readiness below; no
    // production Session negotiation or native port is claimed here. The
    // runtime host owns the Session media and capabilities, so a Data Session
    // is invited and accepted with them. No medium names exactly Audio and
    // Data; a mixed Session offers only those two capabilities.
    let mut f = if audio_data {
        let caps = json!({"audio":["opus"],"data":["reliable-ordered"]});
        Fixture::with_session(
            vec!["audio".into(), "data".into()],
            "mixed",
            caps.clone(),
            caps,
        )
    } else if data {
        let caps = json!({"data":["reliable-ordered"]});
        Fixture::with_session(vec!["data".into()], "text-chat", caps.clone(), caps)
    } else {
        Fixture::new()
    };
    if granted || !send || !extra.is_empty() || !excluded.is_empty() {
        let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        if granted {
            scope.operations.extend([
                "stream.subscribe".into(),
                "stream.unsubscribe".into(),
                "operation.cancel".into(),
            ]);
        }
        if !send {
            scope.operations.retain(|operation| operation != "send");
        }
        scope
            .operations
            .extend(extra.iter().map(|scope| (*scope).to_owned()));
        if end {
            scope.operations.push("connection.end".into());
        }
        scope
            .operations
            .retain(|op| !excluded.contains(&op.as_str()));
        f.keys[0] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let mut request = f.native_request(600);
    if data {
        let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
            panic!()
        };
        offer.offer = json!({"substrate":"quic","capabilities":{"data_protocols":["json","binary"],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"application","kind":"data","direction":"sendonly","codec_preferences":["json","binary"]}]});
        if audio_data {
            offer.offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}));
        }
    }

    // Controlled readiness through the real completion command. It constructs
    // no engine observation and publishes no media.
    let writer = f.offer_writer(&request);
    let (lease, origin) = f.begin_offer(0, &writer);
    if completed {
        f.ready_offer(0, &writer, &lease, &origin);
    }
    drop(writer);
    let record = lease.record_id().to_owned();
    f.offers.lock().unwrap().push(lease);
    let PeerCommand::NativeConnectionOffer(offer) = &request.command else {
        panic!()
    };
    let mut command = request.clone();
    command.command = PeerCommand::NativeStream(Intent {
        operation_id: "select-audio".into(),
        conversation_id: offer.conversation_id.clone(),
        session_id: offer.session_id.clone(),
        connection_id: offer.connection_id.clone(),
        expected_revision: Some(1),
        by_participant: None,
        command: Command::Subscribe,
        payload: json!({"subscriptions":[{"from_participant":f.pids[1],"kinds":["audio"]}]}),
    });
    if extra.contains(&"dtmf.send") {
        f.install_signal_writer();
    }
    (f, command, record, origin)
}

impl Fixture {
    pub(super) fn install_signal_writer(&mut self) {
        self.signal_writer = Some(signal_writer(&self.store));
    }
}

// Use the same installed private-key path as a serving installation. The
// fixed key stays in the fixture and allows the successor to check replay.
fn signal_writer(store: &Store) -> std::sync::Arc<connect_durable::Durable> {
    let writer = open_signal_writer(store);
    store.bind_session_writer(&writer).unwrap();
    writer
}

pub(super) fn open_signal_writer(store: &Store) -> std::sync::Arc<connect_durable::Durable> {
    // The fixture's installation already has its one writer.
    if let Some(writer) = store.test_writer() {
        return writer;
    }
    crate::identity::test_installation(store.path());
    std::sync::Arc::new(
        connect_durable::Durable::open(
            store.path(),
            connect_durable::Config {
                installation_id: [4; 16],
                id_secret: [3; 32],
                transition_journal: Some(crate::runtime_transition_journal()),
                ..Default::default()
            },
        )
        .unwrap(),
    )
}

fn admit(f: &Fixture, request: &PeerAuthorityRequest) -> crate::Result<crate::PeerAuthorityGuard> {
    f.store
        .admit_peer_authority(request, &AuthorityWait::new(Duration::from_secs(1)))
}
#[test]
fn current_native_stream_source_binds_parent_and_reads_without_effect_or_receipt() {
    let (f, request, record) = parent(true, true);
    let before = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    let proof = admit(&f, &request).unwrap();
    let view = f
        .store
        .project_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(view.parent_record_id, record);
    assert_eq!(view.parent_operation_id, "prepare-native");
    assert_eq!(view.stream_revision, 1);
    assert_eq!(
        view.connection.connection.connection_id,
        "connection-native"
    );
    assert_eq!(proof.native_member(), Some((f.pids[0].as_str(), 1)));
    assert_eq!(
        before,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
    // Expiring the historical full operation result must not erase the
    // immutable offer/source mapping for a still-current native lifetime.
    drop(proof);
    // The historical operation's own retention ends while its slot lives on.
    let original: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT expires_at FROM current_native_operations WHERE record_id=?1",
            [&record],
            |r| r.get(0),
        )
        .unwrap();
    let _late = crate::test_clock::Clock::at(original);
    let proof = admit(&f, &request).unwrap();
    assert_eq!(
        f.store
            .project_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .parent_record_id,
        record
    );
    let mut binding = request.clone();
    binding.command = PeerCommand::Binding;
    let binding = admit(&f, &binding).unwrap();
    assert_eq!(
        f.store
            .project_native_stream_with_peer(&f.keys[0], &binding)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let foreign = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    assert_eq!(
        foreign
            .project_native_stream_with_peer(&f.keys[0], &proof)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
}
#[test]
fn preparing_source_and_creation_permission_cannot_authorize_subscription() {
    for (granted, completed) in [(true, false), (false, true)] {
        let (f, request, _) = parent(granted, completed);
        let before = (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal"),
        );
        assert_eq!(admit(&f, &request).err().unwrap().code, "forbidden");
        assert_eq!(
            before,
            (
                f.count("operations"),
                f.count("operation_effects"),
                f.count("journal")
            )
        );
    }
}
#[test]
fn source_assertions_device_and_retirement_are_rechecked_before_projection() {
    let (f, request, _) = parent(true, true);
    for field in ["conversation", "session", "connection", "actor", "device"] {
        let mut wrong = request.clone();
        let PeerCommand::NativeStream(intent) = &mut wrong.command else {
            panic!()
        };
        match field {
            "conversation" => intent.conversation_id = "another-room".into(),
            "session" => intent.session_id = "another-session".into(),
            "connection" => intent.connection_id = "another-connection".into(),
            "actor" => {
                intent.by_participant = Some(f.pids[1].clone());
                intent.payload["by_participant"] = json!(f.pids[1]);
            }
            "device" => wrong.device.id = "another-device".into(),
            _ => unreachable!(),
        }
        assert!(admit(&f, &wrong).is_err(), "{field}");
    }
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "source-leave".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(3),
                    action: Action::Leave {
                        participant_id: f.pids[0].clone(),
                    },
                },
            },
        )
        .unwrap();
    assert!(admit(&f, &request).is_err());
}

fn operation(f: &Fixture) -> connect_protocol::transitions::OperationRecord {
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "select-audio".into(),
            },
        )
        .unwrap()
}
fn cancel(f: &Fixture) -> connect_protocol::transitions::OperationRecord {
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "cancel-selection".into(),
                target_operation_id: "select-audio".into(),
                reason: Some("fixture cancellation".into()),
            },
        )
        .unwrap()
}
#[test]
fn native_stream_identity_retains_extensions_and_only_one_attempt_and_open_control() {
    use connect_protocol::transitions::OperationState;
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    let before = f.count("operations");
    let anchor = f
        .store
        .conversation_events(&f.keys[0], &f.cid, Default::default())
        .unwrap()
        .cursor;
    let accepted = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(accepted.state, OperationState::Accepted);
    let replay = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(accepted, replay);
    assert_eq!(f.count("operations"), before + 1);
    let mut changed = request.clone();
    let PeerCommand::NativeStream(wire) = &mut changed.command else {
        panic!()
    };
    wire.payload["future_extension"] = json!({"revision":2});
    let different = admit(&f, &changed).unwrap();
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &different)
            .unwrap_err()
            .code,
        "conflict"
    );
    let PeerCommand::NativeStream(wire) = &mut changed.command else {
        panic!()
    };
    wire.operation_id = "competing-selection".into();
    let competing = admit(&f, &changed).unwrap();
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &competing)
            .unwrap_err()
            .code,
        "conflict"
    );
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    assert_eq!(started.state, OperationState::Preparing);
    assert_eq!(started.effects.len(), 1);
    assert_eq!(started.effects[0].id, lease.effect_id());
    let snapshot = f
        .store
        .conversation_snapshot(&f.keys[0], &f.cid, Default::default())
        .unwrap();
    assert!(snapshot.items.iter().any(|item| matches!(item,connect_protocol::events::SnapshotItem::Operation(record) if record.record_id == started.record_id && record.state == OperationState::Preparing)));
    let events = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            connect_protocol::events::EventQuery {
                after: Some(anchor),
                ..Default::default()
            },
        )
        .unwrap();
    let states = events
        .events
        .iter()
        .filter_map(|event| match &event.data {
            connect_protocol::events::JournalData::Operation {
                operation_id,
                state,
                ..
            } if operation_id == "select-audio" => Some(*state),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        states,
        vec![OperationState::Accepted, OperationState::Preparing]
    );
    f.store
        .validate_native_stream_attempt(&f.keys[0], &proof, &lease)
        .unwrap();
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap(),
        started
    );
    assert_eq!(f.count("operation_effects"), 2); // original parent + exactly one control
                                                 // No raw edit of the old rows reaches the signed command.
    let current = || {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT json_array(generation,attempt_id,effect_id) FROM current_native_stream_ops",
                [],
                |r| r.get::<_, String>(0),
            )
            .unwrap()
    };
    let before = current();
    for sql in [
        "UPDATE native_stream_operations SET generation=generation+1",
        "UPDATE native_stream_operations SET effect_started=0",
        "DELETE FROM native_stream_operations",
    ] {
        let edited = f.store.connection().unwrap().execute(sql, []);
        assert!(!matches!(edited, Ok(changed) if changed != 0));
    }
    assert_eq!(current(), before);
}
#[test]
fn native_stream_cancellation_distinguishes_no_attempt_and_uncertain_attempt() {
    use connect_protocol::transitions::OperationState;
    for started in [false, true] {
        let (f, request, _) = parent(true, true);
        let proof = admit(&f, &request).unwrap();
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let lease = if started {
            Some(
                f.store
                    .begin_native_stream_with_peer(&f.keys[0], &proof)
                    .unwrap()
                    .unwrap()
                    .0,
            )
        } else {
            None
        };
        drop(proof);
        let decision = cancel(&f);
        assert_eq!(cancel(&f), decision);
        let proof = admit(&f, &request).unwrap();
        let status = operation(&f);
        assert_eq!(
            status.state,
            if started {
                OperationState::Unknown
            } else {
                OperationState::Cancelled
            }
        );
        assert!(status.cancel_requested);
        assert_eq!(status.effects.len(), usize::from(started));
        if let Some(lease) = lease {
            assert!(f
                .store
                .validate_native_stream_attempt(&f.keys[0], &proof, &lease)
                .is_err());
        }
        assert!(f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .is_none());
        let mut next = request.clone();
        let PeerCommand::NativeStream(wire) = &mut next.command else {
            panic!()
        };
        wire.operation_id = "next-selection".into();
        let next_proof = admit(&f, &next).unwrap();
        assert_eq!(
            f.store
                .accept_native_stream_with_peer(&f.keys[0], &next_proof)
                .is_err(),
            started
        );
    }
}
#[test]
fn native_stream_stale_revision_and_preflight_refusal_are_retained_without_effects() {
    use connect_protocol::transitions::OperationState;
    for revision in [0, 1, 2] {
        let (f, mut request, _) = parent(true, true);
        let stale = revision != 1;
        if stale {
            let PeerCommand::NativeStream(wire) = &mut request.command else {
                panic!()
            };
            wire.expected_revision = Some(revision);
        }
        let proof = admit(&f, &request).unwrap();
        let accepted = f
            .store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        if stale {
            assert_eq!(accepted.state, OperationState::Failed);
        } else {
            let refused = f
                .store
                .refuse_native_stream_before_effect_with_peer(
                    &f.keys[0],
                    &proof,
                    connect_protocol::Error::new(
                        "unsupported-media-profile",
                        "No negotiated route for this selector",
                    ),
                )
                .unwrap();
            assert_eq!(refused.state, OperationState::Failed);
        }
        let status = operation(&f);
        assert_eq!(status.state, OperationState::Failed);
        assert!(status.effects.is_empty());
        assert_eq!(
            f.store
                .accept_native_stream_with_peer(&f.keys[0], &proof)
                .unwrap(),
            status
        );
        assert!(f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .is_none());
        assert_eq!(f.count("operation_effects"), 1);
    }
}
#[test]
fn native_stream_status_survives_parent_retirement_but_live_execution_does_not() {
    use connect_protocol::transitions::OperationState;
    let (f, request, parent) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    let accepted = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    drop(proof);
    f.retire_connection("connection-native");
    let proof = admit(&f, &request).unwrap();
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap(),
        accepted
    );
    assert_eq!(operation(&f).state, OperationState::Accepted);
    assert!(f
        .store
        .project_native_stream_with_peer(&f.keys[0], &proof)
        .is_err());
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .is_err());
    assert_eq!(f.count("operation_effects"), 1);
    drop(proof);
    cancel(&f);
    assert_eq!(operation(&f).state, OperationState::Cancelled);
}
#[test]
fn native_stream_journal_and_receipt_reservations_protect_cancellation_at_capacity() {
    use connect_protocol::transitions::OperationState;
    for started in [false, true] {
        let (mut f, request, _) = parent(true, true);
        let proof = admit(&f, &request).unwrap();
        // The held count includes the completed parent's own five-event cleanup
        // reservation. This command reserves six facts, including acceptance.
        let (held, journal) = {
            let c = f.store.connection().unwrap();
            (
                (0..)
                    .find(|n| crate::tasks::budget::receipts(&c, *n, 0).unwrap())
                    .unwrap(),
                (0..)
                    .find(|n| crate::tasks::budget::journal(&c, *n, 0).unwrap())
                    .unwrap(),
            )
        };
        f.store.limits.operation_receipts = held + 2;
        f.store.limits.journal_events = journal + 6;
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        if started {
            f.store
                .begin_native_stream_with_peer(&f.keys[0], &proof)
                .unwrap()
                .unwrap();
        }
        let denied = Operation::Send {
            request_id: "reserve-intruder".into(),
            conversation_id: f.cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all("reserve check"),
        };
        assert_eq!(
            f.store.execute(&f.keys[0], &denied).unwrap_err().code,
            "capacity-exceeded"
        );
        drop(proof);
        cancel(&f);
        // One receipt for the command and one for its cancellation.
        assert!(
            crate::tasks::budget::receipts(&f.store.connection().unwrap(), held + 2, 0).unwrap()
        );
        assert!(
            !crate::tasks::budget::receipts(&f.store.connection().unwrap(), held + 1, 0).unwrap()
        );
        assert_eq!(
            operation(&f).state,
            if started {
                OperationState::Unknown
            } else {
                OperationState::Cancelled
            }
        );
    }
}

#[test]
fn native_stream_expired_attempt_becomes_unknown_and_keeps_its_effect_identity() {
    use connect_protocol::transitions::OperationState;
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    // The attempt's signed deadline passes.
    let late = crate::test_clock::Clock::at(started.expires_at.unwrap());
    assert_eq!(f.store.recover_native_streams(1).unwrap(), 1);
    assert_eq!(f.store.recover_native_streams(1).unwrap(), 0);
    drop(late);
    let proof = admit(&f, &request).unwrap();
    let status = operation(&f);
    assert_eq!(status.state, OperationState::Unknown);
    assert_eq!(status.expires_at, started.expires_at);
    assert_eq!(status.effects[0].id, lease.effect_id());
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    assert!(f
        .store
        .validate_native_stream_attempt(&f.keys[0], &proof, &lease)
        .is_err());
    assert_eq!(
        f.store.recover_native_streams(0).unwrap_err().code,
        "invalid-request"
    );
}
#[test]
fn native_stream_successor_preserves_unknown_attempt_without_resubmission() {
    use connect_protocol::transitions::{OperationAction, OperationState};
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let epoch = f.store.runtime_epoch().to_owned();
    let path = f.store.path.clone();
    let credential = f.keys[0].clone();
    drop(proof);
    // A lease keeps its acceptance witness, and so its installation.
    drop(f.offers);
    drop(f.store);
    // The test Session host's reader also holds this installation. Its
    // Sessions survive the restart as a durable journal restore.
    let saved = f._session_host.unwrap().stop_for_restart();
    let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _host = successor.restored_session_host_for_test(saved, &credential);
    assert_ne!(successor.runtime_epoch(), epoch);
    assert_eq!(successor.recover_native_streams(256).unwrap(), 1);
    let status = successor
        .execute_operation_action(
            &credential,
            OperationAction::Get {
                operation_id: "select-audio".into(),
            },
        )
        .unwrap();
    assert_eq!(status.state, OperationState::Unknown);
    assert_eq!(status.record_id, started.record_id);
    assert_eq!(status.expires_at, started.expires_at);
    assert_eq!(status.effects[0].id, lease.effect_id());
    let proof = successor
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(
        successor
            .accept_native_stream_with_peer(&credential, &proof)
            .unwrap(),
        status
    );
    assert!(successor
        .begin_native_stream_with_peer(&credential, &proof)
        .unwrap()
        .is_none());
    assert!(successor
        .validate_native_stream_attempt(&credential, &proof, &lease)
        .is_err());
}

#[test]
fn native_stream_recovery_key_can_read_but_cannot_execute_or_refuse_another_original_source() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    let accepted = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    drop(proof);
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    let recovery = f
        .store
        .issue(&actor.identity_id, scope, crate::now() + 600)
        .unwrap()
        .id;
    let enrolled = f
        .store
        .resolve_peer_signing_key(&f.keys[0], "tnt_default", &request.key_id, "EdDSA")
        .unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "bind-recovery-key".into(),
                identity_id: actor.identity_id,
                credential_id: recovery.clone(),
                device_id: request.device.id.clone(),
                key_id: request.key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(&enrolled.public_key),
                not_before: enrolled.not_before,
                expires_at: enrolled.expires_at,
                expected_revision: Some(0),
            },
        )
        .unwrap();
    let mut alternate = request.clone();
    alternate.credentials = vec![recovery.clone()];
    let proof = admit(&f, &alternate).unwrap();
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&recovery, &proof)
            .unwrap(),
        accepted
    );
    assert!(f
        .store
        .begin_native_stream_with_peer(&recovery, &proof)
        .is_err());
    assert!(f
        .store
        .refuse_native_stream_before_effect_with_peer(
            &recovery,
            &proof,
            connect_protocol::Error::new(
                "unsupported-media-profile",
                "alternate preflight cannot reject original"
            )
        )
        .is_err());
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn native_stream_racing_attempts_and_failed_journal_commit_do_not_duplicate_an_effect() {
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    f.fail_native_facts();
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .is_err());
    assert_eq!(f.count("operation_effects"), 1);
    assert_eq!(
        operation(&f).state,
        connect_protocol::transitions::OperationState::Accepted
    );
    f.restore_native_facts();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        let one = s.spawn(|| {
            barrier.wait();
            f.store
                .begin_native_stream_with_peer(&f.keys[0], &proof)
                .unwrap()
        });
        let two = s.spawn(|| {
            barrier.wait();
            f.store
                .begin_native_stream_with_peer(&f.keys[0], &proof)
                .unwrap()
        });
        let results = [one.join().unwrap(), two.join().unwrap()];
        assert_eq!(results.iter().filter(|r| r.is_some()).count(), 1);
    });
    assert_eq!(f.count("operation_effects"), 2);
}

#[test]
fn captured_native_stream_outcome_records_once_after_cancel_and_never_revives_a_retired_parent() {
    // Controlled ledger outcomes exercise the trusted host recording boundary;
    // production server tests alone prove an actual native engine effect.
    use connect_protocol::transitions::OperationState;
    for retired in [false, true] {
        let (f, request, parent) = parent(true, true);
        let proof = admit(&f, &request).unwrap();
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let (lease, _) = f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
        // The captured lease retains no initiating authority. Release the
        // original read before the real cancellation/retirement writers.
        drop(proof);
        cancel(&f);
        assert_eq!(operation(&f).state, OperationState::Unknown);
        if retired {
            f.retire_connection("connection-native");
        }
        let receipt = lease.committed(2, true, None).unwrap();
        f.fail_native_facts();
        assert!(f.store.complete_native_stream(&receipt).is_err());
        assert_eq!(operation(&f).state, OperationState::Unknown);
        f.restore_native_facts();
        let complete = f.store.complete_native_stream(&receipt).unwrap();
        assert_eq!(complete.state, OperationState::Completed);
        assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
        assert!(complete.cancel_requested);
        let c = f.store.connection().unwrap();
        let (state,revision,stream):(String,u64,Option<u64>)=c.query_row("SELECT state,revision,json_extract(readiness_json,'$.stream_revision') FROM current_native_connections WHERE id='connection-native'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        // Stream revision is distinct from Connection revision, which only
        // the retirement advances here.
        assert_eq!(revision, if retired { 2 } else { 1 });
        // A retired slot keeps no readiness for a late result to revive.
        assert_eq!(stream, if retired { None } else { Some(2) });
        assert_eq!(state, if retired { "retired" } else { "ready" });
    }
}

#[test]
fn owned_job_can_prove_it_stopped_before_entering_engine_without_retiring_the_parent() {
    use connect_protocol::transitions::{EffectState, OperationState};
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    let failed = f
        .store
        .fail_native_stream_without_effect(
            lease,
            connect_protocol::Error::new(
                "authority-busy",
                "Current source unavailable before engine entry",
            ),
        )
        .unwrap();
    assert_eq!(failed.state, OperationState::Failed);
    assert_eq!(failed.effects[0].state, EffectState::Failed);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT state FROM current_native_connections WHERE id='connection-native'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "ready"
    );
    let proof = admit(&f, &request).unwrap();
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
}

#[test]
fn additive_upgrade_requires_settled_current_native_slots_and_preserves_their_bindings() {
    for completed in [false, true] {
        let (f, request, parent) = parent(true, completed);
        // The test host has no physical engine. Observe the actual settled
        // slot before reporting engagement, never the fixture input flag.
        let projected = admit(&f, &request)
            .and_then(|proof| f.store.project_native_stream_with_peer(&f.keys[0], &proof));
        assert_eq!(projected.is_ok(), completed);
        if let Ok(slot) = projected {
            assert_eq!(slot.parent_record_id, parent);
            f.engage_session();
        }
        let before=f.store.connection().unwrap().query_row("SELECT generation,revision,state,readiness_json FROM current_native_connections WHERE id='connection-native'",[],|r|Ok((r.get::<_,u64>(0)?,r.get::<_,u64>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?))).unwrap();
        let operation = Operation::SessionControl {
            request: Request {
                operation_id: "native-live-upgrade".into(),
                conversation_id: f.cid.clone(),
                session_id: "session".into(),
                expected_revision: Some(3),
                by_participant: None,
                action: Action::Upgrade {
                    media: vec!["video".into()],
                },
            },
        };
        let result = f.store.execute(&f.keys[0], &operation);
        assert_eq!(result.is_ok(), completed);
        let after=f.store.connection().unwrap().query_row("SELECT generation,revision,state,readiness_json FROM current_native_connections WHERE id='connection-native'",[],|r|Ok((r.get::<_,u64>(0)?,r.get::<_,u64>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?))).unwrap();
        assert_eq!(before, after);
        assert_eq!(f.count("native_offer_operations"), 1);
        assert_eq!(f.count("operation_effects"), 1);
        assert_eq!(
            parent,
            f.store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT operation_record_id FROM current_native_admissions",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap()
        );
        if completed {
            assert_eq!(
                f.store.execute(&f.keys[0], &operation).unwrap(),
                result.unwrap()
            );
            assert_eq!(
                f.store
                    .session_view(&f.keys[0], &f.cid, "session")
                    .unwrap()
                    .media,
                vec!["audio", "video"]
            );
        }
    }
}

fn end_request(granted: bool) -> (Fixture, PeerAuthorityRequest, String) {
    let (f, mut request, parent) = parent_scoped(true, true, granted);
    let PeerCommand::NativeStream(wire) = &mut request.command else {
        panic!()
    };
    wire.command = Command::End;
    wire.expected_revision = None;
    wire.payload = json!({"reason_code":1000,"reason":"done","future":true});
    (f, request, parent)
}
#[test]
fn native_connection_end_requires_its_own_named_grant_and_retains_exact_optional_revision() {
    let (ungranted, request, _) = end_request(false);
    assert!(admit(&ungranted, &request).is_err());
    for revision in [None, Some(1), Some(2)] {
        let (f, mut request, _) = end_request(true);
        let PeerCommand::NativeStream(wire) = &mut request.command else {
            panic!()
        };
        wire.expected_revision = revision;
        let proof = admit(&f, &request).unwrap();
        let accepted = f
            .store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        assert_eq!(
            accepted.state,
            if revision == Some(2) {
                connect_protocol::transitions::OperationState::Failed
            } else {
                connect_protocol::transitions::OperationState::Accepted
            }
        );
        assert_eq!(accepted.expected_revision, revision);
        assert_eq!(f.count("operation_effects"), 1);
        let PeerCommand::NativeStream(wire) = &mut request.command else {
            panic!()
        };
        wire.expected_revision = if revision.is_none() { Some(1) } else { None };
        let changed = admit(&f, &request).unwrap();
        assert_eq!(
            f.store
                .accept_native_stream_with_peer(&f.keys[0], &changed)
                .unwrap_err()
                .code,
            "conflict"
        );
    }
}
struct EndObservation {
    id: String,
    generation: u64,
}
impl crate::NativeOfferRuntimeObservation for EndObservation {
    fn observe(&self) -> crate::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.id.clone(),
            generation: self.generation,
        })
    }
}
#[test]
fn captured_end_writer_gets_an_original_turn_among_overlapping_status_readers() {
    use connect_protocol::transitions::OperationState;
    use std::time::Instant;

    let (f, request, _) = end_request(true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let observation = EndObservation {
        id: lease.runtime_connection_id().into(),
        generation: lease.generation(),
    };
    let receipt = lease.ended(&observation).unwrap();
    drop(proof);

    let read = [crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap()];
    let earlier = f.store.try_acquire_authority(&read).unwrap();
    assert_eq!(
        f.store.complete_native_stream(&receipt).unwrap_err().code,
        "authority-busy"
    );
    assert_eq!(operation(&f).state, OperationState::Preparing);

    let completed = std::thread::scope(|scope| {
        let deadline = Instant::now() + Duration::from_secs(1);
        let writer = scope.spawn(|| {
            f.store.complete_native_end_with_wait(
                &receipt,
                &AuthorityWait::new(Duration::from_secs(2)),
            )
        });
        // A status reader arriving after the writer may not keep the old
        // reader train alive indefinitely.
        while f.store.try_acquire_authority(&read).is_ok() {
            assert!(Instant::now() < deadline, "No original end writer queued");
            std::thread::yield_now();
        }
        drop(earlier);
        writer.join().unwrap().unwrap()
    });
    assert_eq!(completed.record_id, started.record_id);
    assert_eq!(completed.state, OperationState::Completed);
    assert_eq!(completed.result.as_ref().unwrap()["ended"], true);
    assert_eq!(f.count("operation_effects"), 2);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), completed);
    assert!(f.store.try_acquire_authority(&read).is_ok());
}

#[test]
fn captured_native_connection_end_records_after_storage_failure_and_cancel_without_advancing_stream_revision(
) {
    // Controlled host observation tests receipt custody, not real engine IO.
    let (f, request, parent) = end_request(true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let observation = EndObservation {
        id: lease.runtime_connection_id().into(),
        generation: lease.generation(),
    };
    let receipt = lease.ended(&observation).unwrap();
    drop(proof);
    cancel(&f);
    assert_eq!(
        operation(&f).state,
        connect_protocol::transitions::OperationState::Unknown
    );
    f.retire_connection("connection-native");
    f.fail_native_facts();
    assert!(f.store.complete_native_stream(&receipt).is_err());
    assert_eq!(
        operation(&f).state,
        connect_protocol::transitions::OperationState::Unknown
    );
    f.restore_native_facts();
    let completed = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(
        completed.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(
        completed.result,
        Some(json!({"connection_id":"connection-native","ended":true}))
    );
    assert_eq!(completed.effects[0].id, started.effects[0].id);
    assert!(completed.cancel_requested);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), completed);
    let proof = admit(&f, &request).unwrap();
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap(),
        completed
    );
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    let c = f.store.connection().unwrap();
    let (state, stream):(String,Option<u64>)=c.query_row("SELECT state,json_extract(readiness_json,'$.stream_revision') FROM current_native_connections WHERE id='connection-native'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!((state.as_str(), stream), ("retired", None));
}
#[test]
fn native_connection_end_cannot_use_subscription_success_or_another_generation_absence() {
    for wrong in [0, 1, 2] {
        let (f, request, _) = end_request(true);
        let proof = admit(&f, &request).unwrap();
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let (lease, _) = f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
        let observation = EndObservation {
            id: if wrong == 1 {
                "another-route".into()
            } else {
                lease.runtime_connection_id().into()
            },
            generation: lease.generation() + u64::from(wrong == 2),
        };
        assert!(if wrong == 0 {
            lease.committed(2, true, None)
        } else {
            lease.ended(&observation)
        }
        .is_err());
        assert_eq!(
            operation(&f).state,
            connect_protocol::transitions::OperationState::Preparing
        );
    }
}

fn data_request(completed: bool) -> (Fixture, PeerAuthorityRequest, String) {
    data_request_with_send(completed, true)
}
/// One person's published Data message for another who also has a call with
/// Audio, plus the publisher's own connection.
pub(super) fn mixed_data_request() -> (
    Fixture,
    PeerAuthorityRequest,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    let (f, mut request, _, origin) =
        parent_permissions_origin_filtered_media(false, true, false, true, true, &[], &[], true);
    address_data(&f, &mut request);
    (f, request, origin)
}
fn address_data(f: &Fixture, request: &mut PeerAuthorityRequest) {
    let PeerCommand::NativeStream(intent) = &mut request.command else {
        panic!()
    };
    intent.operation_id = "publish-application".into();
    intent.expected_revision = None;
    intent.by_participant = Some(f.pids[0].clone());
    intent.command = Command::Data;
    intent.payload = json!({"from":f.pids[0],"msg_id":"application-message","label":"application","to":[f.pids[1]],"content_type":"application/json","body":"{\"hello\":true}","future":{"keep":true}});
}
fn data_request_with_send(completed: bool, send: bool) -> (Fixture, PeerAuthorityRequest, String) {
    let (f, request, parent, _) = data_request_origin(completed, send);
    (f, request, parent)
}
fn data_request_origin(
    completed: bool,
    send: bool,
) -> (
    Fixture,
    PeerAuthorityRequest,
    String,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    // Data publication uses the separate send grant; no stream.subscribe grant
    // is needed to publish one's own already accepted data source.
    let (f, mut request, parent, origin) =
        parent_permissions_origin(false, completed, false, true, send);
    address_data(&f, &mut request);
    (f, request, parent, origin)
}
#[test]
fn native_data_source_projection_owns_current_parent_and_exact_message_without_effect_or_receipt() {
    let (f, request, parent) = data_request(true);
    let before = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    let proof = admit(&f, &request).unwrap();
    let projection = f
        .store
        .project_native_data_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(projection.source.parent_record_id, parent);
    assert_eq!(projection.message.message_id, "application-message");
    assert_eq!(projection.message.bytes, b"{\"hello\":true}");
    assert_eq!(projection.source_protocols, vec!["json", "binary"]);
    assert_eq!(projection.recipients.len(), 1);
    assert_eq!(
        (
            projection.recipients[0].participant_id.as_str(),
            projection.recipients[0].membership_epoch
        ),
        (f.pids[1].as_str(), 1)
    );
    assert_eq!(proof.native_member(), Some((f.pids[0].as_str(), 1)));
    assert!(!format!("{projection:?}").contains("hello"));

    assert_eq!(
        before,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
}
#[test]
fn native_data_preflight_keeps_the_exact_64k_intent_available_during_a_sql_write() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let (f, mut request, parent) = data_request(true);
    let PeerCommand::NativeStream(intent) = &mut request.command else {
        panic!("fixture did not produce a Data intent");
    };
    let body = vec![0x6d_u8; 65_536];
    intent.payload["content_type"] = json!("application/octet-stream");
    intent.payload["body_encoding"] = json!("base64");
    intent.payload["body"] = json!(STANDARD.encode(&body));
    let proof = admit(&f, &request).unwrap();
    let baseline = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );

    {
        // Hold the original primary SQL mutex and a real WAL write interval.
        // The Data reads must use separate committed snapshots without creating
        // a new operation or giving a foreign peer access to the original.
        let mut primary = f.store.connection().unwrap();
        let _write = primary
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        assert!(f
            .store
            .try_native_stream_record_with_peer(&f.keys[0], &proof)
            .unwrap()
            .is_none());
        let plan = f
            .store
            .try_project_native_data_with_peer(&f.keys[0], &proof)
            .unwrap();
        assert_eq!(plan.source.parent_record_id, parent);
        assert_eq!(plan.message.bytes, body);
        assert_eq!(plan.recipients[0].participant_id, f.pids[1]);
        let foreign = f
            .store
            .try_project_native_data_with_peer(&f.keys[1], &proof)
            .unwrap_err();
        assert_eq!(foreign.code, "forbidden");
    }

    assert_eq!(
        baseline,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
}

#[test]
fn native_data_source_cannot_borrow_binding_authority_or_an_unready_native_parent() {
    let (f, mut request, _) = data_request(false);
    assert!(admit(&f, &request).is_err());
    request.command = PeerCommand::Binding;
    let proof = admit(&f, &request).unwrap();
    assert!(f
        .store
        .project_native_data_with_peer(&f.keys[0], &proof)
        .is_err());
}
#[test]
fn native_data_source_rechecks_message_label_actor_audience_and_revision() {
    let (f, request, _) = data_request(true);
    for field in [
        "label",
        "from",
        "to",
        "revision",
        "connection",
        "key",
        "device",
    ] {
        let mut invalid = request.clone();
        let PeerCommand::NativeStream(intent) = &mut invalid.command else {
            panic!()
        };
        match field {
            "label" => intent.payload["label"] = json!("not-observed"),
            "from" => {
                intent.by_participant = Some(f.pids[1].clone());
                intent.payload["from"] = json!(f.pids[1]);
            }
            "to" => intent.payload["to"] = json!(["another-conversation-participant"]),
            "revision" => intent.expected_revision = Some(2),
            "connection" => intent.connection_id = "another-native-source".into(),
            "key" => invalid.key_id = "another-key".into(),
            _ => invalid.device.id = "another-device".into(),
        }
        assert!(admit(&f, &invalid).is_err(), "{field}");
    }
}
#[test]
fn native_data_source_rechecks_every_profile_floor_and_observed_label_before_no_effect_planning() {
    for floor in 0..5 {
        let (f, request, _, origin) = data_request_origin(true, true);
        let proof = admit(&f, &request).unwrap();
        f.store
            .project_native_data_with_peer(&f.keys[0], &proof)
            .unwrap();
        drop(proof);
        match floor {
            0 => publish_session(&f, |r| r.session.media = vec!["audio".into()]),
            1 => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-data-endpoint".into(),
                            endpoint_id: f.endpoints[0].clone(),
                            expected_revision: 1,
                        },
                    )
                    .unwrap();
            }
            2 => publish_session(&f, |r| *accepted(r, &f.pids[0]) = json!({})),
            3 => publish_session(&f, |r| r.session.capabilities_offer = Some(json!({}))),
            // The engine reports the slot gone, and every observed label
            // with it.
            _ => f.retire_offer(&origin),
        }
        let refused = match admit(&f, &request) {
            Ok(proof) => f
                .store
                .project_native_data_with_peer(&f.keys[0], &proof)
                .is_err(),
            Err(_) => true,
        };
        assert!(refused, "{floor}");
        assert_eq!(f.count("operation_effects"), 1);
    }
}
#[test]
fn native_data_source_all_audience_is_current_present_epochs_and_refuses_a_left_explicit_recipient()
{
    let (f, mut request, _) = data_request(true);
    let PeerCommand::NativeStream(intent) = &mut request.command else {
        panic!()
    };
    intent.payload["to"] = json!("all");
    let proof = admit(&f, &request).unwrap();
    let all = f
        .store
        .project_native_data_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(all.recipients.len(), 4);
    drop(proof);
    // Session presence belongs to the runtime host.
    f.leave_session(1);
    let proof = admit(&f, &request).unwrap();
    assert_eq!(
        f.store
            .project_native_data_with_peer(&f.keys[0], &proof)
            .unwrap()
            .recipients
            .len(),
        3
    );
    let PeerCommand::NativeStream(intent) = &mut request.command else {
        panic!()
    };
    intent.payload["to"] = json!([f.pids[1]]);
    assert!(admit(&f, &request).is_err());
}

#[test]
fn native_data_source_creation_permission_does_not_grant_message_publication_permission() {
    let (f, request, _) = data_request_with_send(true, false);
    let before = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    assert_eq!(admit(&f, &request).err().unwrap().code, "forbidden");
    assert_eq!(
        before,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
}

mod capabilities;
mod codecs;
mod data_custody;
mod data_gate_capture;
mod data_reads;
mod data_writes;
mod gates;
mod quality;
mod queued_capture;
mod reconciliation;
mod selector_sources;

mod dtmf;
mod dtmf_recipients;

pub(super) mod credential_refresh;

mod session_codecs;

#[test]
fn empty_native_recovery_skips_external_writer_then_recovers_later_original_attempt_once() {
    use connect_protocol::transitions::OperationState;
    let (f, request, _) = parent(true, true);
    f.store
        .connection()
        .unwrap()
        .busy_timeout(Duration::ZERO)
        .unwrap();
    let mut writer = rusqlite::Connection::open(f.store.path()).unwrap();
    let held = writer
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let before = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    assert_eq!(f.store.recover_native_streams(1).unwrap(), 0);
    assert!(!held.is_autocommit(), "The independent writer remains held");
    assert_eq!(
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        ),
        before
    );
    held.rollback().unwrap();

    // Work arriving after an empty scan still uses the original command/effect.
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    // The attempt's signed deadline passes.
    let late = crate::test_clock::Clock::at(started.expires_at.unwrap());
    let effects = f.count("operation_effects");
    f.store
        .connection()
        .unwrap()
        .busy_timeout(Duration::ZERO)
        .unwrap();
    let held = writer
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let mut release = crate::NativeRecoveryWait::default();
    assert!(
        f.store
            .recover_native_streams_waiting(1, &mut release)
            .is_err(),
        "Candidates still require the write transaction"
    );
    held.rollback().unwrap();
    assert!(
        std::future::Future::poll(
            std::pin::pin!(release.released()).as_mut(),
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
        )
        .is_pending(),
        "a guard dropped after a SQL failure must not wake the same scan"
    );
    assert_eq!(f.store.recover_native_streams(1).unwrap(), 1);
    assert_eq!(f.store.recover_native_streams(1).unwrap(), 0);
    drop(late);
    let recovered = operation(&f);
    assert_eq!(recovered.record_id, started.record_id);
    assert_eq!(recovered.operation_id, started.operation_id);
    assert_eq!(recovered.state, OperationState::Unknown);
    assert_eq!(recovered.effects.len(), 1);
    assert_eq!(recovered.effects[0].id, lease.effect_id());
    assert_eq!(recovered.effects[0].attempt, started.effects[0].attempt);
    assert_eq!(
        recovered.effects[0].submission_generation,
        started.effects[0].submission_generation
    );
    assert_eq!(f.count("operation_effects"), effects);
    let proof = admit(&f, &request).unwrap();
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
}

#[test]
fn expired_native_stream_resumes_on_read_guard_release_without_another_commit() {
    use std::{
        future::Future,
        task::{Context, Waker},
    };

    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    // The attempt's signed deadline passes.
    let _late = crate::test_clock::Clock::at(started.expires_at.unwrap());
    let reader = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    let mut work = f.store.native_work_cursor().unwrap();
    work.begin_scan();
    let mut release = crate::NativeRecoveryWait::default();
    assert_eq!(
        f.store
            .recover_native_streams_waiting(1, &mut release)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(release.blocked());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(std::pin::pin!(release.released())
        .as_mut()
        .poll(&mut cx)
        .is_pending());
    // The waiter lost a select race. Release before its replacement polls.
    drop(reader);
    assert!(!work.pending(), "there was no native work commit");
    // The kernel reports the unlock through its own waiting thread. Nothing
    // here polls or retries until that one report arrives.
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), release.released())
                .await
                .expect("the release never woke the recovery")
        });
    assert!(std::pin::pin!(release.released())
        .as_mut()
        .poll(&mut cx)
        .is_pending());
    assert_eq!(
        f.store
            .recover_native_streams_waiting(1, &mut release)
            .unwrap(),
        1
    );
    assert_eq!(operation(&f).effects[0].id, lease.effect_id());
    assert!(std::pin::pin!(release.released())
        .as_mut()
        .poll(&mut cx)
        .is_pending());
    assert_eq!(f.store.recover_native_streams(1).unwrap(), 0);
}

#[test]
fn empty_periodic_recovery_keeps_limit_and_runtime_owner_checks() {
    let pair = signal_fixture::CodecPair::new();
    let f = &pair.f;
    let job = pair.first("recovery-limits");
    let mut release = crate::NativeRecoveryWait::default();
    assert_eq!(
        f.store.recover_native_streams(0).unwrap_err().code,
        "invalid-request"
    );
    assert_eq!(
        f.store.recover_native_streams(257).unwrap_err().code,
        "invalid-request"
    );
    assert_eq!(
        f.store
            .recover_native_streams_waiting(0, &mut release)
            .unwrap_err()
            .code,
        "invalid-request"
    );
    assert_eq!(
        f.store
            .recover_native_streams_waiting(257, &mut release)
            .unwrap_err()
            .code,
        "invalid-request"
    );
    f.store.require_runtime_owner().unwrap().retire();
    assert_eq!(
        f.store.recover_native_streams(1).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        f.store.read_runtime_codec(&job).err().unwrap().code,
        "forbidden"
    );
}
