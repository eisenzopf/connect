//! Controlled Store readiness facts. Actual physical readiness belongs to the
//! production listener/SDK suite; these fixtures cannot qualify media IO.
use super::*;

// The Session owner decides when a Session starts from the connections the
// Store reports (connect-service
// `start_counts_current_participant_epochs_not_the_number_of_ready_devices`).
fn record(f: &Fixture, origin: &crate::NativeMediaOrigin) {
    let read = f.store.try_native_media_read(origin, None).unwrap();
    f.store
        .record_native_connection_flow(origin, &read, &observed(origin))
        .unwrap();
}
#[test]
fn session_activation_reports_each_observed_connection_with_its_own_participant() {
    let (f, _, leases) = signal_fixture::signal_trio();
    let mut expected = Vec::new();
    assert!(
        ready(&f).is_empty(),
        "a ready answer is not an observed flow"
    );
    for lease in &leases {
        let origin = lease.origin();
        record(&f, origin);
        expected.push((
            origin.connection_id().to_owned(),
            origin.participant_id().to_owned(),
            origin.membership_epoch(),
        ));
        expected.sort();
        let rows = || {
            f.store
                .observed_session_offers(&f.cid, "session", None)
                .unwrap()
                .into_iter()
                .map(|(_, r)| (r.connection.connid, r.connection.participant_id, r.epoch))
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(), expected);
        // Observing the same connection again does not add another.
        record(&f, origin);
        assert_eq!(rows(), expected);
        assert_eq!(state(&f, origin), "accepted", "only its owner starts it");
    }
    assert_eq!(expected.len(), 3);
    let people: std::collections::BTreeSet<_> = expected.iter().map(|r| &r.1).collect();
    assert_eq!(people, f.pids[..3].iter().collect());
}
#[test]
fn session_activation_excludes_retired_foreign_runtime_and_revoked_ready_sources() {
    use connect_protocol::provisioning::ProvisioningCommand;
    // The Session owner starts a Session from these observed, current offers.
    // Its own rule for counting them is
    // `start_counts_current_participant_epochs_not_the_number_of_ready_devices`.
    let observe = |f: &Fixture, store: &Store, origin: &crate::NativeMediaOrigin| {
        let read = f.store.try_native_media_read(origin, None)?;
        store.record_native_connection_flow(origin, &read, &observed(origin))
    };
    let ready = |f: &Fixture| {
        f.store
            .observed_session_offers(&f.cid, "session", None)
            .unwrap()
            .into_iter()
            .map(|(_, row)| row.connection.connid)
            .collect::<Vec<_>>()
    };
    for mode in [
        "retired",
        "runtime",
        "key",
        "device",
        "endpoint",
        "credential",
        "permission",
    ] {
        let (f, request, leases) = signal_fixture::native_pair();
        let [source, peer] = [leases[0].origin(), leases[1].origin()];
        if mode == "runtime" {
            // Another installation handle never observed this physical offer.
            let foreign = Store::open_administration(f.store.path(), Limits::default()).unwrap();
            assert!(observe(&f, &foreign, source).is_err());
            assert!(ready(&f).is_empty());
            continue;
        }
        observe(&f, &f.store, source).unwrap();
        assert_eq!(ready(&f), [source.connection_id()], "{mode}");
        let command = match mode {
            "retired" => {
                leases[0].retire();
                None
            }
            "credential" => {
                f.revoke_key(&f.keys[0]);
                None
            }
            "permission" => {
                f.set_operations(&f.keys[0], &["session_get".into()]);
                None
            }
            "key" => Some(ProvisioningCommand::RevokeSigningKey {
                operation_id: "withdraw-ready-source".into(),
                key_id: request.key_id.clone(),
                expected_revision: 0,
            }),
            "device" => Some(ProvisioningCommand::RevokeDevice {
                operation_id: "withdraw-ready-source".into(),
                device_id: request.device.id.clone(),
                expected_revision: 0,
            }),
            _ => Some(ProvisioningCommand::RevokeEndpoint {
                operation_id: "withdraw-ready-source".into(),
                endpoint_id: f.endpoints[0].clone(),
                expected_revision: 1,
            }),
        };
        if let Some(command) = command {
            f.store.execute_provisioning(&f.admin, command).unwrap();
        }
        // The last participant becomes ready only now.
        observe(&f, &f.store, peer).unwrap();
        assert_eq!(ready(&f), [peer.connection_id()], "{mode}");
        assert!(observe(&f, &f.store, source).is_err(), "{mode}");
    }
}
/// A restarted process holds the journaled offers but observed no flow. It
/// must not present an earlier process's connection as a live one.
#[test]
fn session_activation_never_reconstructs_actual_origins_from_observed_rows() {
    let (f, _, leases) = signal_fixture::native_pair();
    for lease in &leases {
        record(&f, lease.origin());
    }
    assert_eq!(ready(&f).len(), 2);
    let path = f.store.path().to_path_buf();
    let cid = f.cid.clone();
    let Fixture {
        store,
        signal_writer,
        packet_scope,
        _dir,
        ..
    } = f;
    let [first, second] = leases;
    let origin = first.origin().clone();
    drop((first, second, packet_scope, signal_writer, store));
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    store.load_runtime_memberships().unwrap();
    let journaled: u64 = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM durable_journal_facts WHERE instr(body,?1)>0",
            [origin.connection_id().as_bytes()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(journaled > 0, "the offer itself is journaled");
    assert!(store
        .observed_session_offers(&cid, "session", None)
        .unwrap()
        .is_empty());
    assert!(store.try_native_media_read(&origin, None).is_err());
}

#[test]
fn initial_activation_reports_latest_captured_codec_bindings_without_rewriting_first_flow() {
    use crate::connection_control::tests::control_receipt::Attempt;
    use connect_protocol::native_streams::{CodecBinding, CodecObservation};
    let (f, mut request, leases) = signal_fixture::native_pair();
    let origin = leases[0].origin();
    record(&f, origin);
    record(&f, leases[1].origin());
    let offered = || {
        let mut rows = f
            .store
            .observed_session_offers(&f.cid, "session", None)
            .unwrap();
        let own = rows
            .iter()
            .position(|(_, r)| r.connection.connid == origin.connection_id())
            .unwrap();
        let own = rows.remove(own);
        assert_eq!(rows.len(), 1);
        let first = observed(leases[1].origin()).0.negotiated_capabilities;
        assert_eq!(rows[0].1.capabilities, first, "the peer did not change");
        own
    };
    let (earlier, row) = offered();
    let first = observed(origin).0.negotiated_capabilities;
    assert_eq!(row.capabilities, first);
    request.command = PeerCommand::NativeStream(connect_protocol::native_streams::Intent {
        operation_id: "activation-latest-codec".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        command: connect_protocol::native_streams::Command::Update,
        payload: json!({"action":"codec-renegotiate","streams":["audio"],"codec_preferences":["opus"]}),
    });
    let proof = f
        .store
        .admit_session_control_peer(&request, &AuthorityWait::new(Duration::from_secs(1)), None)
        .unwrap()
        .unwrap();
    let control = f.store.prepare_session_control(&proof).unwrap();
    let mut slot = control.reserve(&f.store, &proof).unwrap();
    let changed = CodecObservation {
        connection_id: origin.connection_id().into(),
        stream_revision: 2,
        resources_changed: true,
        codec_bindings: vec![CodecBinding {
            stream_id: "audio".into(),
            medium: "audio".into(),
            direction: "sendrecv".into(),
            codec: json!({"name":"opus","params":{"sample_rate":48000,"channels":1,"payload_type":111}}),
            stream_local_id: 9,
            stream_generation: 2,
            connection_generation: origin.generation(),
        }],
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let writer = f.signal_writer.as_ref().unwrap();
            let issued = Attempt::begin(writer, &control).await;
            issued.dispatch(&mut slot, &control).unwrap();
            let (row, mut receipt) = issued.finish(&changed, false).await;
            slot.publish(&control, &mut receipt, &row).unwrap();
        });
    assert!(!earlier.current(), "a projection made before the change");
    let (_, row) = offered();
    assert_eq!(row.capabilities["audio_codecs"][0]["name"], "opus");
    assert_ne!(row.capabilities, first);
    // The first observation itself is not rewritten.
    let mut again = observed(origin);
    again.0.stream_revision = 2;
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let kept = f
        .store
        .record_native_connection_flow(origin, &read, &again)
        .unwrap();
    assert_eq!(kept.negotiated_capabilities, first);
    assert_eq!(kept.stream_revision, 1);
}
