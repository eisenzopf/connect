//! Physical metadata and source discrimination only, not private scene/audio qualification.
use super::*;
use crate::transitions::private_execution::sip;

#[test]
fn private_sip_source_requires_committed_readiness_and_never_seeds_public_cache() {
    let (f, parent, _, _, media, mut observed, _) = consent();
    let c = f.store.connection().unwrap();
    assert!(f
        .store
        .initial_telephone_audience_facts(&c, &media)
        .is_err());
    assert!(f
        .store
        .private_initial_telephone_origins
        .lock()
        .unwrap()
        .is_empty());
    let public = f.store.session_ready_origins.lock().unwrap().len();
    drop(c);
    observed.changed = true;
    assert!(f
        .store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .is_err());
    assert!(f
        .store
        .private_initial_telephone_origins
        .lock()
        .unwrap()
        .is_empty());
    observed.changed = false;
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    let c = f.store.connection().unwrap();
    let (_, binding, _) = f
        .store
        .initial_telephone_audience_facts(&c, &media)
        .unwrap();
    assert_eq!(binding["source_kind"], "private-initial-sip");
    assert_eq!(binding["consultation_record_id"], parent.record_id());
    assert_eq!(f.store.session_ready_origins.lock().unwrap().len(), public);
    assert_eq!(
        f.store
            .private_initial_telephone_origins
            .lock()
            .unwrap()
            .len(),
        1
    );
    assert!(f
        .store
        .sip_audience_snapshot_facts(&c, &binding, &f.cid, "session")
        .is_ok());
    assert!(f
        .store
        .sip_audience_snapshot_facts(&c, &binding, "foreign", "session")
        .is_err());
    drop(c);
    assert!(f
        .store
        .try_initial_telephone_media_read(media.clone())
        .is_err());
    assert!(f
        .store
        .try_initial_telephone_signal_read(
            media,
            crate::InitialTelephoneSignalDirection::FromTelephone
        )
        .is_err());
    // The registry and facts retain no authority reader across idle time.
    drop(
        f.store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
            ])
            .unwrap(),
    );
}

#[test]
fn private_sip_physical_metadata_is_independent_of_ended_controller_execution_but_grants_no_io() {
    for fault in 0..3 {
        let (f, parent, _, _, media, observed, _) = consent();
        f.store
            .record_private_initial_telephone_connected(media.clone(), &observed)
            .unwrap();
        let c = f.store.connection().unwrap();
        let (_, before, _) = f
            .store
            .initial_telephone_audience_facts(&c, &media)
            .unwrap();
        drop(c);
        match fault {
            0 => faults::revoke(&f, &f.keys[0]),
            1 => {
                let writer = f.controlled_conversation_writer(0);
                let c = f.store.connection_with_authority(&writer).unwrap();
                crate::identity::direct::Directory::restrict_for_test(&c, &f.keys[0], true);
            }
            _ => faults::claim(&f, &parent),
        }
        let c = f.store.connection().unwrap();
        let (_, binding, _) = f
            .store
            .initial_telephone_audience_facts(&c, &media)
            .unwrap();
        assert_eq!(binding, before, "fault {fault}");
        assert!(f
            .store
            .sip_audience_snapshot_facts(&c, &binding, &f.cid, "session")
            .is_ok());
        drop(c);
        assert!(f
            .store
            .try_private_initial_telephone_admission_read(media.clone())
            .is_err());
        assert!(f.store.try_initial_telephone_media_read(media).is_err());
    }
}

#[test]
fn private_sip_snapshot_refuses_public_kind_foreign_root_and_changed_original_physical_fields() {
    let (f, _, _, _, media, observed, _) = consent();
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    let c = f.store.connection().unwrap();
    let (_, binding, _) = f
        .store
        .initial_telephone_audience_facts(&c, &media)
        .unwrap();
    assert!(Store::recorded_sip_live(&c, &binding, f.store.runtime_epoch()).unwrap());
    for (key, value) in [
        ("consultation_record_id", json!(media.record_id())),
        ("record_id", json!("other-child")),
        ("connection_id", json!("conn-0")),
        ("runtime_connection_id", json!("other-core")),
        ("sip_call_id", json!("other-call")),
        ("generation", json!(2)),
        ("participant_id", json!(f.pids[0])),
        ("membership_epoch", json!(999)),
        ("identity_id", json!("other-identity")),
        ("endpoint_id", json!("other-endpoint")),
        ("endpoint_revision", json!(999)),
        ("device_id", json!("other-device")),
        ("endpoint_credential_id", json!(f.keys[0])),
        ("route_credential_id", json!(f.keys[0])),
        ("route_owner_id", json!("other-owner")),
        ("physical_expires_at", json!(0)),
    ] {
        let mut forged = binding.clone();
        forged[key] = value;
        assert!(
            f.store
                .sip_audience_snapshot_facts(&c, &forged, &f.cid, "session")
                .is_err(),
            "{key}"
        );
    }
    let mut public = binding.clone();
    public["source_kind"] = json!("initial-sip");
    // Strict typed deserialization also rejects smuggled private fields.
    assert!(Store::recorded_sip_live(&c, &public, f.store.runtime_epoch()).is_err());
    public
        .as_object_mut()
        .unwrap()
        .remove("consultation_record_id");
    assert!(!Store::recorded_sip_live(&c, &public, f.store.runtime_epoch()).unwrap());
    assert!(f
        .store
        .sip_audience_snapshot_facts(&c, &public, &f.cid, "session")
        .is_err());
    assert!(f
        .store
        .record_initial_telephone_audience_revision(&c, &public, f.store.runtime_epoch(), 2, 3)
        .is_err());
}

#[test]
fn private_sip_metadata_rechecks_own_keys_endpoint_device_presence_and_original_runtime() {
    for fault in 0..12 {
        let (f, _, policy, initial, media, observed, _) = consent();
        f.store
            .record_private_initial_telephone_connected(media.clone(), &observed)
            .unwrap();
        let c = f.store.connection().unwrap();
        let (_, binding, _) = f
            .store
            .initial_telephone_audience_facts(&c, &media)
            .unwrap();
        drop(c);
        match fault {
            0 => faults::revoke(&f, &policy.endpoint_credential_id),
            1 => faults::revoke(&f, &policy.route_credential_id),
            2 => faults::clear_operations(&f, &policy.endpoint_credential_id),
            3 => faults::clear_operations(&f, &policy.route_credential_id),
            4 => faults::endpoint(&f, &policy),
            5 => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeDevice {
                            operation_id: "withdraw-private-sip-source".into(),
                            device_id: initial.source().device_id.clone(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            6 => faults::remove(&f, 2),
            7 => faults::leave(&f, 2),
            _ => {
                let _writer = f.controlled_conversation_writer(2);
                invalidate(
                    &f.store,
                    initial.source().parent.record_id(),
                    match fault {
                        8 => "generation",
                        9 => "runtime",
                        10 => "core",
                        _ => "cancel",
                    },
                );
            }
        }
        let c = f.store.connection().unwrap();
        assert!(
            f.store
                .initial_telephone_audience_facts(&c, &media)
                .is_err(),
            "fault {fault}"
        );
        assert!(
            f.store
                .sip_audience_snapshot_facts(&c, &binding, &f.cid, "session")
                .is_err(),
            "fault {fault}"
        );
        // Physical observation remains distinct from permission withdrawal.
        if fault < 8 {
            assert!(
                Store::recorded_sip_live(&c, &binding, f.store.runtime_epoch()).unwrap(),
                "fault {fault}"
            );
        }
    }
}

#[test]
fn private_sip_registry_is_runtime_local_and_required_for_snapshot_resolution() {
    let (f, _, _, _, media, observed, _) = consent();
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    let c = f.store.connection().unwrap();
    let (_, binding, _) = f
        .store
        .initial_telephone_audience_facts(&c, &media)
        .unwrap();
    f.store
        .private_initial_telephone_origins
        .lock()
        .unwrap()
        .clear();
    assert!(f
        .store
        .sip_audience_snapshot_facts(&c, &binding, &f.cid, "session")
        .is_err());
    drop(c);
    // An actual trusted-observer replay can restore metadata, never an IO grant.
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    let backup = f._dir.path().join("private-source.sqlite3");
    f.store.backup(&backup).unwrap();
    let restored = open_backup(&f, &backup).unwrap();
    let c = restored.connection().unwrap();
    assert!(restored
        .private_initial_telephone_origins
        .lock()
        .unwrap()
        .is_empty());
    assert!(restored
        .initial_telephone_audience_facts(&c, &media)
        .is_err());
    assert!(restored
        .sip_audience_snapshot_facts(&c, &binding, &f.cid, "session")
        .is_err());
}

#[test]
fn private_sip_captured_revision_and_cleanup_keep_original_kind_without_reauthorizing_it() {
    let (f, parent, policy, _, media, observed, signal) = consent();
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    let binding = {
        let c = f.store.connection().unwrap();
        let (_, binding, _) = f
            .store
            .initial_telephone_audience_facts(&c, &media)
            .unwrap();
        assert_eq!(sip::receiver_revision(&c, &media).unwrap(), Some(2));
        assert!(Store::recorded_sip_live(&c, &binding, f.store.runtime_epoch()).unwrap());
        drop(c);
        // A private cut advances the volatile receiver projection. The
        // original Ready evidence in the signed child stays at revision two.
        {
            use crate::runtime_membership::topology::attempts::media as routing;
            let writer = f.controlled_conversation_writer(2);
            let c = f.store.connection_with_authority(&writer).unwrap();
            let owner = f.store.require_runtime_owner().unwrap();
            let runtime = f.store.runtime_epoch();
            let receiver = media.runtime_connection_id();
            let plan = json!({"expected_receiver_revisions": {(receiver): 2}});
            let observed = json!({"receiver_revisions": {(receiver): 3}});
            let change = routing::capture(&c, "session", &binding, runtime, 2, 3, &[])
                .unwrap()
                .expect("the signed private call is current");
            {
                let mut projections = routing::directory(&owner).unwrap().write().unwrap();
                let updates = routing::project(
                    &c,
                    &projections,
                    runtime,
                    &plan,
                    std::slice::from_ref(&binding),
                    &observed,
                    &[change],
                )
                .unwrap();
                assert_eq!(updates.len(), 1);
                let next = updates.into_iter().next().unwrap();
                assert_eq!(next.connection, media.connection_id());
                projections.insert(next.connection.clone(), next);
            }
            assert!(
                routing::capture(&c, "session", &binding, runtime, 2, 3, &[])
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            sip::receiver_revision(&f.store.connection().unwrap(), &media).unwrap(),
            Some(3)
        );
        assert_eq!(
            proof(&f.store, parent.record_id()).connected.unwrap()["stream_revision"],
            2
        );
        faults::revoke(&f, &policy.endpoint_credential_id);
        let c = f.store.connection().unwrap();
        assert!(Store::recorded_sip_live(&c, &binding, f.store.runtime_epoch()).unwrap());
        assert!(!Store::recorded_sip_departure(&c, &binding, f.store.runtime_epoch()).unwrap());
        binding
    };
    f.store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
        .unwrap();
    assert!(f
        .store
        .private_initial_telephone_origins
        .lock()
        .unwrap()
        .is_empty());
    let c = f.store.connection().unwrap();
    assert!(!Store::recorded_sip_live(&c, &binding, f.store.runtime_epoch()).unwrap());
    assert!(Store::recorded_sip_departure(&c, &binding, f.store.runtime_epoch()).unwrap());
    let mut public = binding.clone();
    public["source_kind"] = json!("initial-sip");
    public
        .as_object_mut()
        .unwrap()
        .remove("consultation_record_id");
    assert!(!Store::recorded_sip_departure(&c, &public, f.store.runtime_epoch()).unwrap());
    let mut foreign = binding;
    foreign["consultation_record_id"] = json!("other-root");
    assert!(!Store::recorded_sip_departure(&c, &foreign, f.store.runtime_epoch()).unwrap());
}
