//! Store epoch proof only; actual Core cut/decoded IO are separate server proofs.
use super::*;
use crate::{EstablishedRtpFootprint, EstablishedRtpFormat, NativeEstablishedRouteRequest};

fn request(
    sources: &[Arc<NativeMediaOrigin>],
    target: usize,
    source: Option<usize>,
) -> NativeEstablishedRouteRequest {
    let audio = BTreeSet::from([EstablishedRtpFormat::new("audio", "opus").unwrap()]);
    NativeEstablishedRouteRequest {
        target: sources[target].clone(),
        source: source.map(|id| sources[id].clone()),
        footprint: EstablishedRtpFootprint {
            target: audio.clone(),
            source: source.map(|_| audio),
        },
    }
}

#[test]
fn installed_handoff_routes_outlive_command_reader_and_matching_writer_without_receipt() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Leave);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Leave);
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let cutoff = cut.expires_at();
    let admission = attempt.admission();
    // The departing endpoint and invented pairs never receive a public grant.
    assert!(f
        .store
        .stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 0, None)])
        .is_err());
    assert!(f
        .store
        .stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 1, Some(0))])
        .is_err());
    let routes = f
        .store
        .stage_native_handoff_rtp_cut(
            &admission,
            &cut,
            vec![
                request(&sources, 1, None),
                request(&sources, 2, None),
                request(&sources, 1, Some(2)),
                request(&sources, 2, Some(1)),
            ],
        )
        .unwrap()
        .into_iter()
        .map(|permit| {
            assert!(permit.facts().expires_at() > cutoff + 10);
            assert!(!permit.facts().target().handoff_preparation);
            permit.into_binding(())
        })
        .collect::<Vec<_>>();
    drop(cut);
    let writer = f.controlled_conversation_writer(0);
    let mut c = f.store.connection_with_authority(&writer).unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    tx.execute(
        "UPDATE conversations SET metadata_json='{}' WHERE id=?1",
        [&f.cid],
    )
    .unwrap();
    while crate::now() <= cutoff {
        for route in &routes {
            assert!(route.admit().is_ok() && route.packet_epoch().current());
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    tx.commit().unwrap();
    drop(c);
    drop(writer);
    for route in &routes {
        assert!(route.packet_epoch().current());
    }
    // Settlement/cancellation of the executor is distinct from the actual
    // endpoint credential that owns the new media session.
    cancel(&f, &origin);
    for route in &routes {
        assert!(route.admit().is_ok());
    }
    // Force a real affected credential recheck after operation.cancel without
    // removing the endpoint's connection/handoff/subscription rights.
    {
        let c = f.change_fixture();
        c.execute("UPDATE credentials SET operations=json_insert(operations,'$[#]','unused.probe') WHERE id=?1",[&f.keys[2]]).unwrap();
    }
    {
        let c = f.change_fixture();
        c.execute("UPDATE credentials SET operations=(SELECT json_group_array(value) FROM json_each(credentials.operations) WHERE value!='unused.probe') WHERE id=?1",[&f.keys[2]]).unwrap();
    }
    for route in &routes {
        assert!(
            route.admit().is_ok(),
            "cancelled receipt cannot erase admitted physical route during revalidation"
        );
    }
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(
        routes[0].admit().is_ok(),
        "unaffected retained unary remains current"
    );
    for route in &routes[1..] {
        assert!(
            route.admit().is_err(),
            "candidate or directed candidate pair is withdrawn"
        );
    }
}

#[test]
fn installed_handoff_observer_never_becomes_a_source_and_exact_codec_is_required() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let admission = attempt.admission();
    let observer = f
        .store
        .stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 0, Some(1))])
        .unwrap();
    assert_eq!(observer[0].facts().target().presence_role, "observer");
    assert!(f
        .store
        .stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 1, Some(0))])
        .is_err());
    assert!(f
        .store
        .stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 0, None)])
        .is_err());
    let mut wrong = request(&sources, 1, Some(2));
    wrong.footprint.target =
        BTreeSet::from([EstablishedRtpFormat::new("audio", "unnegotiated").unwrap()]);
    assert!(f
        .store
        .stage_native_handoff_rtp_cut(&admission, &cut, vec![wrong])
        .is_err());
}

#[test]
fn settled_handoff_installs_new_selected_rtp_for_exact_current_directions() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();

    let mut bindings = Vec::new();
    for (receiver, publisher) in [(1, 2), (2, 1), (0, 1)] {
        let route = request(&sources, receiver, Some(publisher));
        let read = f
            .store
            .try_native_media_read_for_selected_rtp(&route.target, route.source.as_deref())
            .unwrap();
        let temporary_cutoff = read.expires_at();
        let installed = f
            .store
            .try_install_native_selected_rtp_with_read(
                &route.target,
                route.source.as_deref(),
                &read,
                &route.footprint,
                |facts| {
                    assert!(facts.expires_at() > temporary_cutoff + 10);
                    assert_eq!(
                        facts.target().runtime_connection_id,
                        route.target.runtime_connection_id()
                    );
                    assert_eq!(facts.target().presence_role == "observer", receiver == 0);
                    assert!(!facts.target().handoff_preparation);
                    Ok(())
                },
            )
            .unwrap();
        bindings.push(installed);
    }
    for (receiver, publisher) in [(1, Some(0)), (0, None)] {
        let route = request(&sources, receiver, publisher);
        assert!(f
            .store
            .try_install_native_selected_rtp(
                &route.target,
                route.source.as_deref(),
                &route.footprint,
                |_| Ok(()),
            )
            .is_err());
    }
    let writer = f.controlled_conversation_writer(0);
    let mut c = f.store.connection_with_authority(&writer).unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    assert!(bindings.iter().all(|route| route.packet_epoch().current()));
    tx.commit().unwrap();
    drop(c);
    drop(writer);

    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(!bindings[0].packet_epoch().current());
    assert!(!bindings[1].packet_epoch().current());
    assert!(
        bindings[2].packet_epoch().current(),
        "revoking an endpoint must preserve a separately selected directed pair"
    );
}

#[test]
fn settled_handoff_adopts_only_its_applied_same_device_credential() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let store = &f.store;
    let _watch = store.start_media_authorization_watcher().unwrap();
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    store.complete_native_handoff(&receipt).unwrap().unwrap();
    let original = &sources[2];
    let recipient = &sources[1];
    let old = store
        .try_install_native_established_media(recipient, Some(original), |_| Ok(()))
        .unwrap();
    let unaffected = store
        .try_install_native_established_media(&sources[0], Some(recipient), |_| Ok(()))
        .unwrap();

    let actor = store.revalidate(&f.keys[2]).unwrap();
    let next = store
        .issue(&actor.identity_id, actor.scope, crate::now() + 900)
        .unwrap();
    let key_id = "native-key-2";
    let key = store
        .resolve_peer_signing_key(&f.keys[2], "tnt_default", key_id, "EdDSA")
        .unwrap();
    store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "bind-rotated-handoff-credential".into(),
                identity_id: actor.identity_id,
                credential_id: next.id.clone(),
                device_id: "device-2".into(),
                key_id: key_id.into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(key.public_key),
                not_before: key.not_before,
                expires_at: key.expires_at,
                expected_revision: Some(0),
            },
        )
        .unwrap();
    let binding_request = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[2].clone(), next.id.clone()],
        device: crate::PeerDeviceClaim {
            id: "device-2".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: key_id.into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::Binding,
    };
    let (proof, plan) = store
        .admit_native_credential_refresh(
            &binding_request,
            std::slice::from_ref(original),
            &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    let target = &plan.targets()[0];
    let refreshed = target.next();
    let attempt = store
        .prepare_native_credential_refresh(&plan, &proof, "settled-handoff-rekey")
        .unwrap();
    store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    assert!(store.try_native_media_read(recipient, Some(refreshed)).is_err());
    let applied = attempt
        .applied(BTreeMap::from([(
            original.offer_record_id().to_owned(),
            target.expected_credential_revision() + 1,
        )]))
        .unwrap();
    store.record_native_credential_refresh_applied(&applied).unwrap();
    drop(proof);

    assert!(!old.packet_epoch().current());
    assert_eq!(refreshed.runtime_connection_id(), original.runtime_connection_id());
    assert_eq!(refreshed.generation(), original.generation());
    let installed = store
        .try_install_native_selected_rtp(
            recipient,
            Some(refreshed),
            &request(&sources, 1, Some(2)).footprint,
            |_| Ok(()),
        )
        .unwrap();
    let admin = store.revalidate(&f.admin).unwrap();
    store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(installed.packet_epoch().current());
    assert!(unaffected.packet_epoch().current());
    store.revoke(&admin, &next.id).unwrap();
    assert!(!installed.packet_epoch().current());
    assert!(unaffected.packet_epoch().current());
}

#[test]
fn first_started_writer_seals_public_routes_while_command_sql_is_occupied() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let sql = f.store.connection().unwrap();
    let result = f.store.stage_native_handoff_rtp_cut(
        &attempt.admission(),
        &cut,
        vec![request(&sources, 1, Some(2))],
    );
    eprintln!(
        "original Started Writer, held primary, route seal error={:?}",
        result.as_ref().err()
    );
    let permit = result.unwrap().pop().unwrap();
    assert_eq!(
        permit.facts().target().runtime_connection_id,
        sources[1].runtime_connection_id()
    );
    assert!(cut.current());
    drop(sql);
    drop(cut);
    let row = status(&f, &origin);
    assert_eq!(row.effects.len(), 1);
    assert_eq!(row.effects[0].id, attempt.attempt_binding().2);
    assert_eq!(row.effects[0].state, EffectState::Submitting);
}

#[test]
fn busy_route_sealing_releases_writer_and_reuses_exact_started_handoff() {
    use std::time::Duration;
    let (f, sources, origin) = fixture(OutgoingDisposition::Leave);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Leave);
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (original, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let admission = original.admission();
    let store = &f.store;
    let readers = (0..4)
        .map(|_| store.snapshot_reader.take(None).unwrap())
        .collect::<Vec<_>>();
    let refusal =
        store.stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 1, Some(2))]);
    assert_eq!(refusal.err().unwrap().code, "authority-busy");
    drop(cut);
    drop(readers);

    let wait = crate::AuthorityWait::new(Duration::from_secs(2));
    let same = store
        .try_native_handoff_started_scene_write(&admission, &wait)
        .unwrap();
    let permit = store
        .stage_native_handoff_rtp_cut(&admission, &same, vec![request(&sources, 1, Some(2))])
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        permit.facts().target().runtime_connection_id,
        sources[1].runtime_connection_id()
    );
    drop(same);
    let record = status(&f, &origin);
    assert_eq!(record.record_id, original.attempt_binding().0);
    assert_eq!(record.effects.len(), 1);
    assert_eq!(record.effects[0].id, original.attempt_binding().2);
    assert_eq!(record.effects[0].attempt, 1);
    assert_eq!(record.effects[0].state, EffectState::Submitting);
}
