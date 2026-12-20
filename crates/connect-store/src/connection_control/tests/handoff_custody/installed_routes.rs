//! Store epoch proof only; actual Core cut/decoded IO are separate server proofs.
use super::*;
use crate::changed_rows::Changed as _;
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
fn committed_observer_fences_existing_and_reinstalled_rtp_publish_routes_only() {
    use connect_protocol::session_control::{Action, Request};

    let (f, sources, _, _) = consultation_reads::fixture();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let install = |target, source| {
        let route = request(&sources, target, source);
        f.store
            .try_install_native_selected_rtp(
                &route.target,
                route.source.as_deref(),
                &route.footprint,
                |_| Ok(()),
            )
            .unwrap()
    };
    let set_role = |role: &str, id: &str| {
        let revision = f
            .store
            .session_view(&f.keys[0], &f.cid, sources[0].session_id())
            .unwrap()
            .topology_revision;
        f.store
            .execute(
                &f.keys[0],
                &connect_protocol::Operation::SessionControl {
                    request: Request {
                        operation_id: id.into(),
                        conversation_id: f.cid.clone(),
                        session_id: sources[0].session_id().into(),
                        by_participant: None,
                        expected_revision: Some(revision),
                        action: Action::Role {
                            participant_id: sources[0].participant_id().into(),
                            role: role.into(),
                        },
                    },
                },
            )
            .unwrap();
    };
    let publish = install(0, None);
    let to_listener = install(1, Some(0));
    let independent = install(1, Some(2));
    let publish_epoch = publish.packet_epoch();
    let listener_epoch = to_listener.packet_epoch();
    let independent_epoch = independent.packet_epoch();
    assert!(publish_epoch.current() && listener_epoch.current() && independent_epoch.current());

    set_role("observer", "public-role-demotion");
    assert!(!publish_epoch.current() && !listener_epoch.current());
    assert!(publish.admit().is_err() && to_listener.admit().is_err());
    assert!(independent_epoch.current() && independent.admit().is_ok());

    // Control may rebuild selected routes while the native mixer still has the
    // earlier role. The same committed rights must fence every such installation.
    let muted_publish = install(0, None);
    let muted_to_listener = install(1, Some(0));
    for edge in [&muted_publish, &muted_to_listener] {
        assert!(!edge.packet_epoch().current());
        assert!(edge.admit().is_err());
    }
    let listening = install(0, Some(2));
    assert!(listening.packet_epoch().current() && listening.admit().is_ok());

    set_role("participant", "public-role-restoration");
    assert!(!publish_epoch.current() && !listener_epoch.current());
    assert!(independent_epoch.current() && independent.admit().is_ok());
    assert!(install(0, None).admit().is_ok());
    assert!(install(1, Some(0)).admit().is_ok());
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
    .changed();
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
        c.execute("UPDATE credentials SET operations=json_insert(operations,'$[#]','unused.probe') WHERE id=?1",[&f.keys[2]]).changed();
    }
    {
        let c = f.change_fixture();
        c.execute("UPDATE credentials SET operations=(SELECT json_group_array(value) FROM json_each(credentials.operations) WHERE value!='unused.probe') WHERE id=?1",[&f.keys[2]]).changed();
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
    assert!(store
        .try_native_media_read(recipient, Some(refreshed))
        .is_err());
    let applied = attempt
        .applied(BTreeMap::from([(
            original.offer_record_id().to_owned(),
            target.expected_credential_revision() + 1,
        )]))
        .unwrap();
    store
        .record_native_credential_refresh_applied(&applied)
        .unwrap();
    drop(proof);

    assert!(!old.packet_epoch().current());
    assert_eq!(
        refreshed.runtime_connection_id(),
        original.runtime_connection_id()
    );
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

#[cfg(feature = "test-support")]
#[test]
fn pilot_handoff_projection_matches_original_selected_routes_with_less_sql() {
    use crate::native_handoff_pilot_for_test::{scope, PilotRun};
    let _exclusive = crate::native_handoff_pilot_for_test::exclusive_unit_test();
    let pilot = PilotRun::start();
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let admission = attempt.admission();
    let selected = || {
        [
            (1, None),
            (2, None),
            (1, Some(2)),
            (2, Some(1)),
            (0, Some(1)),
            (0, Some(2)),
        ]
        .into_iter()
        .map(|(target, source)| request(&sources, target, source))
        .collect()
    };

    // One Started attempt, Writer, physical origin set, immutable DB state and
    // route list. Hold the primary SQL connection throughout both selections.
    // Building either set of permits cannot publish through Core.
    let primary = f.store.connection().unwrap();
    pilot.reset_after_calibration();
    let baseline = scope("baseline_selected", || {
        f.store
            .stage_native_handoff_rtp_cut_unoptimized_for_test(&admission, &cut, selected())
    })
    .unwrap();
    let candidate = scope("candidate_selected", || {
        f.store
            .stage_native_handoff_rtp_cut(&admission, &cut, selected())
    })
    .unwrap();

    assert_eq!(candidate.len(), 6);
    assert_eq!(candidate.len(), baseline.len());
    for (proposed, original) in candidate.iter().zip(&baseline) {
        let left = proposed.facts();
        let right = original.facts();
        assert_eq!(
            left.target().runtime_connection_id,
            right.target().runtime_connection_id
        );
        assert_eq!(left.target().presence_role, right.target().presence_role);
        assert_eq!(left.target().offer, right.target().offer);
        assert_eq!(
            left.source()
                .map(|s| (&s.runtime_connection_id, &s.presence_role)),
            right
                .source()
                .map(|s| (&s.runtime_connection_id, &s.presence_role))
        );
        assert_eq!(left.expires_at(), right.expires_at());
        assert_eq!(left.permits_subscriptions(), right.permits_subscriptions());
    }
    let report = pilot.report();
    let baseline_sql = &report.scopes["baseline_selected"].sql;
    let candidate_sql = &report.scopes["candidate_selected"].sql;
    let decisions = &report.scopes["pilot_selected_route_decision"];
    assert_eq!(decisions.calls, 6);
    assert_eq!(decisions.sql.top_level(), 0);
    assert_eq!(baseline_sql.dml, 0);
    assert_eq!(candidate_sql.dml, 0);
    assert!(candidate_sql.select > 0);
    assert!(candidate_sql.select < baseline_sql.select);
    assert!(candidate_sql.top_level() < baseline_sql.top_level());
    eprintln!(
        "Matched Session/Observe original route projection: physical_origins=3 edges=6 baseline_select={} candidate_select={} baseline_total={} candidate_total={} pure_edge_sql={}",
        baseline_sql.select, candidate_sql.select, baseline_sql.top_level(), candidate_sql.top_level(), decisions.sql.top_level()
    );
    drop(primary);
    drop(baseline);
    let routes: Vec<_> = candidate.into_iter().map(|p| p.into_binding(())).collect();
    drop(cut);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    for (i, route) in routes.iter().enumerate() {
        assert_eq!(
            route.admit().is_ok(),
            matches!(i, 0 | 4),
            "revocation must invalidate exactly routes depending on endpoint 2"
        );
    }
}

#[test]
fn pilot_handoff_projection_denies_unselected_senders_formats_and_foreign_original() {
    #[cfg(feature = "test-support")]
    let _exclusive = crate::native_handoff_pilot_for_test::exclusive_unit_test();
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, mut cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let admission = attempt.admission();
    let mut wrong_format = request(&sources, 1, Some(2));
    wrong_format.footprint.target =
        BTreeSet::from([EstablishedRtpFormat::new("audio", "unnegotiated").unwrap()]);
    for denied in [
        vec![request(&sources, 0, None)],
        vec![request(&sources, 1, Some(0))],
        vec![wrong_format],
        vec![request(&sources, 0, Some(1)), request(&sources, 0, Some(1))],
    ] {
        assert_eq!(
            f.store
                .stage_native_handoff_rtp_cut(&admission, &cut, denied)
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
    }
    let (other, foreign_sources, foreign_origin) = fixture(OutgoingDisposition::Observe);
    let other_lease = prepare(
        &other,
        &foreign_sources,
        &foreign_origin,
        OutgoingDisposition::Observe,
    );
    let foreign = begin(&other, other_lease);
    assert!(f
        .store
        .stage_native_handoff_rtp_cut(&foreign.admission(), &cut, vec![request(&sources, 1, None)])
        .is_err());
    // Use the real contraction used on the publication clock. Even though
    // the original writer is still held, an expired cut can never issue permits.
    assert!(cut.limit(crate::now()).is_err());
    assert_eq!(
        f.store
            .stage_native_handoff_rtp_cut(&admission, &cut, vec![request(&sources, 1, None)])
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
}
