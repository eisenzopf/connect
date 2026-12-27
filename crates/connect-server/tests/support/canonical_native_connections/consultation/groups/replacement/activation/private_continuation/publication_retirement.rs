//! Private-only revocation after the real Core switch, before durable Ready.
//! Every selected Weak proof is checked while the canonical server and an
//! independent signed physical control peer are still live. These observations
//! say nothing about allocator arenas, RSS, or unobserved resources.
use super::*;
use futures_util::FutureExt;
use std::{any::Any, panic::AssertUnwindSafe, sync::Weak};

type Owner = (&'static str, &'static str, Weak<dyn Any + Send + Sync>);

#[tokio::test]
async fn production_private_partner_revocation_after_core_move_captures_once_stops_and_releases_live_server_owners(
) {
    exercise(Case::RevokedPartnerAfterCommit).await;
}

#[tokio::test]
async fn production_private_held_remote_revocation_after_core_move_captures_once_stops_and_releases_live_server_owners(
) {
    exercise(Case::RevokedRemoteAfterCommit).await;
}

#[tokio::test]
async fn production_private_partner_revocation_after_install_stops_before_session_projection() {
    exercise(Case::RevokedPartnerAfterInstall).await;
}

#[tokio::test]
async fn production_private_held_remote_revocation_after_install_stops_before_session_projection() {
    exercise(Case::RevokedRemoteAfterInstall).await;
}

pub(super) async fn observe(
    f: &Fixture,
    runtime: &str,
    label: &'static str,
    cutoff: tokio::time::Instant,
) -> Vec<Owner> {
    let owners = loop {
        let (result, blocked) = rvoip_core::staged_streams::metadata_release::recording(|| {
            f.server
                .service
                .canonical_staged_media_weak_owners_for_test("native-session", runtime)
        });
        match result {
            Ok(owners) => break owners,
            Err(error) if error.code == "authority-busy" && !blocked.is_empty() => {
                tokio::time::timeout_at(cutoff, blocked.released())
                    .await
                    .expect("the original Core metadata owner never released its lock");
            }
            Err(error) => panic!("exact {label} media owners were unavailable: {error:?}"),
        }
    };
    for required in ["controller", "port", "mixer-decoder", "mixer-encoder"] {
        assert!(
            owners
                .iter()
                .any(|(kind, owner)| *kind == required && owner.upgrade().is_some()),
            "{label} omitted its actual {required} owner"
        );
    }
    assert!(owners.iter().all(|(_, owner)| owner.upgrade().is_some()));
    owners
        .into_iter()
        .map(|(kind, owner)| (label, kind, owner))
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn finish(
    f: Fixture,
    mut peers: Vec<Peer>,
    group: Group,
    mut controller: CanonicalHttpClient,
    command: TransitionCommand,
    credential: String,
    prepared: OperationRecord,
    candidate: String,
    old_core: String,
    partner_core: String,
    public_core: String,
    cutoff: tokio::time::Instant,
    pause: connect_service::canonical_media_projection_fixture::ReplacementProjectionPause,
    mut owners: Vec<Owner>,
    decoder: decoded_readiness::Prepared,
    case: Case,
) {
    let mut independent = None;
    let mut pause_entered = false;
    let mut committed = None;
    // Catch only to join the original owners before reporting the same panic.
    // No failure is converted to a successful verdict, retry, or wider budget.
    let verdict = AssertUnwindSafe(async {
        let identity = f
            .server
            .durable_identity("private-retirement-control-probe")
            .await
            .id;
        let control_config =
            party_with_capabilities(&f, &identity, 487, false, vec!["audio".into()]);
        independent = Some(CanonicalClient::open(control_config).await.unwrap());
        alive(independent.as_mut().unwrap(), cutoff).await;
        let frozen = decoded_readiness::confirm_private_pair(
            &mut peers,
            &group,
            decoder,
            &mut controller,
            &command,
            &prepared,
        )
        .await;
        tokio::time::timeout_at(
            cutoff.min(tokio::time::Instant::now() + Duration::from_secs(5)),
            pause.entered(),
        )
        .await
        .expect("actual private move never reached the post-Core boundary");
        pause_entered = true;
        let pending = status(&f, &credential, &command.operation_id).await;
        assert_eq!(pending.record_id, prepared.record_id);
        assert_eq!(pending.state, OperationState::Committing);
        let (target_core, granted) = pause
            .pending_private_pair(
                &candidate,
                &prepared.record_id,
                &group.record,
                &partner_core,
            )
            .unwrap();
        assert!(granted);
        assert!(pending.result.is_none());
        movement(&f, &command, &group.record, &prepared.record_id, false);
        actual_routes(&f, &old_core, &target_core, true);
        let plan = assert_private_ancestry(&f, &group.record, &peers[1].id, &peers[2].id);
        owners.extend(
            observe(
                &f,
                &target_core,
                "target",
                cutoff.min(tokio::time::Instant::now() + Duration::from_secs(2)),
            )
            .await,
        );
        let roots = f
            .server
            .service
            .private_replacement_owners_for_test(&pause, &prepared.record_id, &group.record)
            .unwrap();
        assert_eq!(roots.len(), 4);
        assert!(roots.iter().all(|owner| owner.upgrade().is_some()));
        owners.extend(
            roots
                .into_iter()
                .map(|owner| ("target", "replacement-root-or-policy", owner)),
        );
        assert_eq!(
            pause.private_directions(&prepared.record_id, &partner_core),
            Some((true, true))
        );
        assert_eq!(
            pause
                .pending_private_pair(&candidate, &prepared.record_id, &group.record, &public_core)
                .unwrap(),
            (target_core.clone(), false),
            "pending private media cannot fall back to the held public remote"
        );
        assert!(
            f.server
                .store
                .held_origin_for_test("native-session", &candidate)
                .is_err(),
            "a pending private successor must not be installed for ordinary access"
        );
        // Revoke the exact signed physical key sealed by the original
        // consultation. The codec sender has a distinct bootstrap key.
        let selection: Value = serde_json::from_str(plan["selection"].as_str().unwrap()).unwrap();
        let (index, runtime, binding) = match case {
            Case::RevokedPartnerAfterCommit | Case::RevokedPartnerAfterInstall => (
                2,
                &partner_core,
                selection["private"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|v| v["connection_id"] == peers[2].id)
                    .unwrap(),
            ),
            Case::RevokedRemoteAfterCommit | Case::RevokedRemoteAfterInstall => {
                (0, &public_core, &selection["remote"])
            }
            _ => unreachable!(),
        };
        let enrolled = peers[index].config.as_ref().unwrap();
        assert_eq!(binding["connection_id"], peers[index].id);
        assert_eq!(binding["runtime_connection_id"], *runtime);
        assert_eq!(binding["generation"], 1);
        assert_eq!(binding["participant_id"], peers[index].participant);
        assert_eq!(binding["device_id"], enrolled.device_id);
        assert_eq!(binding["key_id"], enrolled.signing_key_id);
        let key = enrolled.signing_key_id.clone();
        assert_ne!(key, f.client.signing_key_id);
        assert_ne!(key, peers[3].config.as_ref().unwrap().signing_key_id);
        revoke_original_key(
            &f,
            key,
            cutoff,
            "private-key-revoked-after-actual-core-move",
        )
        .await;
        assert_eq!(
            pause.private_directions(&prepared.record_id, &partner_core),
            Some((false, false)),
            "both already-issued packet epochs must refuse before projection resumes"
        );
        alive(independent.as_mut().unwrap(), cutoff).await;
        movement(&f, &command, &group.record, &prepared.record_id, false);
        pause.release();
        tokio::time::timeout_at(cutoff, pause.left()).await.unwrap();
        let stopped = tokio::time::timeout_at(
            cutoff,
            wait_state(&f, &credential, &command.operation_id, true),
        )
        .await
        .expect("the known actual private move must settle within its original cutoff");
        assert_eq!(stopped.record_id, prepared.record_id);
        stopped_snapshot(&f, &credential, &command, &candidate, cutoff).await;
        actual_routes(&f, &old_core, &target_core, false);
        exactly_one_capture(
            &f,
            &command,
            &stopped,
            &old_core,
            &target_core,
            &group.record,
            [&partner_core, &public_core],
        );
        // Original-current caller status/replay must preserve the same known
        // stopped outcome and journal effects; no second physical movement.
        let replay = controller.transition(command.clone()).await.unwrap();
        assert_eq!(
            replay.record_id.as_ref().map(|id| id.as_str()),
            Some(stopped.record_id.as_str())
        );
        assert_eq!(replay.result, stopped.result);
        let repeated = status(&f, &credential, &command.operation_id).await;
        assert_eq!(repeated.record_id, stopped.record_id);
        assert_eq!(repeated.revision, stopped.revision);
        assert_eq!(repeated.effects, stopped.effects);
        assert_eq!(repeated.result, stopped.result);
        exactly_one_capture(
            &f,
            &command,
            &repeated,
            &old_core,
            &target_core,
            &group.record,
            [&partner_core, &public_core],
        );
        stopped_snapshot(&f, &credential, &command, &candidate, cutoff).await;
        drop(frozen);
        committed = Some((stopped, target_core));
    })
    .catch_unwind()
    .await;

    // Retain the actual pause until its original worker has left, including
    // failure paths. Never abort the movement or detach a pending join.
    pause.release();
    let pause_joined = if pause_entered {
        tokio::time::timeout_at(cutoff, pause.left()).await.is_ok()
    } else {
        // An earlier setup/readiness failure cannot qualify this interleaving.
        false
    };
    drop(pause);
    let mut cleanup_failures = Vec::new();
    for (index, peer) in peers.into_iter().enumerate() {
        match AssertUnwindSafe(peer.client.shutdown())
            .catch_unwind()
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => cleanup_failures.push(format!("original client {index}: {error:?}")),
            Err(_) => cleanup_failures.push(format!("original client {index} shutdown panicked")),
        }
    }
    // With the original clients joined, the server is still running. Check
    // real Weak expiry now, never after server.shutdown could mask retention.
    let live_server_verdict = AssertUnwindSafe(async {
        assert!(pause_joined, "original post-Core movement pause did not join");
        let (stopped,target_core) = committed.as_ref().expect("no verified same-root stopped result");
        let until = cutoff.min(tokio::time::Instant::now() + Duration::from_secs(3));
        // A Weak has no change signal. Inspect once after the original joins
        // and, only if necessary, once at their fixed release deadline.
        if !retained(&owners).is_empty() {
            tokio::time::sleep_until(until).await;
            let retained = retained(&owners);
            assert!(retained.is_empty(),
                "selected original owners retained by live canonical server: {retained:?}");
        }
        // Keep this original independent physical connection alive while both
        // the weak proof and the original operation's authoritative status run.
        alive(independent.as_mut().expect("independent signed control peer missing"), cutoff).await;
        let repeated = status(&f, &credential, &command.operation_id).await;
        assert_eq!(repeated.record_id, stopped.record_id);
        assert_eq!(repeated.effects, stopped.effects);
        assert_eq!(repeated.result, stopped.result);
        assert_eq!(repeated.state, OperationState::Completed);
        actual_routes(&f, &old_core, target_core, false);
        exactly_one_capture(&f, &command, &repeated, &old_core, target_core, &group.record, [&partner_core, &public_core]);
        assert!(retained(&owners).is_empty());
        eprintln!("private publication retirement: actual private duplex before move, exact private-only key revoked after Core, same commit captured once/stopped/no Ready, selected Core/Port/codec Weak owners expired while independent signed control peer and canonical server remain usable");
    }).catch_unwind().await;
    if let Some(independent) = independent {
        match AssertUnwindSafe(independent.shutdown())
            .catch_unwind()
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                cleanup_failures.push(format!("independent original client: {error:?}"))
            }
            Err(_) => cleanup_failures.push("independent original client shutdown panicked".into()),
        }
    }
    drop(controller);
    let movements = AssertUnwindSafe(super::super::super::super::sdk_movements::before_shutdown(
        &f,
    ))
    .catch_unwind()
    .await;
    let server = AssertUnwindSafe(f.server.shutdown()).catch_unwind().await;
    let server_joined = match server {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            cleanup_failures.push(format!("original server: {error:?}"));
            false
        }
        Err(_) => {
            cleanup_failures.push("original server shutdown panicked".into());
            false
        }
    };
    match movements {
        Ok(node) if server_joined => {
            super::super::super::super::sdk_movements::shutdown_joined(node)
        }
        Ok(_) => {}
        Err(_) => cleanup_failures.push("original movement helpers did not join".into()),
    }
    if !cleanup_failures.is_empty() {
        eprintln!("private publication cleanup failures: {cleanup_failures:?}");
    }
    // Preserve the original regression failure after every cleanup was tried.
    if let Err(panic) = verdict {
        std::panic::resume_unwind(panic);
    }
    if let Err(panic) = live_server_verdict {
        std::panic::resume_unwind(panic);
    }
    assert!(
        cleanup_failures.is_empty(),
        "original cleanup failures: {cleanup_failures:?}"
    );
    assert!(retained(&owners).is_empty());
}

fn retained(owners: &[Owner]) -> Vec<(&'static str, &'static str)> {
    owners
        .iter()
        .filter_map(|(route, kind, owner)| owner.upgrade().map(|_| (*route, *kind)))
        .collect()
}

async fn alive(client: &mut CanonicalClient, cutoff: tokio::time::Instant) {
    tokio::time::timeout_at(cutoff, async {
        let id = client.keepalive().await.unwrap();
        reply(client, &id, "ack").await;
    })
    .await
    .expect("independent original signed control peer stopped responding");
}

pub(super) async fn revoke_original_key(
    f: &Fixture,
    key: String,
    cutoff: tokio::time::Instant,
    operation: &'static str,
) {
    let revision = f
        .server
        .store
        .signing_key_revision_for_test(
            &f.server.store.authenticate(&f.admin).unwrap().credential_id,
            &key,
        )
        .unwrap();
    let store = f.server.store.clone();
    let token = f.admin.clone();
    let mut original = tokio::task::spawn_blocking(move || {
        let admin = store.authenticate(&token)?;
        store.execute_provisioning(
            &admin.credential_id,
            connect_protocol::provisioning::ProvisioningCommand::RevokeSigningKey {
                operation_id: operation.into(),
                key_id: key,
                expected_revision: revision,
            },
        )
    });
    let in_time = tokio::time::timeout_at(cutoff, &mut original).await;
    match in_time {
        Ok(joined) => {
            joined.unwrap().unwrap();
        }
        Err(_) => {
            // spawn_blocking cannot safely be detached or force-cancelled.
            // Join this same original writer before failing its original bound.
            let result = original.await;
            panic!(
                "original private-key writer exceeded operation cutoff; joined result={result:?}"
            );
        }
    }
}

fn actual_routes(f: &Fixture, old: &str, target: &str, target_live: bool) {
    let session = f
        .server
        .service
        .canonical_session_metadata_for_test("native-session")
        .unwrap();
    let current = session.read().unwrap();
    assert!(!current
        .connections
        .contains_key(&rvoip_core::ids::ConnectionId::from_string(old)));
    assert_eq!(
        current
            .connections
            .contains_key(&rvoip_core::ids::ConnectionId::from_string(target)),
        target_live
    );
}

async fn stopped_snapshot(
    f: &Fixture,
    credential: &str,
    command: &TransitionCommand,
    candidate: &str,
    cutoff: tokio::time::Instant,
) {
    assert!(f
        .server
        .store
        .held_origin_for_test(&command.session_id, candidate)
        .is_err());
    // Revocation can still be publishing its receipt after the movement has
    // stopped. Arm before reading so a release during capture cannot be lost.
    // Only a busy refusal permits another read of the same initial cursor.
    let page = loop {
        assert!(
            tokio::time::Instant::now() < cutoff,
            "snapshot cutoff elapsed"
        );
        let changed = f.server.service.journal_change_for_test();
        match f.server.store.conversation_snapshot(
            credential,
            &command.conversation_id,
            Default::default(),
        ) {
            Ok(page) => break page,
            Err(error) if error.code == "authority-busy" => {
                tokio::time::timeout_at(cutoff, changed)
                    .await
                    .expect("no publication after busy retirement snapshot");
            }
            Err(error) => panic!("retirement snapshot failed: {error:?}"),
        }
    };
    let mut entries = page.items.into_iter().filter_map(|item| match item {
        connect_protocol::events::SnapshotItem::Connection(c) if c.connection_id == candidate => {
            Some(c)
        }
        _ => None,
    });
    let retired = entries
        .next()
        .expect("stopped movement is visible as historical retirement");
    assert!(entries.next().is_none());
    assert_eq!(retired.session_id, command.session_id);
    assert_eq!(retired.replaces, command.connection_id);
    assert_eq!(retired.generation, 3);
    assert_eq!(retired.state, "retired");
    assert!(retired.stream_revision.is_none());
}

fn exactly_one_capture(
    f: &Fixture,
    command: &TransitionCommand,
    stopped: &OperationRecord,
    old: &str,
    target: &str,
    parent: &str,
    receivers: [&str; 2],
) {
    assert_eq!(stopped.state, OperationState::Completed);
    let mut captured = movement(f, command, parent, &stopped.record_id, true);
    assert_eq!(
        captured["native_activation"]["operation_record_id"],
        stopped.record_id
    );
    assert_eq!(captured["activation_state"], "stopped");
    assert_eq!(captured.get("readiness"), Some(&Value::Null));
    let physical = &captured["physical_readiness"];
    assert!(physical.is_object());
    assert_eq!(
        physical["stream_revision"],
        captured["native_activation"]["stream_revision"]
    );
    assert!(physical["participant_revision"]
        .as_u64()
        .is_some_and(|v| v > 0));
    assert_eq!(
        captured["admitted_connection_ids"],
        json!([captured["connection_id"]])
    );
    assert_eq!(
        captured["retired_connection_ids"],
        json!([captured["replaces"], captured["connection_id"]])
    );
    let private = captured
        .as_object_mut()
        .unwrap()
        .remove("private_successor")
        .unwrap();
    assert_eq!(private["consultation_record_id"], parent);
    assert_eq!(
        private["original_primary_connection_id"],
        captured["replaces"]
    );
    assert_eq!(private["predecessor"]["runtime_connection_id"], old);
    assert_eq!(private["target"]["runtime_connection_id"], target);
    assert_eq!(
        private["predecessor"]["connection_id"],
        captured["replaces"]
    );
    assert_eq!(
        private["target"]["connection_id"],
        captured["connection_id"]
    );
    assert_eq!(private["predecessor"]["generation"], 1);
    assert_eq!(private["target"]["generation"], 2);
    for member in ["predecessor", "target"] {
        assert_eq!(
            private[member]["participant_id"],
            captured["participant_id"]
        );
        assert_eq!(
            private[member]["membership_epoch"],
            captured["membership_epoch"]
        );
    }
    let evidence = captured
        .as_object_mut()
        .unwrap()
        .remove("private_receiver_revisions")
        .unwrap();
    assert_eq!(evidence.as_object().unwrap().len(), 2);
    assert_ne!(receivers[0], receivers[1]);
    for id in receivers {
        let revisions = evidence[id].as_array().unwrap();
        assert_eq!(revisions.len(), 2);
        let before = revisions[0].as_u64().unwrap();
        let after = revisions[1].as_u64().unwrap();
        assert!(before > 0 && (before == after || before.checked_add(1) == Some(after)));
    }
    // The signed journal retains the private proof. The complete public
    // operation must exclude both fields, even on a stopped publication.
    assert_eq!(stopped.result.as_ref(), Some(&captured));
}
