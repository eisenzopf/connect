#![recursion_limit = "256"]
//! Signed native Session/Observe through the production listener and public Rust SDK.
//! Run this package by itself so server dev-dependency features cannot unify into it.
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CommandScope},
    sdk::{self, Client, HandoffInput, HandoffRole, MutationOptions, Outgoing, RequestOptions},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::{
    connection_control::OfferIntent,
    provisioning::*,
    transitions::{
        HoldTreatment, OperationAction, OperationState, TransitionCommand, TransitionIntent,
    },
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

#[path = "../../connect-server/tests/support/canonical_listener_fixture.rs"]
mod listener;
use listener::{signing, DurableIdentity, Fixture};
#[path = "../../connect-server/tests/support/canonical_native_connections/identities.rs"]
mod identities;
#[allow(dead_code)]
#[path = "../../connect-server/tests/support/canonical_pcmu_marker.rs"]
mod pcmu;
use pcmu::decode_ulaw;
#[path = "orchestration_qualification/audio.rs"]
mod audio;
#[path = "../../connect-server/tests/support/native_pcmu_sequence.rs"]
mod sequence;
use audio::{Audio, Programme};
#[path = "orchestration_qualification/conversation_journey.rs"]
mod conversation_journey;
#[path = "orchestration_qualification/handoff.rs"]
mod handoff;
#[path = "orchestration_qualification/planner.rs"]
mod planner;
#[path = "../../connect-server/tests/behaviour/replace_harness.rs"]
mod replacement;
#[path = "orchestration_qualification/setup.rs"]
mod setup;
#[path = "orchestration_qualification/sibling_sessions.rs"]
mod sibling_sessions;
#[path = "orchestration_qualification/successive.rs"]
mod successive;
#[path = "orchestration_qualification/successive_cancel.rs"]
mod successive_cancel;
#[path = "orchestration_qualification/successive_interruption.rs"]
mod successive_interruption;
#[path = "orchestration_qualification/successive_reserved_stale.rs"]
mod successive_reserved_stale;
#[path = "orchestration_qualification/successive_reserved_withdrawn.rs"]
mod successive_reserved_withdrawn;
#[path = "orchestration_qualification/successive_stale.rs"]
mod successive_stale;

const SID: &str = "native-session";
const CONSULT: &str = "qualification-consult";
const HANDOFF: &str = "qualification-handoff";
const CONNECTIONS: [&str; 3] = ["retained", "outgoing", "candidate"];
fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(20)).unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_native_session_owner_handoff() {
    signed_handoff(Cohort::Rust).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_legacy_scene_planner_positive_control() {
    signed_handoff(Cohort::Sqlite).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r026_candidate_revocation_refuses_publication() {
    signed_handoff(Cohort::RevokeCandidate).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r026_candidate_revocation_at_public_completion_refuses_publication() {
    signed_handoff(Cohort::RevokeAtCompletion).await
}
/// `Service::canonical_native_connection_live` is an observation for these
/// tests and for diagnosis. Product code must not decide from it or ask it
/// again and again: it waits for the connection's end as an event. So nothing
/// in the service or the server may call it; only its definition names it.
#[test]
fn the_route_observation_has_no_caller_in_product_code() {
    fn sources(directory: &std::path::Path, found: &mut Vec<(std::path::PathBuf, usize)>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources(&path, found);
            } else if path.extension().is_some_and(|kind| kind == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                let uses = text.matches("canonical_native_connection_live").count();
                if uses > 0 {
                    found.push((path, uses));
                }
            }
        }
    }
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let mut found = Vec::new();
    sources(&crates.join("connect-service/src"), &mut found);
    sources(&crates.join("connect-server/src"), &mut found);
    sources(&crates.join("connect-mcp/src"), &mut found);
    assert_eq!(
        found,
        [(crates.join("connect-service/src/lib.rs"), 1)],
        "only the definition may name the observation"
    );
}
/// The consultation is complete at its switch. While the consulted person
/// stays silent, the Session owner has the call and the signed handoff is
/// refused as not ready, with nothing kept. Once they are heard, the same
/// operation ID is admitted and the handoff completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_signed_handoff_is_refused_until_the_consulted_person_was_heard() {
    let f = Fixture::with_native_handoff_profile(true).await;
    let setup::Consultation {
        conversation,
        control_config,
        owner,
        incoming_control,
        outgoing_pid,
        incoming_pid,
        original,
        offer_record,
        mut programme,
        ..
    } = setup::open(&f, Instant::now()).await;
    programme.set_candidate_silent(true);
    let cid = &conversation;
    let client = Client::connect(control_config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let parent=client.restore(json!({"schema":"connect-operation-reference/1","operation_id":CONSULT,"command":"session.consult","scope":{"conversation_id":cid,"session_id":SID,"connection_id":CONNECTIONS[1]},"continuation":{"kind":"consultation","retained_connection_id":CONNECTIONS[0],"record_id":original.as_str()}}),client.operation_kinds().session_consult).unwrap();
    let session = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SID.parse().unwrap());
    let quiet = programme.mark();
    let completed = programme.during(parent.wait(options())).await.unwrap();
    let input = HandoffInput {
        via: CONNECTIONS[1].parse().unwrap(),
        from_participant: outgoing_pid.parse().unwrap(),
        to: incoming_pid.parse().unwrap(),
        retain: CONNECTIONS[0].parse().unwrap(),
        outgoing: Outgoing::Observe,
        role: HandoffRole::Session,
        expected_topology_revision: completed.value.topology.topology_revision,
        candidate: Some(CONNECTIONS[2].parse().unwrap()),
        consultation: Some(parent.reference()),
    };
    let mutation = MutationOptions {
        operation_id: HANDOFF.parse().unwrap(),
        request: options(),
        extensions: Some(BTreeMap::from([("policy_ref".into(), json!(offer_record))])),
    };
    for attempt in 0..2 {
        let refused = programme
            .during(session.handoff(input.clone(), mutation.clone()))
            .await
            .err()
            .expect("a handoff to somebody unheard was admitted");
        assert!(
            handoff::waits_for_sound(&refused),
            "{attempt}: {refused:?} {:?} observed {}",
            refused.problem,
            refused.observation.is_some()
        );
        programme.range(Duration::from_millis(100)).await;
    }
    let owned = f.server.store.native_session_owner(SID);
    assert!(owned.is_ok_and(|live| !live.published()));
    assert_eq!(
        programme.sent_by_source(&programme.since(quiet))[2],
        0,
        "the consulted person was not silent"
    );
    programme.set_candidate_silent(false);
    let op = programme
        .during(handoff::admitted_once_heard(&session, input, mutation))
        .await;
    let done = programme.during(op.wait(options())).await.unwrap();
    assert_eq!(done.value.topology.admitted[0].id().as_str(), CONNECTIONS[2]);
    client.close(options()).await.unwrap();
    owner.shutdown().await.unwrap();
    incoming_control.shutdown().await.unwrap();
    programme.shutdown().await;
    f.server.shutdown().await.unwrap();
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cohort {
    Rust,
    Sqlite,
    RevokeCandidate,
    RevokeAtCompletion,
}
async fn signed_handoff(cohort: Cohort) {
    let rust_owner = cohort != Cohort::Sqlite;
    let planners = planner::observe();
    let f = Fixture::with_native_handoff_profile(rust_owner).await;
    let stamp = Instant::now();
    let setup::Consultation {
        conversation,
        control_config,
        owner,
        incoming_control,
        candidate,
        outgoing_pid,
        incoming_pid,
        original,
        offer_record,
        credential,
        admin,
        mut programme,
        ..
    } = setup::open(&f, stamp).await;
    let cid = &conversation;
    let private = CONNECTIONS[2];
    let client = Client::connect(control_config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let parent=client.restore(json!({"schema":"connect-operation-reference/1","operation_id":CONSULT,"command":"session.consult","scope":{"conversation_id":cid,"session_id":SID,"connection_id":CONNECTIONS[1]},"continuation":{"kind":"consultation","retained_connection_id":CONNECTIONS[0],"record_id":original.as_str()}}),client.operation_kinds().session_consult).unwrap();
    let session = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SID.parse().unwrap());
    // An application can see consultation completion and its own decoded media.
    // Never wait for the server's private owner installation before handing off.
    let mark = programme.mark();
    let completed = programme.during(parent.wait(options())).await.unwrap();
    assert_eq!(
        completed.snapshot.record_id.as_ref().unwrap().as_str(),
        original.as_str()
    );
    let committed = programme.mark();
    let cutoff = Instant::now() + Duration::from_secs(4);
    let prepared = loop {
        let observed = programme.since(mark);
        programme.check_private_audience(&programme.since(committed));
        if programme.private_pair_decoded(&observed) {
            break observed;
        }
        assert!(
            Instant::now() < cutoff,
            "no decoded private pair after consultation completed"
        );
        programme.range(Duration::from_millis(10)).await;
    };
    let input = HandoffInput {
        via: CONNECTIONS[1].parse().unwrap(),
        from_participant: outgoing_pid.parse().unwrap(),
        to: incoming_pid.parse().unwrap(),
        retain: CONNECTIONS[0].parse().unwrap(),
        outgoing: Outgoing::Observe,
        role: HandoffRole::Session,
        expected_topology_revision: completed.value.topology.topology_revision,
        candidate: Some(private.parse().unwrap()),
        consultation: Some(parent.reference()),
    };
    let mutation = MutationOptions {
        operation_id: HANDOFF.parse().unwrap(),
        request: options(),
        extensions: Some(BTreeMap::from([("policy_ref".into(), json!(offer_record))])),
    };
    let enrolled = if cohort == Cohort::RevokeCandidate {
        // This negative explicitly targets an already-installed authority. The
        // ordinary client in the positive cohort never waits for this internal fact.
        let installed = programme
            .during(tokio::time::timeout(
                Duration::from_secs(5),
                planners.installed(&original),
            ))
            .await
            .expect("candidate authority must have been installed before withdrawal");
        assert!(
            installed,
            "the original consultation did not transfer ownership"
        );
        let live = f.server.store.native_session_owner(SID).unwrap();
        assert!(!live.published());
        let before = live.routes();
        assert!(before.contains(&(CONNECTIONS[1].to_owned(), private.to_owned())));
        assert!(!before.contains(&(CONNECTIONS[0].to_owned(), private.to_owned())));
        Some((live, before))
    } else {
        None
    };
    if matches!(cohort, Cohort::RevokeCandidate | Cohort::RevokeAtCompletion) {
        // At public completion the only prerequisites are the signed receipt
        // and decoded private pair above. No lookup or wait for enrollment.
        let revoked = f
            .server
            .store
            .authenticate(&candidate.credential)
            .unwrap()
            .credential_id;
        assert_ne!(revoked, credential);
        // The revoked device keeps its connection open. Only the server ends it.
        // Asked of the server itself: does it still hold this device's route?
        // It does now, so the question names the right connection.
        let service = f.server.service.clone();
        let device = programme.connection_ids()[2]
            .expect("the new device is attached")
            .to_owned();
        let route = planner::route_of(offer_record.as_str(), &device);
        let live = move || service.canonical_native_connection_live(&route);
        assert_eq!(live(), Some(true));
        programme.withdraw_successor(live);
        let withdrawn = Instant::now();
        f.server.store.revoke(&admin, &revoked).unwrap();
        assert!(f.server.store.authenticate(&candidate.credential).is_err());
        assert_eq!(
            f.server
                .store
                .authenticate(&control_config.credential)
                .unwrap()
                .credential_id,
            credential
        );

        let refused = programme
            .during(async {
                match session.handoff(input, mutation).await {
                    Err(e) => e,
                    Ok(op) => match op.wait(options()).await {
                        Ok(_) => panic!("revoked candidate published"),
                        Err(e) => e,
                    },
                }
            })
            .await;
        let reason = match refused.certainty {
            sdk::Certainty::Refused => {
                let problem = refused.problem.expect("canonical refusal");
                assert_eq!(problem.code, 403);
                problem.reason
            }
            sdk::Certainty::Recorded => {
                let observation = refused.observation.expect("recorded refusal");
                assert_eq!(observation.state, sdk::OperationState::Failed);
                let reason = observation.problem.expect("operation problem");
                assert_eq!(reason["code"], "forbidden");
                reason["code"].as_str().unwrap().to_owned()
            }
            state => {
                panic!("withdrawal must cause a definite authorization refusal, observed {state:?}")
            }
        };
        if let Some((live, before)) = enrolled {
            assert!(
                !live.published(),
                "revoked candidate must never own the public route"
            );
            assert!(live.published_handoff_members().is_none());
            assert_eq!(
                live.routes(),
                before,
                "the rejected original changed routing"
            );
            println!(
                "native-revocation-receipt {}",
                json!({"session":SID,"owner_incarnation":live.incarnation(),"logical_operation":HANDOFF,"rejection":reason,"published":false})
            );
        } else {
            // ORCH-CONSULT/consultant-fenced: the consultation was private when
            // its consultant was revoked, before any handoff reserved it. The
            // server ends it and gives the caller back to the outgoing agent,
            // but only after the revoked device has left.
            if let Ok(live) = f.server.store.native_session_owner(SID) {
                assert!(!live.published());
                assert!(live.published_handoff_members().is_none());
            }
            programme
                .during(tokio::time::sleep(Duration::from_millis(1500)))
                .await;
            assert_eq!(
                programme.successor_heard(withdrawn),
                0,
                "the revoked device heard the call"
            );
            let ended = programme
                .successor_ended()
                .expect("the server ended the revoked device");
            let restored = programme
                .restored(withdrawn)
                .expect("the caller was not given back to the agent");
            println!(
                "candidate-revocation-timing {}",
                json!({
                    "device_saw_its_end_ms": ended.duration_since(withdrawn).as_millis() as u64,
                    "call_restored_ms": restored.duration_since(withdrawn).as_millis() as u64,
                })
            );
            // The call comes back only after the server no longer holds the
            // revoked device's route. What holds that order here is the
            // device's own worker: it waits for the route's removal before it
            // lets go, and only then is the consultation ended. The shut-off
            // step of the ending is not what this test proves. When the device
            // itself sees its connection close is not promised: that message
            // may still be on its way (contracts/private-consultation.md,
            // "The server ends it itself"). So ask the server, at the first
            // restored sound, and not the device. The same route read
            // "still held" above, or the test would have stopped there.
            assert!(ended.duration_since(withdrawn) < Duration::from_millis(1500));
            assert_eq!(
                programme.live_at_restore(),
                Some(Some(false)),
                "the call came back while the server still held the revoked device"
            );
            let held = programme.range(Duration::from_millis(500)).await;
            programme.require_routes(
                "restored call after candidate revocation",
                &held,
                &[(0, 1), (1, 0)],
            );
            let after = session.refresh(options()).await.unwrap();
            assert_eq!(after.id.as_str(), SID);
            println!(
                "native-revocation-at-public-completion {}",
                json!({"session":SID,"consultation":original,"logical_operation":HANDOFF,
                    "rejection":reason,"published":false,"private":programme.receipt("private",&prepared),
                    "restored":programme.receipt("restored",&held)})
            );
        }
        client.close(options()).await.unwrap();
        owner.shutdown().await.unwrap();
        incoming_control.shutdown().await.unwrap();
        programme.shutdown().await;
        f.server.shutdown().await.unwrap();
        return;
    }
    let submit = Instant::now();
    let ((reference, submission_reply, submitter_closed), publication) = programme
        .during(async {
            tokio::join!(
                async {
                    let op = handoff::admitted_once_heard(&session, input, mutation).await;
                    let submission_reply = Instant::now();
                    let reference = op.reference_json();
                    drop(op);
                    // Lose the submitting control connection after admission.
                    // All three signed media connections stay independent.
                    client.close(options()).await.unwrap();
                    (reference, submission_reply, Instant::now())
                },
                async {
                    if !rust_owner {
                        return None;
                    }
                    tokio::time::timeout(Duration::from_secs(20), async {
                        loop {
                            if let Ok(live) = f.server.store.native_session_owner(SID) {
                                if live.published() {
                                    return Some((Instant::now(), live));
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    })
                    .await
                    .expect("live Session owner never observed publication")
                }
            )
        })
        .await;
    // No separate SDK status request has been made for the handoff. In the
    // owner cohort we have already independently witnessed publication.
    let recovery_started = Instant::now();
    let record = programme
        .during(async {
            let fresh = Client::connect(control_config.clone(), "tnt_default".parse().unwrap())
                .await
                .unwrap();
            let original = fresh
                .restore(reference, fresh.operation_kinds().session_handoff)
                .unwrap();
            let restored = original.wait(options()).await.unwrap();
            let replayed = original.wait(options()).await.unwrap();
            assert_eq!(restored.snapshot.record_id, replayed.snapshot.record_id);
            assert_eq!(
                restored.value.topology.topology_revision,
                replayed.value.topology.topology_revision
            );
            assert!(
                restored.value.topology.topology_revision.get()
                    > completed.value.topology.topology_revision.get()
            );
            assert_eq!(
                restored.value.topology.retained[0].id().as_str(),
                CONNECTIONS[0]
            );
            assert_eq!(
                restored.value.topology.admitted[0].id().as_str(),
                CONNECTIONS[2]
            );
            fresh.close(options()).await.unwrap();
            restored.snapshot.record_id.unwrap()
        })
        .await;
    let counts = planners.counts(record.as_str());
    if !rust_owner {
        counts.verify_sqlite();
        println!(
            "native-planner-receipt {}",
            json!({"original":record.as_str(),"sqlite_scene_reads":counts.sqlite_scenes,"rust_scene_reads":counts.rust_scenes,"sqlite_execution":counts.sqlite_receipt()})
        );
        owner.shutdown().await.unwrap();
        incoming_control.shutdown().await.unwrap();
        programme.shutdown().await;
        f.server.shutdown().await.unwrap();
        return;
    }
    counts.verify_rust();
    let (observed_publication, live) = publication.unwrap();
    assert_eq!(live.session_id(), SID);
    assert_eq!(live.tenant(), "tnt_default");
    assert_eq!(live.presence_role(CONNECTIONS[1]), Some("observer"));
    let post = programme.range(Duration::from_millis(500)).await;
    programme.require_routes("public", &post, &[(0, 1), (0, 2), (2, 0), (2, 1)]);
    let observer = programme.observer_gap(observed_publication);

    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let sql = programme.range(Duration::from_millis(500)).await;
    db.execute_batch("ROLLBACK").unwrap();
    programme.require_routes(
        "sqlite-writer-held",
        &sql,
        &[(0, 1), (0, 2), (2, 0), (2, 1)],
    );
    let held = listener::with_matching_media_writer(
        &f,
        cid,
        tokio::time::Instant::now() + Duration::from_secs(3),
        programme.range(Duration::from_millis(500)),
    )
    .await
    .unwrap();
    programme.require_routes(
        "signaling-writer-held",
        &held,
        &[(0, 1), (0, 2), (2, 0), (2, 1)],
    );

    let journal = f
        .server
        .store
        .execute_operation_action(
            &credential,
            OperationAction::Get {
                operation_id: HANDOFF.into(),
            },
        )
        .unwrap();
    assert_eq!(journal.state, OperationState::Completed);
    assert_eq!(journal.effects.len(), 1);
    assert_eq!(journal.effects[0].attempt, 1);
    assert_eq!(journal.record_id, record.as_str());
    owner.shutdown().await.unwrap();
    // Withdraw the former speaker's physical credential. Keep reading that
    // receiver until it closes, and require zero fresh decoded samples there.
    let observer_credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    assert_ne!(observer_credential, credential);
    f.server.store.revoke(&admin, &observer_credential).unwrap();
    programme.withdraw_observer();
    let revoked = programme.range(Duration::from_millis(500)).await;
    programme.require_routes("observer-grant-revoked", &revoked, &[(0, 2), (2, 0)]);
    println!(
        "native-owner-receipt {}",
        json!({"session":SID,"owner_incarnation":live.incarnation(),"original":record.as_str(),"attempt":1,"rust_scene_reads":counts.rust_scenes,"sqlite_scene_reads":counts.sqlite_scenes,"sqlite_execution":counts.sqlite_receipt(),
        "physical_owner_publication_observed_us":observed_publication.duration_since(stamp).as_micros(),"sdk_submit_us":submit.duration_since(stamp).as_micros(),
        "sdk_admission_reply_us":submission_reply.duration_since(stamp).as_micros(),"submitting_control_closed_us":submitter_closed.duration_since(stamp).as_micros(),"fresh_sdk_recovery_started_us":recovery_started.duration_since(stamp).as_micros(),
        "continuing_observer":observer,"receiver_windows":[programme.receipt("private",&prepared),programme.receipt("public",&post),programme.receipt("sqlite-writer-held",&sql),programme.receipt("signaling-writer-held",&held),programme.receipt("observer-grant-revoked",&revoked)]})
    );
    incoming_control.shutdown().await.unwrap();
    programme.shutdown().await;
    f.server.shutdown().await.unwrap();
}
