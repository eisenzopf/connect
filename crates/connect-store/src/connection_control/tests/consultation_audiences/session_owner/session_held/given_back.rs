//! The server ended a private talk and gave the call back. The talk is then over
//! for everybody it held, as after a return, and stays closed to the person who
//! was asked.
use super::*;
use crate::connection_control::private_consultation::replacement_lineage;
use crate::connection_control::tests::handoff_reads;
use crate::{AuthorityMode, AuthorityScope, SessionOfferLease};
use connect_protocol::transitions::{HoldTreatment, OutgoingDisposition};

/// The server's own end, recorded.
fn give_back(scene: &Private) {
    let store = &scene.f.store;
    store.withdraw_consulted_connection(&scene.record).unwrap();
    let receipt = lift(scene, &[&scene.agent, &scene.caller]).unwrap();
    store.record_consultation_ended(&receipt).unwrap();
}

/// Person 0 asks to hand the call over. The roles are the current speaker, the
/// caller and the next speaker. No private talk is named.
fn ask(f: &Fixture, roles: [&SessionOfferLease; 3]) -> crate::Result<crate::NativeHandoffOrigin> {
    let sources = roles.map(|offer| offer.origin().clone());
    let revision = f.runtime_session().session.topology_revision;
    let command = handoff_reads::command(f, &sources, OutgoingDisposition::Observe, revision);
    f.store
        .admit_transition_command(&f.keys[0], command.clone())?;
    f.store.native_handoff_origin(&f.keys[0], command)
}

/// Whether it may be planned while exactly these devices are connected.
fn planned(
    f: &Fixture,
    origin: &crate::NativeHandoffOrigin,
    present: &[&SessionOfferLease],
) -> std::result::Result<(), String> {
    let scene = present
        .iter()
        .map(|offer| offer.origin().clone())
        .collect::<Vec<_>>();
    f.store
        .try_native_handoff_read(origin, &scene)
        .map(drop)
        .map_err(|error| error.code)
}

async fn ordinary_device(f: &Fixture, name: &str) -> SessionOfferLease {
    let request = f.enrolled_request(2, name);
    f.signed_consultation_offer(2, &request).await
}

/// The same people again, the consulted one on a new connection.
async fn second_talk(scene: &Private) -> (String, SessionOfferLease) {
    let f = &scene.f;
    let spare = ordinary_device(f, "held-spare").await;
    let sources = [&scene.agent, &scene.caller, &spare].map(|offer| offer.origin().clone());
    let command = TransitionCommand {
        operation_id: "held-second-talk".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(sources[0].connection_id().into()),
        expected_revision: f.runtime_session().session.topology_revision,
        intent: TransitionIntent::Consult {
            retained_connid: sources[1].connection_id().into(),
            private_participants: vec![f.pids[0].clone(), f.pids[2].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let (origin, _) = execution_controller(f, command);
    let request = candidate_request(f, &origin, "held-second-consultant", 2);
    let consultant = f.signed_consultation_offer(2, &request).await;
    // The first switch and the restored call were one revision each.
    let plan = audience_plan_from(&sources, consultant.origin(), &origin, 3);
    let lease = prepare_plan(f, &sources, consultant.origin(), &origin, plan);
    let (receipt, ()) = establish_from(
        f,
        &sources,
        consultant.origin(),
        &origin,
        lease,
        |_, _, _, _, _| (),
    );
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
    spare.retire();
    (origin.record_id().to_owned(), consultant)
}

/// From the plan to the recorded switch.
async fn the_second_talk_ends_in_a_takeover(scene: Private) {
    scene.consultant.retire();
    let (record, consultant) = second_talk(&scene).await;
    let f = &scene.f;
    let chosen = [&scene.agent, &consultant, &scene.caller].map(|offer| offer.origin().clone());
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let reserved = Reserved::new(f, &record, &chosen, 0, &wait);
    reserved.confirm(f, reserved.begin(f, &wait));
    let hears = |target: &SessionOfferLease, source: &SessionOfferLease| {
        f.store
            .try_native_media_read(target.origin(), Some(source.origin()))
            .is_ok()
    };
    assert!(hears(&scene.caller, &consultant) && hears(&consultant, &scene.caller));
    assert!(!hears(&scene.caller, &scene.agent));
}

#[tokio::test]
async fn a_second_talk_ends_in_a_takeover_after_the_server_ended_the_first() {
    let scene = Private::new().await;
    give_back(&scene);
    the_second_talk_ends_in_a_takeover(scene).await;
}

/// The server may end the talk before its consultation has completed. The
/// consultation keeps the Session for itself until it is settled from the
/// recorded switch. It then counts as completed without a completed lifetime,
/// so only the end itself shows that nobody is held.
#[tokio::test]
async fn a_second_talk_ends_in_a_takeover_after_an_end_before_the_completion() {
    let (scene, receipt) = Private::switched().await;
    give_back(&scene);
    let next = ordinary_device(&scene.f, "held-next").await;
    let early = ask(&scene.f, [&scene.agent, &scene.caller, &next]).map(drop);
    assert_eq!(early.unwrap_err().code, "conflict");
    next.retire();
    let store = &scene.f.store;
    store.settle_switched_consultation(&receipt).unwrap();
    the_second_talk_ends_in_a_takeover(scene).await;
}

/// Without a second talk, and only once the end is recorded.
#[tokio::test]
async fn the_agent_may_hand_over_the_call_that_the_server_gave_back() {
    let scene = Private::new().await;
    let (f, store) = (&scene.f, &scene.f.store);
    let next = ordinary_device(f, "held-next").await;
    let origin = ask(f, [&scene.agent, &scene.caller, &next]).unwrap();
    let present = [&scene.agent, &scene.caller, &next, &scene.consultant];
    let refused = |when: &str| {
        // With the consulted device and without it.
        for present in [&present[..], &present[..3]] {
            let asked = planned(f, &origin, present);
            assert_eq!(asked.unwrap_err(), "forbidden", "{when}");
        }
    };
    refused("while it is private");
    store.withdraw_consulted_connection(&scene.record).unwrap();
    refused("while the consulted device is shut off");
    let receipt = lift(&scene, &[&scene.agent, &scene.caller]).unwrap();
    scene.consultant.retire();
    refused("while the end is not recorded");
    store.record_consultation_ended(&receipt).unwrap();
    assert_eq!(planned(f, &origin, &present[..3]), Ok(()));
}

/// The first talk is over. It does not open the second.
#[tokio::test]
async fn a_second_talk_still_holds_the_call_that_the_server_gave_back() {
    let scene = Private::new().await;
    give_back(&scene);
    scene.consultant.retire();
    let (_, consultant) = second_talk(&scene).await;
    let next = ordinary_device(&scene.f, "held-next").await;
    let origin = ask(&scene.f, [&scene.agent, &scene.caller, &next]).unwrap();
    let present = [&scene.agent, &scene.caller, &next, &consultant];
    let asked = planned(&scene.f, &origin, &present);
    assert_eq!(asked.unwrap_err(), "forbidden");
}

/// The invitation to a talk that is over leads nowhere else.
#[tokio::test]
async fn the_consulted_connection_stays_shut_out_of_the_call_that_came_back() {
    let scene = Private::new().await;
    give_back(&scene);
    let store = &scene.f.store;
    for source in [&scene.agent, &scene.caller] {
        for (target, source) in [(&scene.consultant, source), (source, &scene.consultant)] {
            let heard = store.try_native_media_read(target.origin(), Some(source.origin()));
            assert!(heard.is_err());
        }
    }
    let roles = [&scene.agent, &scene.caller, &scene.consultant];
    let asked = ask(&scene.f, roles).map(drop);
    assert_eq!(asked.unwrap_err().code, "forbidden");
}

/// A held caller may not change devices, because the talk could not follow.
/// Neither the caller nor the agent has a talk to carry along afterwards.
#[tokio::test]
async fn the_caller_changes_devices_after_the_server_gave_the_call_back() {
    let scene = Private::new().await;
    let store = &scene.f.store;
    let carries = |old: &SessionOfferLease, other: &SessionOfferLease| {
        let read = store.try_native_media_read(other.origin(), None).unwrap();
        let room = AuthorityScope::conversation(&scene.f.cid, AuthorityMode::Read).unwrap();
        let held = store.try_acquire_authority(&[room]).unwrap();
        let c = store.connection().unwrap();
        let [old, other] = [old, other].map(|offer| offer.origin().connection_id());
        replacement_lineage::capture(store, &c, old, other, read.target(), &json!({}), 0, &held)
            .map(|successor| successor.is_some())
            .map_err(|error| error.code)
    };
    let refused = carries(&scene.caller, &scene.agent).unwrap_err();
    assert_eq!(refused, "unsupported-media-profile");
    give_back(&scene);
    assert_eq!(carries(&scene.caller, &scene.agent), Ok(false));
    assert_eq!(carries(&scene.agent, &scene.caller), Ok(false));
}
