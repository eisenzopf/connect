//! The agent who got the call asks a colleague in private. The handoff before
//! that knows nothing of the colleague, so their open talk alone decides who
//! gets the key tones of the two, from the step before the media engine is
//! given the switch. Until then the call goes on as it was.
use super::*;
use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};

#[tokio::test]
async fn key_tones_in_a_talk_after_a_handoff_stay_between_its_two_people() {
    let may = ["session.consult", "dtmf.send", "dtmf.receive"];
    let (f, mut offers) = call_where_all_may(&may).await;
    // Only the sender's and the receiver's place in the call is asked here.
    let tones_pass = |from: &NativeMediaOrigin, to: &NativeMediaOrigin| {
        let db = f.store.connection().unwrap();
        match f.store.native_dtmf_pair_at(&db, from, to) {
            Ok(_) => true,
            Err(error) => {
                assert_eq!(error.code, "forbidden");
                false
            }
        }
    };
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [observer, caller, agent, colleague] = &people[..] else {
        unreachable!()
    };
    f.engage_session();
    let sources = [observer, caller, agent, colleague].map(Arc::clone);
    let handoff = admit(&f, &sources, 0, "handoff", |_| true);
    complete(&f, &sources, &handoff, None, 1);
    for (from, to) in [
        (agent, caller),
        (caller, agent),
        (agent, observer),
        (caller, observer),
    ] {
        assert!(tones_pass(from, to), "the public call after the handoff");
    }

    let command = TransitionCommand {
        operation_id: "asks-in-private".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(agent.connection_id().into()),
        expected_revision: f.runtime_session().session.topology_revision,
        intent: TransitionIntent::Consult {
            retained_connid: caller.connection_id().into(),
            private_participants: vec![f.pids[2].clone(), f.pids[3].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    let key = &f.keys[2];
    f.store
        .admit_transition_command(key, command.clone())
        .unwrap();
    let talk = f.store.native_consultation_origin(key, command).unwrap();
    let request = consultation_audiences::candidate_request(&f, &talk, "asked", 3);
    offers.push(f.signed_consultation_offer(3, &request).await);
    let asked = offers.last().unwrap().origin().clone();

    let [a, r, o, c, x] =
        [agent, caller, observer, &asked, colleague].map(|p| p.runtime_connection_id());
    let port = |p: &Arc<NativeMediaOrigin>| crate::ConsultationMediaOrigin::Native(p.clone());
    for (from, to) in [(agent, &asked), (&asked, agent)] {
        assert!(!tones_pass(from, to), "nobody is in private yet");
    }
    let read = f
        .store
        .try_native_consultation_scene_read(
            &talk,
            &port(caller),
            &[port(agent), port(&asked)],
            &[observer.clone(), colleague.clone()],
            &[],
        )
        .unwrap();
    let plan = json!({"operation_id":talk.record_id(),"audience_revision":1,
        "private_connections":[a, c],"receivers":{a:[c],c:[a],r:[]},"activate_muted":c,
        "expected_receiver_revisions":{a:2,r:2,o:2,c:2,x:2}});
    let lease = f
        .store
        .prepare_native_consultation(read, plan.clone())
        .unwrap()
        .unwrap();
    let nobody_else = |moment: &str| {
        for private in [agent, &asked] {
            for outside in [caller, observer, colleague] {
                assert!(!tones_pass(private, outside), "{moment}: a tone leaks");
                assert!(!tones_pass(outside, private), "{moment}: one intrudes");
            }
        }
    };
    // The call goes on until the media engine is given the switch: the agent
    // still talks to the caller, so a tone keyed now goes where the sound
    // goes. The asked colleague's new connection is in no call yet and
    // exchanges tones with nobody outside the talk.
    let still_public = |moment: &str| {
        for (from, to) in [
            (agent, caller),
            (caller, agent),
            (agent, observer),
            (caller, observer),
        ] {
            assert!(tones_pass(from, to), "{moment}: the public call goes on");
        }
        for outside in [caller, observer, colleague] {
            assert!(!tones_pass(&asked, outside), "{moment}: a tone leaks");
            assert!(!tones_pass(outside, &asked), "{moment}: one intrudes");
        }
        for (from, to) in [(agent, &asked), (&asked, agent)] {
            assert!(!tones_pass(from, to), "{moment}: the talk is open early");
        }
    };
    still_public("prepared");
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    still_public("started");
    // What the service does before the engine gets anything to publish.
    crate::transitions::private_execution::fixture::engine_is_given_the_switch(
        &f.store,
        talk.record_id(),
    );
    nobody_else("once the engine has the switch");
    let observed = json!({"operation_id":talk.record_id(),"audience_revision":2,
        "receiver_revisions":{a:3,r:3,o:3,c:3,x:3},"restored":false,"departed_connections":[],
        "participant_handoff":null,"participant_replacement":null});
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap();
    for (from, to) in [(agent, &asked), (&asked, agent)] {
        assert!(tones_pass(from, to), "the two in private");
    }
    nobody_else("completed");
}
