//! Once a handoff ended a private talk, the agent who got the call is an
//! ordinary participant for everything besides media, like after a direct one.
use super::*;
use crate::connection_control::private_consultation::replacement_lineage;
use crate::{AuthorityMode, AuthorityScope};
use connect_protocol::events::{ObservationCapabilities, ObservationDraft, SpeechState};
use connect_protocol::transitions::HoldTreatment;

impl PrivateTalk {
    fn allow(&self, person: usize, more: &[&str]) {
        let key = &self.f.keys[person];
        let mut operations = self.f.store.revalidate(key).unwrap().scope.operations;
        operations.extend(more.iter().map(|name| (*name).to_owned()));
        self.f.set_operations(key, &operations);
    }
}

/// Whether everybody in the call may learn that this person speaks.
fn everyone_sees_them_speak(
    talk: &PrivateTalk,
    person: usize,
    port: &NativeMediaOrigin,
    name: &str,
) -> bool {
    let store = &talk.f.store;
    let everyone = [&talk.first, &talk.caller, &talk.colleague, &talk.last]
        .map(|one| one.participant_id().to_owned());
    let capabilities = ObservationCapabilities {
        transcript: false,
        speech: true,
        actions: vec![],
    };
    let source = store.bind_session_observation_source(
        &talk.f.keys[person],
        port.connection_id(),
        "fixture",
        name,
        &everyone,
        capabilities,
    );
    let source = match source {
        Ok(source) => source,
        Err(error) => {
            assert_eq!(error.code, "forbidden");
            return false;
        }
    };
    let speech = ObservationDraft::Speech {
        state: SpeechState::Started,
        turn_id: None,
    };
    store
        .publish_session_observation(&source, name, speech)
        .unwrap();
    let page = store
        .session_observations(&talk.f.keys[1], &talk.f.cid, "session", Default::default())
        .unwrap();
    page.routes
        .iter()
        .any(|route| route.connection_id == port.connection_id())
}

#[test]
fn everyone_sees_the_presence_of_both_agents_again() {
    let talk = PrivateTalk::new();
    for person in 0..3 {
        talk.allow(
            person,
            &["session.observation", "session.observation.publish"],
        );
    }
    let agents = [(0, &talk.first), (2, &talk.colleague)];
    for (person, port) in agents {
        let seen = everyone_sees_them_speak(&talk, person, port, &format!("during-{person}"));
        assert!(!seen, "the caller sees agent {person} in private");
    }
    let (_, before) = talk.taken_by(&talk.colleague);
    for (person, port) in agents {
        let seen = everyone_sees_them_speak(&talk, person, port, &format!("after-{person}"));
        assert!(seen, "agent {person} is still private");
    }
    talk.pass_on(&before);
    let seen = everyone_sees_them_speak(&talk, 2, &talk.colleague, "passed-on");
    assert!(seen, "still private after another handoff");
}

/// The pair check of key tones takes one end by its Connection only. Either
/// end may be the telephone here: the caller, or the agent who got the call.
#[test]
fn key_tones_pass_between_the_caller_and_the_agent_who_got_the_call() {
    let talk = PrivateTalk::new();
    let store = &talk.f.store;
    let pair = |phone: &NativeMediaOrigin, native: &NativeMediaOrigin, record: Option<&str>| {
        let c = store.connection().unwrap();
        store
            .require_sip_native_pair_context(&c, phone.connection_id(), native, record)
            .map_err(|error| error.code)
    };
    let ends = [
        (&talk.caller, &talk.colleague),
        (&talk.colleague, &talk.caller),
    ];
    for (phone, native) in ends {
        assert_eq!(pair(phone, native, None).unwrap_err(), "forbidden");
    }
    talk.taken_by(&talk.colleague);
    for (phone, native) in ends {
        assert_eq!(pair(phone, native, None), Ok(()));
        // The connection still names the talk it was invited to. The handoff
        // alone decides about the keys now, so that name changes nothing.
        assert_eq!(pair(phone, native, Some(&talk.record)), Ok(()));
    }
    // And it lends no right to somebody who took no part in the handoff.
    for record in [None, Some(talk.record.as_str())] {
        let outside = pair(&talk.caller, &talk.last, record);
        assert_eq!(outside.unwrap_err(), "forbidden");
    }
}

/// A device change, with or without video, asks whether the old device is in
/// a private talk. If so, it must carry that talk along.
#[test]
fn the_agent_who_got_the_call_changes_devices_like_anyone() {
    let talk = PrivateTalk::new();
    let store = &talk.f.store;
    let lineage = |old: &NativeMediaOrigin| {
        let read = store.try_native_media_read(&talk.caller, None).unwrap();
        let room = AuthorityScope::conversation(&talk.f.cid, AuthorityMode::Read).unwrap();
        let held = store.try_acquire_authority(&[room]).unwrap();
        let c = store.connection().unwrap();
        let (caller, none) = (talk.caller.connection_id(), json!({}));
        let id = old.connection_id();
        replacement_lineage::capture(store, &c, id, caller, read.target(), &none, 0, &held)
            .map(|successor| successor.is_some())
            .map_err(|error| error.code)
    };
    for old in [&talk.first, &talk.colleague] {
        assert_eq!(lineage(old).unwrap_err(), "unsupported-media-profile");
    }
    talk.taken_by(&talk.colleague);
    for old in [&talk.first, &talk.colleague] {
        assert_eq!(lineage(old), Ok(false));
    }
}

#[test]
fn the_agent_who_got_the_call_can_reserve_a_colleague_on_the_phone() {
    let talk = PrivateTalk::new();
    talk.allow(2, &["session.consult"]);
    talk.allow(3, &["session.accept", "connection.offer"]);
    talk.taken_by(&talk.colleague);
    let f = &talk.f;
    let command = TransitionCommand {
        operation_id: "ask-by-phone".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(talk.colleague.connection_id().into()),
        expected_revision: f.runtime_session().session.topology_revision,
        intent: TransitionIntent::Consult {
            retained_connid: talk.caller.connection_id().into(),
            private_participants: vec![f.pids[2].clone(), f.pids[3].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[2], command.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_origin(&f.keys[2], command)
        .unwrap();
    let route = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let policy = sip_consultation::phone_of(f, 3, &route);
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    assert_eq!(reservation.participant_id(), f.pids[3]);
}
