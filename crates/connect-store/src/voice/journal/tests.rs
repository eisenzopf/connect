#![allow(clippy::unwrap_used)]
//! A release read back from the journal passes the same rule again.
use super::*;
use crate::{Scope as Rights, VoiceRoute};
use connect_protocol::{
    conversations::CreateRequest, transitions::CopiedCallRelease, Limits, Outcome,
};

#[test]
fn a_recorded_release_that_does_not_fit_its_call_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("a.sqlite3"), Limits::default()).unwrap();
    let human = store.create_identity("human").unwrap().id;
    let bot = store.create_identity("bot").unwrap().id;
    let key = store
        .issue(&human, Rights::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "room".into(),
                request: CreateRequest::persistent(vec![bot.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("a Conversation")
    };
    let id = "12345678-1234-1234-1234-123456789012";
    let route = VoiceRoute {
        id: "voice".into(),
        conversation_id: room.id.clone(),
        identity_id: bot,
        assistant_id: id.into(),
        phone_number_id: id.into(),
        destinations: vec!["+15555550101".into()],
        enabled: true,
    };
    let writer = store.telephone_fixture().unwrap();
    store.configure_voice_route(&key, &route).unwrap();
    let Outcome::Call(call) = store
        .execute(
            &key,
            &Operation::CallStart {
                request_id: "dial".into(),
                conversation_id: room.id.clone(),
                route_id: "voice".into(),
                destination: "+15555550101".into(),
            },
        )
        .unwrap()
    else {
        panic!("a call")
    };
    store.claim_voice_job().unwrap().unwrap();
    let path = dir.path().join("copy.sqlite3");
    store.backup(&path).unwrap();
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = copy.telephone_fixture().unwrap();
    copy.recover_voice_calls().unwrap();
    let index = copy.telephone().unwrap();
    let held = index.row(&call.id).unwrap();
    assert_eq!(held.call.state, "uncertain");
    let accepted = held.installation_copy.clone().unwrap();
    let me = held
        .audience
        .iter()
        .find(|a| a.identity == held.scope.owner)
        .unwrap();
    let participant = (me.participant.clone(), me.epoch);
    let asked = Operation::CallRelease {
        request_id: "release".into(),
        conversation_id: room.id.clone(),
        call_id: call.id.clone(),
        release: CopiedCallRelease {
            attestation: "The old machine is switched off".into(),
            original_stopped: true,
            call_over: true,
            accepted_by_unknown: false,
            without_ring_limit: false,
        },
    };
    let plan = |by: Option<&str>, row: &Row, operation: &Operation, announce: bool| {
        let command = Command {
            operation: operation.clone(),
            digest: "digest".into(),
            resources: vec![],
            task: None,
            participant: participant.clone(),
            outcome: Ok(row.call.clone()),
            released_by: by.map(|copy| Releaser {
                by: crate::copied_calls::Decider {
                    copy: copy.into(),
                    taken_over: false,
                },
                credential: "cred".into(),
            }),
        };
        let change = Change::Call(Box::new(row.clone()));
        index
            .prepare(&copy, held.scope.clone(), change, Some(command), announce)
            .is_ok()
    };
    let here = index.copy.clone();
    let released = Row {
        released: true,
        ..held.clone()
    };
    assert!(plan(Some(&here), &released, &asked, false));
    assert!(!plan(Some(&accepted), &released, &asked, false));
    assert!(!plan(None, &released, &asked, false));
    assert!(!plan(Some(&here), &released, &asked, true));
    // It releases, and changes nothing else.
    assert!(!plan(Some(&here), &held, &asked, false));
    let mut ended = released.clone();
    ended.call.state = "ended".into();
    assert!(!plan(Some(&here), &ended, &asked, false));
    let mut running = asked.clone();
    if let Operation::CallRelease { release, .. } = &mut running {
        release.original_stopped = false;
    }
    assert!(!plan(Some(&here), &released, &running, false));
    // No other command and no progress of the server ends the hold.
    let end = Operation::CallEnd {
        request_id: "end".into(),
        conversation_id: room.id.clone(),
        call_id: call.id.clone(),
    };
    for by in [None, Some(here.as_str())] {
        assert!(!plan(by, &released, &end, true));
    }
    let progress = |row: &Row| {
        let change = Change::Call(Box::new(row.clone()));
        index
            .prepare(&copy, held.scope.clone(), change, None, true)
            .is_ok()
    };
    assert!(progress(&held));
    assert!(!progress(&released));
    drop(writer);
}
