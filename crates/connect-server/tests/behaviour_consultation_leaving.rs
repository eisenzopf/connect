//! Two ordinary QUIC callers are in a private consultation on a real server
//! when somebody is gone. Every claim is about audio that reached a listener.
//! The consulted person closes their device, ends their own connection or
//! loses their credential. Nobody asks for the call back in any of the cases.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::{
    connection_control::OfferIntent,
    provisioning::*,
    transitions::{
        HoldTreatment, OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
    },
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::Instant;
#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[path = "support/canonical_native_connections/identities.rs"]
mod canonical_native_connections;
#[path = "behaviour/private_support.rs"]
#[allow(dead_code)]
mod private_support;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;
use private_support::*;
use replace_support::{control, Call};

const CALLER: u8 = 0x33;
const PUBLIC: u8 = 0x11;
const PRIVATE: u8 = 0x22;
const CONSULTED: u8 = 0x44;
const LEAVING: u8 = 0x2a;
const AGAIN: u8 = 0x55;
const ASKED: u8 = 0x66;
const TAKEN: u8 = 0x77;
const SOON: Duration = Duration::from_secs(5);
/// The server's own deadlines for the two steps, and a little more.
const BACK: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    /// The device closed its transport.
    Closed,
    /// The person ended their own connection and kept the transport.
    Ended,
    /// The person's credential was revoked.
    Revoked,
}

fn silent(heard: &Arrivals, marks: &[u8], what: &str) {
    for mark in marks {
        assert_eq!(of(heard, *mark).len(), 0, "{what}: {mark:#x}");
    }
}

/// The consulted person speaks until they are gone, and tries to go on after.
async fn leave(call: &Call, desk: &Desk, leg: &Leg, candidate: &mut CanonicalClient, how: How) {
    match how {
        How::Closed => candidate.close(),
        How::Ended => {
            let end = replace_support::scope(&call.cid, Some(&leg.connection), Some("end-own"));
            let reason = json!({"reason_code":1000,"reason":"finished"});
            candidate
                .send_value("connection.end", reason, end)
                .await
                .unwrap();
        }
        How::Revoked => {
            let store = &call.f.server.store;
            let admin = store.authenticate(&call.f.admin).unwrap();
            let own = store.authenticate(&desk.config.credential).unwrap();
            store.revoke(&admin, &own.credential_id).unwrap();
        }
    }
}

async fn started() -> Call {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    replace_support::call().await
}

/// What the server told the agent's own client about a consultation that ends.
/// Nothing asked for it, and it settles no command.
async fn told_to_be_back(agent: &mut CanonicalClient, record: &str) -> Value {
    let until = Instant::now() + SOON;
    loop {
        let frame = tokio::time::timeout_at(until, agent.receive())
            .await
            .expect("the agent's client was not told that the call returns")
            .unwrap();
        let frame = frame.original();
        if frame["type"] == "operation.updated" && frame["payload"]["consultation"].is_object() {
            assert_eq!(frame["payload"]["record_id"], record);
            assert_eq!(frame["payload"]["operation_id"], frame["operation_id"]);
            assert_eq!(frame["payload"]["consultation"]["state"], "returning");
            assert!(frame["in_reply_to"].is_null());
            return frame.clone();
        }
    }
}

async fn session_state(call: &Call) -> String {
    let tenant = "tnt_default".parse().unwrap();
    let client = connect_client::sdk::Client::connect(call.observer.clone(), tenant)
        .await
        .unwrap();
    let options = connect_client::sdk::RequestOptions::new(Duration::from_secs(10)).unwrap();
    let session = client
        .conversation_by_id(call.cid.parse().unwrap())
        .session_by_id(replace_support::SESSION.parse().unwrap())
        .refresh(options.clone())
        .await
        .unwrap();
    let _ = client.close(options).await;
    session.state
}

/// The Participants that a Session snapshot shows as alone to this reader, whose
/// credential may name `others`.
fn alone(call: &Call, identity: &str, others: &str) -> Vec<String> {
    let store = &call.f.server.store;
    let until = chrono::Utc::now().timestamp() + 600;
    let scope = connect_store::Scope::communications(vec![others.to_owned()]);
    let key = store.issue(identity, scope, until).unwrap();
    let people = store
        .session_presence(&key.id, &call.cid, replace_support::SESSION)
        .unwrap();
    let alone = people.into_iter().filter(|p| p.alone);
    alone.map(|p| p.participant_id).collect()
}

async fn the_call_resumes_without_the_consulted_person(how: How) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let (clock, wall) = (Instant::now(), chrono::Utc::now());
    let story = async {
        heard_at_least(&at_caller, PUBLIC, 25, SOON, "the agent before it").await;
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        let consulted = AtomicU8::new(CONSULTED);
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
                heard_at_least(&at_agent, CONSULTED, 50, SOON, "the consulted person").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        silent(&at_caller, &[PRIVATE, CONSULTED], "the caller on hold");

        // What the agent says while the server ends the consultation may be
        // heard by the caller. All that was said before is private for good.
        agent.store(LEAVING, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let gone = Instant::now();
        leave(&call, &desk, &leg, &mut candidate, how).await;
        let until = gone + BACK;
        while of(&at_caller, LEAVING).is_empty()
            || !of(&at_agent, CALLER).iter().any(|at| *at > gone)
        {
            assert!(Instant::now() < until, "{how:?}: the caller stays on hold");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        eprintln!("{how:?}: the caller was back after {:?}", gone.elapsed());
        agent.store(AGAIN, Ordering::Release);
        heard_at_least(&at_caller, AGAIN, 100, SOON, "the agent after it").await;
        silent(
            &at_caller,
            &[PRIVATE, CONSULTED],
            "private audio was released",
        );
        silent(
            &at_consulted,
            &[AGAIN, CALLER],
            "the consulted person kept listening",
        );
        // The consultation is over for every command.
        let return_after = TransitionCommand {
            operation_id: "return-after".into(),
            expected_revision: replace_support::topology_revision(&call).await,
            intent: TransitionIntent::ConsultReturn {
                consultation_record_id: leg.record.clone(),
                retained_connid: REMOTE.into(),
            },
            ..leg.consult.clone()
        };
        let refused = desk.controller.transition(return_after).await;
        assert!(refused.is_err(), "{how:?}: {refused:?}");
        let heard = of(&at_caller, AGAIN).len();
        heard_at_least(&at_caller, AGAIN, heard + 50, SOON, "after the late return").await;
        leg.record
    };
    let record = tokio::select! {
        record = story => record,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    // The agent's client knew it before the caller heard the first restored
    // sound of the agent.
    let notice = told_to_be_back(&mut call.old, &record).await;
    assert_eq!(notice["payload"]["consultation"]["remote_continuing"], true);
    let sent: chrono::DateTime<chrono::Utc> = serde_json::from_value(notice["ts"].clone()).unwrap();
    let first = of(&at_caller, LEAVING)[0] - clock;
    assert!(sent - wall < chrono::Duration::from_std(first).unwrap());
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// The consulted person is gone, and the server gives the call back. Asked again
/// on a new connection, the same person takes the call over.
async fn a_person_who_left_is_asked_again_and_takes_the_call(how: How) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let story = async {
        heard_at_least(&at_caller, PUBLIC, 25, SOON, "the agent before it").await;
        let at_first = listen(&candidate);
        let first = desk
            .consult(&call, &mut candidate, "consult-one", "consulted-one")
            .await;
        tokio::select! {
            () = async {
                desk.settled(&call, "consult-one").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_first, PRIVATE, 25, SOON, "the first talk").await;
            } => {}
            () = speaker(&candidate, first.handle, &consulted, epoch) => unreachable!(),
        }
        agent.store(LEAVING, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(200)).await;
        leave(&call, &desk, &first, &mut candidate, how).await;
        heard_at_least(&at_caller, LEAVING, 25, BACK, "the agent, given back").await;
        if how == How::Ended {
            // The two answers to this request, before the next one is sent.
            for _ in 0..2 {
                let answer = control(&mut candidate).await.unwrap();
                assert_eq!(answer.original()["operation_id"], "end-own");
            }
        }
        silent(&at_first, &[CALLER], "the caller at the person who left");
        let at_second = if how == How::Closed {
            candidate = CanonicalClient::open(desk.config.clone()).await.unwrap();
            listen(&candidate)
        } else {
            at_first
        };

        let second = desk
            .consult(&call, &mut candidate, "consult-two", "consulted-two")
            .await;
        tokio::select! {
            () = async {
                desk.settled(&call, "consult-two").await;
                agent.store(AGAIN, Ordering::Release);
                heard_at_least(&at_second, AGAIN, 25, SOON, "the second talk").await;
                // From here on the caller may hear this person at any moment.
                consulted.store(ASKED, Ordering::Release);
                heard_at_least(&at_agent, ASKED, 5, SOON, "the last private words").await;
                desk.hand_off(&call, &second, "handoff").await;
                let handed = Instant::now();
                consulted.store(TAKEN, Ordering::Release);
                heard_at_least(&at_caller, TAKEN, 50, SOON, "the new speaker").await;
                heard_at_least(&at_second, CALLER, 50, SOON, "the caller").await;
                let first = of(&at_caller, TAKEN)[0].duration_since(handed);
                eprintln!("{how:?}: the new speaker reached the caller after {first:?}");
            } => {}
            () = speaker(&candidate, second.handle, &consulted, epoch) => unreachable!(),
        }
        // Private from the first word to the last, and the agent is silent now.
        let what = "private audio, or the agent after the takeover";
        silent(&at_caller, &[PRIVATE, AGAIN, CONSULTED], what);
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    assert!(!of(&at_agent, CALLER).is_empty());
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_whose_device_closed_is_asked_again_and_takes_the_call() {
    a_person_who_left_is_asked_again_and_takes_the_call(How::Closed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_who_ended_their_connection_is_asked_again_and_takes_the_call() {
    a_person_who_left_is_asked_again_and_takes_the_call(How::Ended).await;
}

/// The server forgets where to reach a client that has sent it nothing for a
/// minute. The agent talks in private for longer than that, so the notice
/// finds nobody. The call comes back all the same, and the notice follows as
/// soon as the agent's client is heard from again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_agent_is_told_once_their_client_can_be_reached_again() {
    /// The server keeps a client's route for this long after its last command.
    const ROUTE: Duration = Duration::from_secs(60);
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let story = async {
        heard_at_least(&at_caller, PUBLIC, 25, SOON, "the agent before it").await;
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        let consulted = AtomicU8::new(CONSULTED);
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
                // The agent's client says nothing to the server meanwhile.
                tokio::time::sleep(ROUTE + Duration::from_secs(2)).await;
                let heard = of(&at_consulted, PRIVATE).len();
                heard_at_least(&at_consulted, PRIVATE, heard + 50, SOON, "still in private").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        agent.store(LEAVING, Ordering::Release);
        let gone = Instant::now();
        leave(&call, &desk, &leg, &mut candidate, How::Closed).await;
        heard_at_least(&at_caller, LEAVING, 50, BACK, "the agent after the loss").await;
        assert!(of(&at_agent, CALLER).iter().any(|at| *at > gone));
        silent(&at_caller, &[PRIVATE, CONSULTED], "the caller on hold");
        leg.record
    };
    let record = tokio::select! {
        record = story => record,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    // The agent's other device comes up. Their call is still the same one.
    let device = canonical_native_connections::party_with_scope(
        &call.f,
        &call.f.client.identity_id,
        97,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    let mut back = CanonicalClient::open(device).await.unwrap();
    let notice = told_to_be_back(&mut back, &record).await;
    assert_eq!(notice["payload"]["consultation"]["remote_continuing"], true);
    // Nothing had reached the client that the server could no longer reach.
    let unread = loop {
        match call.old.receive().await {
            Ok(frame) => assert!(
                !frame.original()["payload"]["consultation"].is_object(),
                "the notice reached a client without a route"
            ),
            Err(error) => break error,
        }
    };
    eprintln!("the silent client's channel ended its reading with {unread:?}");
    let _ = back.shutdown().await;
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_call_resumes_when_the_consulted_device_closes() {
    the_call_resumes_without_the_consulted_person(How::Closed).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_call_resumes_when_the_consulted_person_ends_their_connection() {
    the_call_resumes_without_the_consulted_person(How::Ended).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_call_resumes_when_the_consulted_person_is_revoked() {
    the_call_resumes_without_the_consulted_person(How::Revoked).await;
}

/// The agent is gone. The consulted person can't go on talking into a call
/// that is not theirs, and the caller is off hold but alone.
async fn the_caller_is_left_alone_without_the_agent(revoked: bool) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let opening = async {
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        leg
    };
    let leg = tokio::select! {
        leg = opening => leg,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    let (owner, peer) = (&call.f.client.identity_id, &call.f.peer.identity_id);
    // A customer on hold isn't alone, or the snapshot would tell of the talk.
    assert!(alone(&call, peer, "*").is_empty());
    // A reader who may not see the caller sees the agent as the only one. If
    // the agent were shown as not alone, that would tell of somebody hidden.
    assert_eq!(
        alone(&call, owner, &desk.identity),
        [call.owner_participant.clone()]
    );
    // Asked of the server itself: it holds the consulted person's route now.
    // The name is the server's own, so a name it never knew cannot pass below.
    #[cfg(feature = "test-support")]
    let route = {
        let store = &call.f.server.store;
        let origin = store
            .held_origin_for_test(replace_support::SESSION, &leg.connection)
            .expect("the consulted person's connection is held");
        let route = origin.runtime_connection_id().to_owned();
        let service = &call.f.server.service;
        assert_eq!(service.canonical_native_connection_live(&route), Some(true));
        route
    };
    if revoked {
        let store = &call.f.server.store;
        let admin = store.authenticate(&call.f.admin).unwrap();
        let own = store.authenticate(&call.f.client.credential).unwrap();
        store.revoke(&admin, &own.credential_id).unwrap();
    } else {
        call.old.close();
    }
    // Longer than both of the server's deadlines. A caller whose hold could
    // not be ended would lose the Session within this time.
    tokio::select! {
        () = tokio::time::sleep(BACK) => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
    }
    silent(&at_caller, &[PRIVATE, CONSULTED], "the caller on hold");
    silent(&at_consulted, &[CALLER], "the consulted person");
    // Their private connection is gone, although their device is still there.
    #[cfg(feature = "test-support")]
    {
        let service = &call.f.server.service;
        assert_eq!(service.private_audio_endpoints_for_test().unwrap(), 0);
        let store = &call.f.server.store;
        let held = store.held_origin_for_test(replace_support::SESSION, &leg.connection);
        assert!(held.is_err(), "the private connection outlived the agent");
        // And the server no longer holds the device's route. This proves
        // the result, not the shut-off step of the ending: the device's own
        // worker ends its connection once its right is withdrawn, and that
        // step only waits for it. No planted fault has turned this line red.
        assert_eq!(
            service.canonical_native_connection_live(&route),
            Some(false),
            "the server still holds the consulted person's device"
        );
    }
    assert_ne!(
        session_state(&call).await,
        "ended",
        "the caller lost the call"
    );
    assert_eq!(alone(&call, peer, "*"), [call.peer_participant.clone()]);
    // Whoever may not see the caller learns nothing about them.
    assert!(alone(&call, owner, &desk.identity).is_empty());
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_keeps_the_session_when_the_agent_closes_their_device() {
    the_caller_is_left_alone_without_the_agent(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_keeps_the_session_when_the_agent_is_revoked() {
    the_caller_is_left_alone_without_the_agent(true).await;
}

/// The caller hangs up on hold. That ends nothing: the private talk goes on.
/// Then the consulted person is gone as well, and nobody is left to connect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_left_alone_keeps_the_session_and_hears_no_one() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let leg = {
        let opening = async {
            heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
            let leg = desk
                .consult(&call, &mut candidate, "consult", "consulted")
                .await;
            tokio::select! {
                () = desk.settled(&call, "consult") => {}
                () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
            }
            leg
        };
        tokio::select! {
            leg = opening => leg,
            () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
            () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
        }
    };
    call.retained.close();
    agent.store(PRIVATE, Ordering::Release);
    tokio::select! {
        () = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            let (to, from) = (of(&at_consulted, PRIVATE).len(), of(&at_agent, CONSULTED).len());
            heard_at_least(&at_consulted, PRIVATE, to + 50, SOON, "the private talk").await;
            heard_at_least(&at_agent, CONSULTED, from + 50, SOON, "the private answer").await;
        } => {}
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
        () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
    }
    leave(&call, &desk, &leg, &mut candidate, How::Revoked).await;
    // Longer than both of the server's deadlines: a restore with nobody left
    // is done and never ends the Session as a failure.
    tokio::select! {
        () = tokio::time::sleep(BACK) => {}
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    assert_ne!(
        session_state(&call).await,
        "ended",
        "the agent lost the call"
    );
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// Stands in for a private assistant whose audio loop answers only when it is
/// told to. `None` never answers.
struct Loop {
    after: Option<Duration>,
    asked: Mutex<Option<Instant>>,
    answered: Mutex<Option<Instant>>,
    /// What happens just before the answer.
    last: Box<dyn Fn() + Send + Sync>,
}
impl Loop {
    fn new(after: Option<Duration>, last: impl Fn() + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            after,
            asked: Mutex::default(),
            answered: Mutex::default(),
            last: Box::new(last),
        })
    }
}
#[async_trait::async_trait]
impl connect_service::ConsultationInitializer for Loop {
    async fn initialize(
        &self,
        _: connect_service::ConsultationInitialization,
    ) -> connect_protocol::Result<()> {
        Ok(())
    }
    async fn silence(&self, _: &str) -> connect_protocol::Result<()> {
        *self.asked.lock().unwrap() = Some(Instant::now());
        match self.after {
            Some(after) => tokio::time::sleep(after).await,
            None => std::future::pending().await,
        }
        (self.last)();
        // Two packets later. All that was sent before is at the server by now.
        tokio::time::sleep(Duration::from_millis(40)).await;
        *self.answered.lock().unwrap() = Some(Instant::now());
        Ok(())
    }
    fn cancel(&self) {}
    async fn drain(&self) -> connect_protocol::Result<()> {
        Ok(())
    }
}

/// The call comes back only after every private route is confirmed shut, and
/// not at all when that confirmation never comes.
async fn the_call_waits_for_the_shut_off(after: Option<Duration>) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let agent = Arc::new(AtomicU8::new(PUBLIC));
    let speaking = agent.clone();
    let private = Loop::new(after, move || speaking.store(AGAIN, Ordering::Release));
    call.f
        .server
        .service
        .install_consultation_initializer(private.clone())
        .unwrap();
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let consulted = AtomicU8::new(CONSULTED);
    let story = async {
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        agent.store(LEAVING, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(200)).await;
        leave(&call, &desk, &leg, &mut candidate, How::Revoked).await;
        match after {
            Some(_) => {
                heard_at_least(&at_caller, AGAIN, 50, BACK, "the agent after it").await;
                let shut = private.answered.lock().unwrap().unwrap();
                let first = of(&at_caller, AGAIN)[0];
                assert!(first > shut, "the call came back before the shut-off");
                // Said before the call was given back, wherever it was kept
                // meanwhile: for the private device, which is gone.
                silent(&at_caller, &[LEAVING], "older sound came with the call");
            }
            None => {
                let until = Instant::now() + BACK;
                while session_state(&call).await != "ended" {
                    assert!(Instant::now() < until, "the caller stays on hold");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                assert!(private.asked.lock().unwrap().is_some());
                silent(&at_caller, &[LEAVING], "the call came back unconfirmed");
            }
        }
        silent(&at_caller, &[PRIVATE, CONSULTED], "the caller on hold");
        silent(&at_consulted, &[CALLER], "the consulted person");
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_call_comes_back_only_after_the_private_loop_has_answered() {
    the_call_waits_for_the_shut_off(Some(Duration::from_secs(3))).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_session_ends_when_the_shut_off_is_never_confirmed() {
    the_call_waits_for_the_shut_off(None).await;
}

/// The caller loses their credential while the call is being given back. They
/// hear nothing any more, and the agent keeps the Session.
async fn a_revoked_caller_gets_nothing_back(at_the_last_moment: bool) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let store = call.f.server.store.clone();
    let admin = call.f.admin.clone();
    let credential = call.retained_config.credential.clone();
    let revoked = Arc::new(Mutex::new(None));
    let done = revoked.clone();
    let revoke = move || {
        let admin = store.authenticate(&admin).unwrap();
        let own = store.authenticate(&credential).unwrap();
        store.revoke(&admin, &own.credential_id).unwrap();
        *done.lock().unwrap() = Some(Instant::now());
    };
    let late = revoke.clone();
    let private = Loop::new(Some(Duration::from_secs(1)), move || {
        if at_the_last_moment {
            let late = late.clone();
            // Races with the restore, which follows two packets later.
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(40));
                late()
            });
        }
    });
    call.f
        .server
        .service
        .install_consultation_initializer(private.clone())
        .unwrap();
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let story = async {
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        agent.store(LEAVING, Ordering::Release);
        leave(&call, &desk, &leg, &mut candidate, How::Revoked).await;
        if !at_the_last_moment {
            while private.asked.lock().unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            revoke();
        }
        // Longer than the server's own deadline for giving the call back.
        tokio::time::sleep(Duration::from_secs(20)).await;
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let at = revoked.lock().unwrap().unwrap();
    silent(&at_caller, &[PRIVATE, CONSULTED], "the caller on hold");
    let after = of(&at_caller, LEAVING)
        .iter()
        .filter(|heard| **heard > at + Duration::from_millis(100))
        .count();
    assert_eq!(after, 0, "the revoked caller heard the agent");
    if !at_the_last_moment {
        silent(&at_caller, &[LEAVING], "the revoked caller got the call");
    }
    silent(&at_consulted, &[CALLER], "the consulted person");
    let session = session_state(&call).await;
    assert_ne!(session, "ended", "the agent lost the call");
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_revoked_during_the_shut_off_gets_nothing_back() {
    a_revoked_caller_gets_nothing_back(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_revoked_as_the_call_comes_back_hears_no_more() {
    a_revoked_caller_gets_nothing_back(true).await;
}

/// Another change to the caller's connection, such as a credential renewal, is
/// under way when the call should come back. The server waits for that change
/// and nothing else: the call is back as soon as it is done.
#[cfg(feature = "test-support")]
async fn the_call_waits_for_another_change(asked_for: bool) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let service = call.f.server.service.clone();
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let story = async {
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        let renewal = service
            .hold_media_transition_for_test(replace_support::SESSION, REMOTE)
            .unwrap();
        let releasing = async |silence: Duration| {
            tokio::time::sleep(silence).await;
            silent(&at_caller, &[PRIVATE], "the caller on hold");
            agent.store(AGAIN, Ordering::Release);
            tokio::time::sleep(Duration::from_millis(200)).await;
            silent(&at_caller, &[AGAIN], "the other change was not waited for");
            let released = Instant::now();
            drop(renewal);
            heard_at_least(&at_caller, AGAIN, 25, SOON, "the agent after it").await;
            released
        };
        let released = if asked_for {
            let (released, ()) = tokio::join!(
                releasing(Duration::from_secs(2)),
                desk.give_back(&call, &leg, "return")
            );
            released
        } else {
            leave(&call, &desk, &leg, &mut candidate, How::Revoked).await;
            releasing(Duration::from_secs(4)).await
        };
        let waited = of(&at_caller, AGAIN)[0] - released;
        eprintln!("asked for: {asked_for}: the call was back {waited:?} after the other change");
        assert!(waited < Duration::from_millis(500), "{waited:?}");
        silent(&at_caller, &[PRIVATE, CONSULTED], "private audio");
        silent(&at_consulted, &[CALLER], "the consulted person");
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_waits_for_another_change_to_the_callers_connection() {
    the_call_waits_for_another_change(true).await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_call_comes_back_by_itself_after_another_change_to_the_callers_connection() {
    the_call_waits_for_another_change(false).await;
}

/// What happens while a private consultation waits for another change.
#[cfg(feature = "test-support")]
#[derive(Clone, Copy, PartialEq)]
enum Meanwhile {
    /// The other change is done.
    Done,
    /// The consulted person's credential is revoked, then the change is done.
    Revoked,
    /// The other change takes longer than the consultation may wait.
    TooLong,
    /// The agent cancels the consultation while the other change goes on.
    Cancelled,
}

/// Another change to the caller's connection, such as a credential renewal, is
/// under way when a private consultation should switch. The consultation was
/// refused for good then ("forbidden"). It waits for that change and for
/// nothing else, and holds no lock meanwhile: a revocation is done at once.
/// While it waits the media engine has changed nothing, so the caller and the
/// agent go on hearing each other without a gap, and the consulted person
/// hears nothing and is heard by nobody. The call closes when the engine
/// switches. A wait that ends without a switch never took the call away.
#[cfg(feature = "test-support")]
async fn a_consultation_waits_for_another_change(meanwhile: Meanwhile) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let service = call.f.server.service.clone();
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let since = |heard: &Arrivals, mark: u8, from: Instant| {
        let all = of(heard, mark);
        all.iter().filter(|at| **at >= from).count()
    };
    let story = async {
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let offered = desk
            .offer(&call, &mut candidate, "consult", "consulted")
            .await;
        let renewal = service
            .hold_media_transition_for_test(replace_support::SESSION, REMOTE)
            .unwrap();
        let leg = desk.join(&call, &mut candidate, offered).await;
        let asked = Instant::now();
        // The consultation waits. It is prepared and begun, and the engine
        // has switched nobody: the call goes on as it was, from the moment
        // the consultation was asked for, and nobody else hears any of it.
        // The consulted person speaks all the while, and nobody hears them.
        tokio::select! {
            () = tokio::time::sleep(Duration::from_millis(1500)) => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        let (to_caller, to_agent) = (
            since(&at_caller, PUBLIC, asked),
            since(&at_agent, CALLER, asked),
        );
        let pause = |heard: &Arrivals, mark: u8| {
            let mut all = of(heard, mark);
            all.retain(|at| *at >= asked - Duration::from_millis(100));
            all.push(Instant::now());
            all.windows(2).map(|pair| pair[1] - pair[0]).max().unwrap()
        };
        let (caller_pause, agent_pause) = (pause(&at_caller, PUBLIC), pause(&at_agent, CALLER));
        eprintln!(
            "while it waited: {to_caller} packets to the caller (longest pause \
             {caller_pause:?}), {to_agent} to the agent (longest pause {agent_pause:?})"
        );
        assert!(to_caller >= 50, "the caller heard {to_caller} packets");
        assert!(to_agent >= 50, "the agent heard {to_agent} packets");
        let limit = Duration::from_millis(250);
        assert!(
            caller_pause < limit,
            "the caller heard nothing for {caller_pause:?}"
        );
        assert!(
            agent_pause < limit,
            "the agent heard nothing for {agent_pause:?}"
        );
        silent(&at_consulted, &[PUBLIC, CALLER], "the consulted person");
        silent(&at_caller, &[CONSULTED], "the consulted person's audio");
        silent(&at_agent, &[CONSULTED], "the consulted person's audio");
        match meanwhile {
            Meanwhile::Done => {
                tokio::select! {
                    ended = desk.ended(&call, "consult", "completed") => {
                        panic!("the other change was not waited for: {ended}")
                    }
                    () = tokio::time::sleep(Duration::from_millis(300)) => {}
                }
                let released = Instant::now();
                drop(renewal);
                tokio::select! {
                    () = async {
                        let ended = desk.ended(&call, "consult", "completed").await;
                        let took = released.elapsed();
                        eprintln!("the consultation switched {took:?} after the other change");
                        assert!(took < Duration::from_secs(1), "{took:?}");
                        assert!(ended["problem"].is_null(), "{ended}");
                        agent.store(PRIVATE, Ordering::Release);
                        let what = "the agent in private";
                        heard_at_least(&at_consulted, PRIVATE, 50, SOON, what).await;
                        // The call is closed now: the agent hears the caller
                        // no more.
                        let closed = Instant::now() + Duration::from_millis(300);
                        tokio::time::sleep(Duration::from_millis(1000)).await;
                        let late = since(&at_agent, CALLER, closed);
                        assert_eq!(late, 0, "the agent still hears the caller");
                    } => {}
                    () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
                }
                silent(&at_caller, &[PRIVATE, CONSULTED], "private audio");
            }
            Meanwhile::Revoked => {
                // Nothing of the waiting consultation stands in its way.
                let revoking = Instant::now();
                leave(&call, &desk, &leg, &mut candidate, How::Revoked).await;
                let took = revoking.elapsed();
                eprintln!("the revocation took {took:?} while the consultation waited");
                assert!(took < Duration::from_millis(500), "{took:?}");
                drop(renewal);
                let ended = desk.ended(&call, "consult", "failed").await;
                eprintln!("after the revocation: {}", ended["problem"]);
                agent.store(AGAIN, Ordering::Release);
                caller.store(LEAVING, Ordering::Release);
                heard_at_least(&at_caller, AGAIN, 25, SOON, "the agent after it").await;
                heard_at_least(&at_agent, LEAVING, 25, SOON, "the caller after it").await;
                let marks = [PUBLIC, AGAIN, CALLER, LEAVING];
                silent(&at_consulted, &marks, "the revoked person");
            }
            Meanwhile::TooLong => {
                let ended = desk.ended(&call, "consult", "failed").await;
                let took = asked.elapsed();
                eprintln!("gave up after {took:?}: {}", ended["problem"]);
                assert!(took > Duration::from_secs(3), "{took:?}");
                // The record says what happened: the switch was not made.
                // It does not say that somebody was refused.
                let told = &ended["problem"]["code"];
                assert_eq!(told, "native-consultation-not-applied", "{ended}");
                // The call is given back although the other change goes on.
                agent.store(AGAIN, Ordering::Release);
                caller.store(LEAVING, Ordering::Release);
                heard_at_least(&at_caller, AGAIN, 25, SOON, "the agent after it").await;
                heard_at_least(&at_agent, LEAVING, 25, SOON, "the caller after it").await;
                let marks = [PUBLIC, AGAIN, CALLER, LEAVING];
                silent(&at_consulted, &marks, "the consulted person");
                drop(renewal);
            }
            Meanwhile::Cancelled => {
                let cancelled = Instant::now();
                desk.cancel(&call, "consult").await;
                // The cancel ends the wait at once, long before its limit.
                let ended = desk.ended(&call, "consult", "cancelled").await;
                let took = cancelled.elapsed();
                eprintln!("ended {took:?} after the cancel: {}", ended["problem"]);
                assert!(took < Duration::from_secs(1), "{took:?}");
                // The call is given back although the other change goes on.
                agent.store(AGAIN, Ordering::Release);
                caller.store(LEAVING, Ordering::Release);
                heard_at_least(&at_caller, AGAIN, 25, BACK, "the agent after it").await;
                heard_at_least(&at_agent, LEAVING, 25, BACK, "the caller after it").await;
                let took = cancelled.elapsed();
                eprintln!("the call was back {took:?} after the cancel");
                let marks = [PUBLIC, AGAIN, CALLER, LEAVING];
                silent(&at_consulted, &marks, "the consulted person");
                drop(renewal);
            }
        }
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_waits_for_another_change_to_the_callers_connection() {
    a_consultation_waits_for_another_change(Meanwhile::Done).await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revocation_is_not_held_up_by_a_waiting_consultation() {
    a_consultation_waits_for_another_change(Meanwhile::Revoked).await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_consultation_that_is_cancelled_gives_the_call_back() {
    a_consultation_waits_for_another_change(Meanwhile::Cancelled).await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_that_waited_too_long_ends_as_not_in_time() {
    a_consultation_waits_for_another_change(Meanwhile::TooLong).await;
}

/// The consulted person asks to go on from another device. A private device
/// can't be moved: not during the talk, and not when the talk is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consulted_person_moves_to_no_other_device() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let expires = chrono::Utc::now().timestamp() + 600;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let (config, endpoint) = canonical_native_connections::provision_native_party(
        &call.f,
        &desk.identity,
        222,
        vec!["audio".into()],
        scope.clone(),
        expires,
    );
    let other = CanonicalClient::open(config).await.unwrap();
    scope.operations.push("connection.replace".into());
    let store = call.f.server.store.clone();
    let key = store.issue(&desk.identity, scope, expires).unwrap();
    let mut mover = replace_support::http_as(&call.f, &key.token).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let at_other = listen(&other);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let consulted = AtomicU8::new(CONSULTED);
    let story = async {
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted")
            .await;
        let mut move_to_other = async |operation: &str| {
            let command = TransitionCommand {
                connection_id: Some(leg.connection.clone()),
                ..replace_support::command(
                    &call,
                    operation,
                    &endpoint,
                    replace_support::topology_revision(&call).await,
                )
            };
            let refused = mover.transition(command).await;
            eprintln!("{operation}: {refused:?}");
            assert!(refused.is_err(), "{operation}: {refused:?}");
        };
        tokio::select! {
            () = async {
                desk.settled(&call, "consult").await;
                agent.store(PRIVATE, Ordering::Release);
                heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
                move_to_other("move-during").await;
                let heard = of(&at_consulted, PRIVATE).len();
                heard_at_least(&at_consulted, PRIVATE, heard + 50, SOON, "the private talk").await;
            } => {}
            () = speaker(&candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        leave(&call, &desk, &leg, &mut candidate, How::Ended).await;
        move_to_other("move-while-leaving").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        agent.store(AGAIN, Ordering::Release);
        heard_at_least(&at_caller, AGAIN, 50, BACK, "the agent after it").await;
        move_to_other("move-after").await;
        let heard = of(&at_caller, AGAIN).len();
        heard_at_least(&at_caller, AGAIN, heard + 50, SOON, "after the late move").await;
        silent(&at_consulted, &[AGAIN, CALLER], "the consulted person");
        let everyone = [CALLER, PUBLIC, PRIVATE, CONSULTED, AGAIN];
        silent(&at_other, &everyone, "the other device");
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = other.shutdown().await;
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// The agent goes on with another device of their own, and from there asks a
/// colleague for a private talk. That is refused, and the call goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_who_changed_device_is_refused_a_private_talk_and_the_call_goes_on() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let (config, endpoint) = replace_support::replacement_device(&call.f, 222);
    let (mut mover, _) = replace_support::controller(&call.f, true).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_consulted = listen(&candidate);
    let caller = AtomicU8::new(CALLER);
    let agent = AtomicU8::new(PUBLIC);
    let moved = AtomicU8::new(AGAIN);
    let story = async {
        heard_at_least(&at_caller, PUBLIC, 25, SOON, "the agent before it").await;
        let revision = replace_support::topology_revision(&call).await;
        let command = replace_support::command(&call, "agent-moves", &endpoint, revision);
        let (_, mut next) = replace_support::prepare(&call.f, &mut mover, config, &command).await;
        replace_support::confirm(&mut next, epoch).await;
        desk.from = next.connection.clone();
        replace_support::wait_state(
            (&call.f, &call.f.client.identity_id),
            &mut mover,
            &call.cid,
            // The device that asked for the move.
            Some("codec-target"),
            "agent-moves",
            &["completed"],
            Duration::from_secs(20),
        )
        .await;
        let at_agent = listen(&next.device);
        tokio::select! {
            () = async {
                heard_at_least(&at_caller, AGAIN, 50, SOON, "the agent after the move").await;
                heard_at_least(&at_agent, CALLER, 50, SOON, "the caller after the move").await;
                desk.consult(&call, &mut candidate, "consult", "consulted").await;
                let refused = desk.ended(&call, "consult", "failed").await;
                assert_eq!(refused["problem"]["code"], "native-consultation-not-applied");
                let (to_caller, to_agent) =
                    (of(&at_caller, AGAIN).len(), of(&at_agent, CALLER).len());
                heard_at_least(&at_caller, AGAIN, to_caller + 50, SOON, "the agent").await;
                heard_at_least(&at_agent, CALLER, to_agent + 50, SOON, "the caller").await;
            } => {}
            () = speaker(&next.device, next.handle, &moved, epoch) => unreachable!(),
        }
        silent(
            &at_consulted,
            &[CALLER, PUBLIC, AGAIN],
            "the consulted person",
        );
        let _ = next.device.shutdown().await;
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
