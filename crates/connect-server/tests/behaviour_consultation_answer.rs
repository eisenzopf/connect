//! The person whom a consultation names joins it from a device of their own, on
//! a real server and over the public interface only. No test registers anything
//! at the Store. Every claim about sound is about audio that reached a listener.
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
use replace_support::Call;

const CALLER: u8 = 0x33;
const PUBLIC: u8 = 0x11;
const PRIVATE: u8 = 0x22;
const CONSULTED: u8 = 0x44;
const RETURNING: u8 = 0x2a;
const AGAIN: u8 = 0x55;
const SOON: Duration = Duration::from_secs(5);

fn silent(heard: &Arrivals, marks: &[u8], what: &str) {
    for mark in marks {
        assert_eq!(of(heard, *mark).len(), 0, "{what}: {mark:#x}");
    }
}
async fn started() -> Call {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    replace_support::call().await
}
/// Both people of the public call speak while `story` runs.
async fn during_the_call(call: &Call, agent: &AtomicU8, story: impl std::future::Future) {
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(CALLER);
    tokio::select! {
        _ = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, agent, epoch) => unreachable!(),
    }
}
/// The whole refusal, without the names of the one attempt.
fn refusal(reply: &rvoip_uctp::v2::Envelope) -> Value {
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());
    let mut payload = reply.original()["payload"].clone();
    if let Some(payload) = payload.as_object_mut() {
        payload.retain(|name, _| !name.ends_with("_id"));
    }
    payload
}
fn category(refusal: &Value) -> &str {
    refusal["category"].as_str().unwrap_or_default()
}
/// One more device of `identity`, with its own credential.
async fn device(call: &Call, identity: &str, index: usize) -> CanonicalClient {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    device_with(call, identity, index, scope).await
}
async fn device_with(call: &Call, identity: &str, index: usize, scope: Scope) -> CanonicalClient {
    let (config, _) = canonical_native_connections::provision_native_party(
        &call.f,
        identity,
        index,
        vec!["audio".into()],
        scope,
        chrono::Utc::now().timestamp() + 600,
    );
    CanonicalClient::open(config).await.unwrap()
}
/// Somebody who is in no Conversation at all.
fn stranger(call: &Call) -> String {
    let store = &call.f.server.store;
    let admin = store.authenticate(&call.f.admin).unwrap().credential_id;
    let person = ProvisioningCommand::Identity {
        operation_id: "stranger".into(),
        alias: "stranger".into(),
        kind: IdentityKind::Human,
        display_name: None,
    };
    let ProvisioningOutcome::Identity { identity_id, .. } =
        store.execute_provisioning(&admin, person).unwrap()
    else {
        panic!("identity outcome")
    };
    identity_id
}
/// The person who was asked is refused like everybody else.
async fn refused(call: &Call, client: &mut CanonicalClient, asked: &Asked, connection: &str) {
    let offer = private_offer(&asked.record);
    let reply = send_offer(&call.cid, client, connection, offer).await;
    assert_eq!(category(&refusal(&reply)), "auth", "{connection}");
}
fn revoke(call: &Call, credential: &str) {
    let store = &call.f.server.store;
    let admin = store.authenticate(&call.f.admin).unwrap();
    store.revoke(&admin, credential).unwrap();
}
/// The agent's own words still reach the caller.
async fn still_public(at_caller: &Arrivals, what: &str) {
    let heard = of(at_caller, PUBLIC).len();
    heard_at_least(at_caller, PUBLIC, heard + 50, SOON, what).await;
}
async fn over(call: Call, others: Vec<CanonicalClient>) {
    for other in others {
        let _ = other.shutdown().await;
    }
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_named_person_joins_and_the_server_switches_without_being_asked_again() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let (at_caller, at_agent, at_consulted) = (
        listen(&call.retained),
        listen(&call.old),
        listen(&candidate),
    );
    let agent = AtomicU8::new(PUBLIC);
    let story = async {
        heard_at_least(&at_caller, PUBLIC, 25, SOON, "the agent before it").await;
        heard_at_least(&at_agent, CALLER, 25, SOON, "the caller before it").await;
        let asked = desk.ask(&call, "consult").await;
        let offered = Desk::claim(&call, &mut candidate, &asked, "consulted").await;
        still_public(&at_caller, "the call while the device prepares").await;
        offered.answer(&mut candidate).await.unwrap();
        let leg = desk.leg(offered, Value::Null);
        let voice = AtomicU8::new(CONSULTED);
        let epoch = Instant::now() + Duration::from_millis(20);
        let private = async {
            // Nobody repeats the request: the server goes on by itself.
            desk.settled(&call, "consult").await;
            agent.store(PRIVATE, Ordering::Release);
            heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
            heard_at_least(&at_agent, CONSULTED, 50, SOON, "the consulted person").await;
            silent(&at_caller, &[PRIVATE, CONSULTED], "the caller heard it");
            silent(
                &at_consulted,
                &[CALLER],
                "the consulted person heard the caller",
            );
            agent.store(RETURNING, Ordering::Release);
            desk.give_back(&call, &leg, "return").await;
        };
        tokio::select! {
            () = private => {}
            () = speaker(&candidate, leg.handle, &voice, epoch) => unreachable!(),
        }
        agent.store(AGAIN, Ordering::Release);
        heard_at_least(&at_caller, AGAIN, 50, SOON, "the agent after the return").await;
        silent(
            &at_caller,
            &[PRIVATE, CONSULTED],
            "private audio was released",
        );
        // The record is over, also for the person it named.
        let offer = private_offer(&asked.record);
        let reply = send_offer(&call.cid, &mut candidate, "too-late", offer).await;
        assert_eq!(category(&refusal(&reply)), "auth");
    };
    during_the_call(&call, &agent, story).await;
    over(call, vec![candidate]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn everybody_else_gets_the_same_answer_for_every_record() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    let cid = call.cid.clone();
    let caller = call
        .f
        .server
        .store
        .authenticate(&call.retained_config.credential);
    let caller = caller.unwrap().identity_id;
    let agent = call.f.client.identity_id.clone();
    // Another device of the caller on hold, and one of the agent.
    let mut others = vec![
        device(&call, &caller, 231).await,
        device(&call, &agent, 232).await,
        device(&call, &stranger(&call), 235).await,
    ];
    let nothing = send_offer(
        &cid,
        &mut candidate,
        "nothing",
        private_offer("rec_unknown"),
    )
    .await;
    let expected = refusal(&nothing);
    assert_eq!(category(&expected), "auth");
    for (at, other) in others.iter_mut().enumerate() {
        for (what, record) in [("known", asked.record.as_str()), ("unknown", "rec_unknown")] {
            let name = format!("{what}-{at}");
            let reply = send_offer(&cid, other, &name, private_offer(record)).await;
            assert_eq!(refusal(&reply), expected, "{name}");
        }
    }
    // None of it used the place up.
    let offered = Desk::claim(&call, &mut candidate, &asked, "consulted").await;
    offered.answer(&mut candidate).await.unwrap();
    desk.settled(&call, "consult").await;
    others.push(candidate);
    over(call, others).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_one_audio_stream_on_one_device_takes_the_place() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let mut second = device(&call, &desk.identity, 233).await;
    let asked = desk.ask(&call, "consult").await;
    let cid = call.cid.clone();
    let good = private_offer(&asked.record);
    let audio = good["streams_offered"][0].clone();
    let mut two = audio.clone();
    two["id"] = json!("second-voice");
    let mut one_way = audio.clone();
    one_way["direction"] = json!("recvonly");
    let video =
        json!({"id":"picture","kind":"video","direction":"sendrecv","codec_preferences":["vp8"]});
    for (name, streams) in [
        ("two-voices", json!([audio, two])),
        ("one-way", json!([one_way])),
        ("video", json!([audio, video])),
    ] {
        let mut offer = good.clone();
        offer["streams_offered"] = streams;
        let reply = send_offer(&cid, &mut candidate, name, offer).await;
        assert_eq!(reply.kind(), "error", "{name}: {:?}", reply.original());
    }
    let mut unknown = good.clone();
    unknown["private_consultation"]["profile"] = json!("another");
    let reply = send_offer(&cid, &mut candidate, "profile", unknown).await;
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());

    let (first, other) = tokio::join!(
        send_offer(&cid, &mut candidate, "device-one", good.clone()),
        send_offer(&cid, &mut second, "device-two", good),
    );
    let winners = [&first, &other]
        .iter()
        .filter(|reply| reply.kind() == "connection.answer")
        .count();
    assert_eq!(winners, 1, "{:?} {:?}", first.original(), other.original());
    let lost = if first.kind() == "error" {
        &first
    } else {
        &other
    };
    // Too late for the place, or even for the consultation: the winner's device
    // may have been switched in before this offer was read.
    let refused = refusal(lost);
    assert!(
        ["conflict", "auth"].contains(&category(&refused)),
        "{refused}"
    );
    over(call, vec![candidate, second]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_that_goes_ends_the_consultation_and_the_agent_asks_again() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let mut second = device(&call, &desk.identity, 234).await;
    let at_caller = listen(&call.retained);
    let story = async {
        let asked = desk.ask(&call, "consult-one").await;
        let _offered = Desk::claim(&call, &mut candidate, &asked, "consulted-one").await;
        candidate.close();
        desk.ended(&call, "consult-one", "failed").await;
        still_public(&at_caller, "the call after the device went").await;
        let asked = desk.ask(&call, "consult-two").await;
        let offered = Desk::claim(&call, &mut second, &asked, "consulted-two").await;
        offered.answer(&mut second).await.unwrap();
        desk.settled(&call, "consult-two").await;
    };
    during_the_call(&call, &AtomicU8::new(PUBLIC), story).await;
    over(call, vec![candidate, second]).await;
}

/// What happens before the person could be switched in.
#[derive(Clone, Copy, Debug)]
enum Lost {
    Cancelled,
    AgentRevoked,
    PersonRevoked,
}
/// The consultation is lost, before or after the person's device claimed it.
async fn nobody_is_switched_in(lost: Lost, claimed: bool) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let (at_caller, at_consulted) = (listen(&call.retained), listen(&candidate));
    let agent = AtomicU8::new(PUBLIC);
    let story = async {
        let asked = desk.ask(&call, "consult").await;
        let offered = match claimed {
            true => Some(Desk::claim(&call, &mut candidate, &asked, "consulted").await),
            false => None,
        };
        match lost {
            Lost::Cancelled => desk.cancel(&call, "consult").await,
            Lost::AgentRevoked => revoke(&call, &desk.key),
            Lost::PersonRevoked => {
                let own = call.f.server.store.authenticate(&desk.config.credential);
                revoke(&call, &own.unwrap().credential_id);
            }
        }
        if let Some(offered) = offered {
            let _ = offered.answer(&mut candidate).await;
        } else if !matches!(lost, Lost::PersonRevoked) {
            let offer = private_offer(&asked.record);
            let reply = send_offer(&call.cid, &mut candidate, "late", offer).await;
            assert_eq!(category(&refusal(&reply)), "auth");
        }
        still_public(&at_caller, "the call goes on").await;
        still_public(&at_caller, "the call still goes on").await;
        silent(&at_consulted, &[PUBLIC, CALLER], "somebody was switched in");
    };
    during_the_call(&call, &agent, story).await;
    over(call, vec![candidate]).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_consultation_takes_nobody() {
    nobody_is_switched_in(Lost::Cancelled, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_cancelled_after_the_claim_switches_nobody() {
    nobody_is_switched_in(Lost::Cancelled, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_agent_invites_nobody() {
    nobody_is_switched_in(Lost::AgentRevoked, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_revoked_after_the_claim_switches_nobody() {
    nobody_is_switched_in(Lost::AgentRevoked, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_revoked_after_the_claim_is_not_switched_in() {
    nobody_is_switched_in(Lost::PersonRevoked, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_caller_is_told_nothing_about_the_person_who_joins() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    let offered = Desk::claim(&call, &mut candidate, &asked, "consulted").await;
    offered.answer(&mut candidate).await.unwrap();
    desk.settled(&call, "consult").await;
    // The refused word about an unknown Connection is the last one to come.
    let end = replace_support::scope(&call.cid, Some("nobody"), Some("probe"));
    let reason = json!({"reason_code":1000,"reason":"probe"});
    let caller = &mut call.retained;
    caller
        .send_value("connection.end", reason, end)
        .await
        .unwrap();
    loop {
        let frame = caller.receive().await.unwrap();
        let text = frame.original().to_string();
        assert!(!text.contains(&asked.record), "{text}");
        assert!(!text.contains("\"consulted\""), "{text}");
        if frame.kind() == "error" {
            break;
        }
    }
    let mut own = replace_support::http_as(&call.f, &call.retained_config.credential).await;
    let nothing = serde_json::from_value(json!({})).unwrap();
    let room = own.conversation_snapshot(&call.cid, nothing).await.unwrap();
    let room = serde_json::to_string(&room).unwrap();
    assert!(!room.contains(&asked.record), "{room}");
    assert!(!room.contains("\"consulted\""), "{room}");
    over(call, vec![candidate]).await;
}

/// Like every other command, a repeated offer reads its own original.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_offer_is_the_same_original() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    let offered = Desk::claim(&call, &mut candidate, &asked, "consulted").await;
    let offer = private_offer(&asked.record);
    let again = send_offer(&call.cid, &mut candidate, "consulted", offer.clone()).await;
    let again = again.original();
    assert_eq!(again["type"], "operation.updated", "{again:?}");
    assert_eq!(again["payload"]["state"], "preparing", "{again:?}");
    // The same name with another offer is not a repetition.
    let mut other = offer;
    other["streams_offered"][0]["id"] = json!("another-voice");
    let mut reply = send_offer(&call.cid, &mut candidate, "consulted", other).await;
    // The status before it ends with a word of its own.
    while reply.kind() == "ack" {
        reply = replace_support::control(&mut candidate).await.unwrap();
    }
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());
    // Neither disturbed the one that takes the place.
    offered.answer(&mut candidate).await.unwrap();
    desk.settled(&call, "consult").await;
    let mut own = replace_support::http_as(&call.f, &desk.config.credential).await;
    let scope = replace_support::scope(&call.cid, None, None);
    let done = own.operation_get("offer-consulted", scope).await.unwrap();
    let done = serde_json::to_value(done).unwrap();
    assert_eq!(done["state"], "completed", "{done:?}");
    assert_eq!(done["record_id"], again["payload"]["record_id"], "{done:?}");
    over(call, vec![candidate]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn somebody_who_was_removed_and_added_again_is_not_the_one_who_was_asked() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    desk.remove_consulted(&call).await;
    refused(&call, &mut candidate, &asked, "removed").await;
    let nothing = serde_json::from_value(json!({})).unwrap();
    let room = desk
        .controller
        .conversation_snapshot(&call.cid, nothing)
        .await;
    let add = json!({"type":"conversation.participant.add",
        "payload":{"identity_id":desk.identity,"kind":"human","role":"consultant"}});
    desk.controller
        .participant_change(
            &call.cid,
            "add-again",
            Some(room.unwrap().revision),
            serde_json::from_value(add).unwrap(),
        )
        .await
        .unwrap();
    refused(&call, &mut candidate, &asked, "added-again").await;
    over(call, vec![candidate]).await;
}

/// An assistant gets its private context from its provider. A device that
/// holds its credential does not take the place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_assistant_does_not_join_like_a_person() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::with(&mut call, IdentityKind::Ai).await;
    let asked = desk.ask(&call, "consult").await;
    refused(&call, &mut candidate, &asked, "assistant").await;
    over(call, vec![candidate]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_that_may_not_listen_leaves_the_place_free() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let mute = Scope::collaboration(vec!["*".into()]);
    let mut mute = device_with(&call, &desk.identity, 236, mute).await;
    let asked = desk.ask(&call, "consult").await;
    refused(&call, &mut mute, &asked, "mute").await;
    let offered = Desk::claim(&call, &mut candidate, &asked, "consulted").await;
    offered.answer(&mut candidate).await.unwrap();
    desk.settled(&call, "consult").await;
    over(call, vec![candidate, mute]).await;
}

/// The agent is somebody whom the answering credential must be allowed to reach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_credential_that_may_not_reach_the_agent_leaves_the_place_free() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let caller = call
        .f
        .server
        .store
        .authenticate(&call.retained_config.credential);
    let others = vec![desk.identity.clone(), caller.unwrap().identity_id];
    let agent = call.f.client.identity_id.clone();
    let device = |recipients: Vec<String>, index| {
        let mut scope = Scope::collaboration(recipients);
        scope.operations.push("stream.subscribe".into());
        device_with(&call, &desk.identity, index, scope)
    };
    let mut without = device(others.clone(), 237).await;
    let mut with = device([others, vec![agent]].concat(), 238).await;
    let asked = desk.ask(&call, "consult").await;
    refused(&call, &mut without, &asked, "without-the-agent").await;
    // The same names and the agent are enough, so it was the agent's absence.
    let offered = Desk::claim(&call, &mut with, &asked, "consulted").await;
    offered.answer(&mut with).await.unwrap();
    desk.settled(&call, "consult").await;
    candidate.close();
    over(call, vec![with, without]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_follows_the_release_of_a_store_in_use() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    let hold = Duration::from_millis(400);
    let service = call.f.server.service.clone();
    service.hold_store_at_next_answer_for_test(hold).unwrap();
    let sent = Instant::now();
    let offered = Desk::claim(&call, &mut candidate, &asked, "consulted").await;
    let took = sent.elapsed();
    assert!(!service
        .store_hold_at_next_answer_pending_for_test()
        .unwrap());
    // It ended with the release and not with the limit.
    assert!(
        took >= hold && took < Duration::from_millis(1900),
        "{took:?}"
    );
    offered.answer(&mut candidate).await.unwrap();
    desk.settled(&call, "consult").await;
    over(call, vec![candidate]).await;
}

/// A Store in use for longer refuses the answer and keeps nothing of it.
async fn refused_by_a_store_in_use(same_device: bool) {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let mut second = device(&call, &desk.identity, 239).await;
    let at_caller = listen(&call.retained);
    let story = async {
        let asked = desk.ask(&call, "consult").await;
        let service = call.f.server.service.clone();
        let hold = Duration::from_millis(2500);
        service.hold_store_at_next_answer_for_test(hold).unwrap();
        let sent = Instant::now();
        let offer = private_offer(&asked.record);
        let reply = send_offer(&call.cid, &mut candidate, "consulted", offer).await;
        let took = sent.elapsed();
        let refused = refusal(&reply);
        // Contention as `contracts/connect-uctp.md` defines it.
        let busy = json!({"category":"authorization","code":503,"reason":"authority_unavailable"});
        assert_eq!(refused, busy);
        assert!(took >= Duration::from_secs(2) && took < hold, "{took:?}");
        tokio::time::sleep_until(sent + hold + Duration::from_millis(300)).await;
        // Had it kept the place, only the same device could go on.
        let (device, connection) = if same_device {
            (&mut candidate, "consulted")
        } else {
            (&mut second, "consulted-elsewhere")
        };
        let offered = Desk::claim(&call, device, &asked, connection).await;
        still_public(&at_caller, "the call beside the Store in use").await;
        offered.answer(device).await.unwrap();
        desk.settled(&call, "consult").await;
    };
    during_the_call(&call, &AtomicU8::new(PUBLIC), story).await;
    over(call, vec![candidate, second]).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_refused_by_a_store_in_use_can_be_sent_again() {
    refused_by_a_store_in_use(true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_refused_by_a_store_in_use_leaves_the_place_free() {
    refused_by_a_store_in_use(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawn_device_does_not_join() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    let store = call.f.server.store.clone();
    let admin = store.authenticate(&call.f.admin).unwrap().credential_id;
    let withdraw = |expected_revision| ProvisioningCommand::RevokeEndpoint {
        operation_id: format!("withdraw-{expected_revision}"),
        endpoint_id: desk.endpoint.clone(),
        expected_revision,
    };
    // Provisioned at 0 and verified at 1.
    store.execute_provisioning(&admin, withdraw(1)).unwrap();
    let offer = private_offer(&asked.record);
    let reply = send_offer(&call.cid, &mut candidate, "withdrawn", offer).await;
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());
    over(call, vec![candidate]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_joins_after_the_deadline() {
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    desk.limit(&call, "consult", 2).await;
    let asked = desk.ask(&call, "consult").await;
    desk.ended(&call, "consult", "failed").await;
    refused(&call, &mut candidate, &asked, "late").await;
    over(call, vec![candidate]).await;
}

/// The original does not outlive the server that held the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_server_knows_no_open_consultation() {
    let mut call = started().await;
    let (mut desk, candidate) = Desk::new(&mut call).await;
    let asked = desk.ask(&call, "consult").await;
    let _ = candidate.shutdown().await;
    call.f.server.shutdown().await.unwrap();
    call.f.server = RunningCanonicalServer::start(call.f.config.clone())
        .await
        .unwrap();
    let mut config = desk.config.clone();
    config.endpoint = call.f.server.address;
    let mut candidate = CanonicalClient::open(config).await.unwrap();
    refused(&call, &mut candidate, &asked, "restarted").await;
    over(call, vec![candidate]).await;
}

/// Another writer has the Conversation while the person answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_conversation_delays_the_answer_and_not_the_call() {
    use connect_store::{AuthorityMode, AuthorityScope};
    let mut call = started().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let at_caller = listen(&call.retained);
    let story = async {
        let asked = desk.ask(&call, "consult").await;
        let scope = AuthorityScope::conversation(&call.cid, AuthorityMode::Write).unwrap();
        let store = call.f.server.store.clone();
        let mut busy = store.try_acquire_authority(std::slice::from_ref(&scope));
        while busy.is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
            busy = store.try_acquire_authority(std::slice::from_ref(&scope));
        }
        let held = async {
            heard_at_least(&at_caller, PUBLIC, 25, SOON, "the call before").await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            still_public(&at_caller, "the call beside the held lock").await;
            drop(busy);
        };
        let claim = Desk::claim(&call, &mut candidate, &asked, "consulted");
        let ((), offered) = tokio::join!(held, claim);
        offered.answer(&mut candidate).await.unwrap();
        desk.settled(&call, "consult").await;
    };
    during_the_call(&call, &AtomicU8::new(PUBLIC), story).await;
    over(call, vec![candidate]).await;
}
