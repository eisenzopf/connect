//! An agent who took a call over asks a colleague in private, on a real server.
//! Every claim is about audio that reached a listener.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient},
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
#[path = "behaviour/handoff_chain_support.rs"]
mod handoff_chain_support;
#[path = "behaviour/private_support.rs"]
#[allow(dead_code)]
mod private_support;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;
use handoff_chain_support::*;
use private_support::*;

const BEFORE: u8 = 0x31;
const BETWEEN: u8 = 0x41;
const BACK: u8 = 0x51;
const FINAL: u8 = 0x61;
const FIRST_AGENT: u8 = 0x12;
const SECOND_AGENT: u8 = 0x23;
/// What agent 2 says privately and, after the return, publicly.
const PRIVATE: u8 = 0x33;
const PUBLIC_AGAIN: u8 = 0x43;
const PRIVATE_AGAIN: u8 = 0x53;
const THIRD_AGENT: u8 = 0x44;
const FOURTH_AGENT: u8 = 0x14;
const TAKEN: u8 = 0x54;
const SILENCE: u8 = 0xff;
const SOON: Duration = Duration::from_secs(5);
/// A packet that was already on its way when the route changed.
const ON_THE_WIRE: Duration = Duration::from_millis(200);

fn logs() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}
fn sound(heard: &Arrivals, from: Instant) -> usize {
    let all = heard.lock().unwrap();
    all.iter()
        .filter(|a| a.0 > from && !matches!(a.1, 0xff | 0x7f | 0xfe | 0x7e))
        .count()
}
async fn heard_after(heard: &Arrivals, mark: u8, from: Instant, what: &str) {
    let until = Instant::now() + SOON;
    while of(heard, mark).iter().filter(|at| **at > from).count() < 50 {
        assert!(Instant::now() < until, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// How agent 2 got the call.
#[derive(Clone, Copy, PartialEq)]
enum Taken {
    /// Agent 1 asked agent 2 in private first, then stayed as an observer.
    AfterAsking,
    /// Agent 1 asked agent 2 in private first, then left.
    AfterAskingAndLeft,
    DirectlyBesideAnObserver,
    DirectlyAndAlone,
}

/// How agent 2 passes the call on.
#[derive(Clone, Copy, PartialEq)]
enum PassedOn {
    /// To agent 4, before any private talk.
    AtOnce,
    /// To agent 4, after a private talk with agent 3 and the return.
    AfterTheReturn,
    /// To agent 3, out of a second private talk with them.
    OutOfTheSecondTalk,
    /// To agent 4, who gives it back to agent 2. Agent 2 prepares a new
    /// connection for it, then asks agent 3 in private and returns.
    AndTakenBack,
    /// To agent 4, who asks agent 3 in private and returns while agent 2
    /// observes on the connection that once was a private guest.
    ToOneWhoAsks,
    /// To agent 3, out of a second private talk with them. Agent 3 then asks
    /// agent 4 in private and returns.
    OutOfTheSecondTalkToOneWhoAsks,
}
/// What someone in a private talk says, and what reached them.
#[derive(Clone, Copy)]
struct Voice<'a> {
    says: &'a AtomicU8,
    hears: &'a Arrivals,
}

/// Agent 2 takes the call, asks agent 3 in private, comes back to the caller,
/// asks again and passes the call on. While a private part lasts the
/// caller is silent, so any sound at agent 1 or at the caller is private.
async fn whole_call(taken: Taken, passed: PassedOn) {
    logs();
    let asked = matches!(taken, Taken::AfterAsking | Taken::AfterAskingAndLeft);
    let observed = matches!(taken, Taken::AfterAsking | Taken::DirectlyBesideAnObserver);
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    let mut third = floor.agent(&mut call, "third", 222).await;
    let mut fourth = floor.agent(&mut call, "fourth", 223).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let agent = [FIRST_AGENT, SECOND_AGENT, THIRD_AGENT].map(AtomicU8::new);
    let at_caller = listen(&call.retained);
    let at = [
        listen(&call.old),
        listen(&second.client),
        listen(&third.client),
    ];
    let at_fourth = listen(&fourth.client);
    let new_agent = AtomicU8::new(FOURTH_AGENT);
    let say = |who: &AtomicU8, mark: u8| who.store(mark, Ordering::Release);
    let talk = async {
        heard_at_least(&at[0], BEFORE, 50, SOON, "agent 1 before it").await;
        heard_at_least(&at_caller, FIRST_AGENT, 50, SOON, "the caller before it").await;
        let (two, record) = if asked {
            let (two, record) = consult(&call, floor.first(), &mut second, "consult-first").await;
            (two, Some(record))
        } else {
            (second.prepare(&call, "prepared-second").await, None)
        };
        let room = Room {
            call: &call,
            epoch,
            caller: &caller,
            agent: &agent,
            at: &at,
            at_caller: &at_caller,
            at_fourth: &at_fourth,
            new_agent: &new_agent,
        };
        let story = async {
            if record.is_some() {
                consulting(&call, floor.first(), "consult-first").await;
            }
            let outgoing = if observed {
                OutgoingDisposition::Observe
            } else {
                OutgoingDisposition::Leave
            };
            let to = second.leg();
            floor
                .hand_off_after(&call, FIRST, &to, outgoing, "handoff", record.as_deref())
                .await;
            say(&agent[0], SILENCE);
            say(&caller, BETWEEN);
            heard_at_least(&at[1], BETWEEN, 50, SOON, "agent 2 in the public call").await;
            if observed {
                // Two mixed speakers carry neither of their marks.
                say(&agent[1], SILENCE);
                heard_at_least(&at[0], BETWEEN, 50, SOON, "the observer in the public call").await;
            }
            let own = to.side.clone();

            // The first private part, and the way back.
            if matches!(
                passed,
                PassedOn::AfterTheReturn
                    | PassedOn::OutOfTheSecondTalk
                    | PassedOn::OutOfTheSecondTalkToOneWhoAsks
            ) {
                let observer = observed.then_some(&at[0]);
                let asker = room.agent(1);
                room.private_talk(
                    &own,
                    asker,
                    (&mut third, room.agent(2)),
                    "consult-one",
                    observer,
                )
                .await;
            }

            if !matches!(
                passed,
                PassedOn::OutOfTheSecondTalk | PassedOn::OutOfTheSecondTalkToOneWhoAsks
            ) {
                say(&agent[1], SILENCE);
                let handle = fourth.prepare(&call, "prepared-fourth").await;
                tokio::select! {
                    () = async {
                        floor
                            .hand_off(&call, &Some(own.clone()), &fourth.leg(), OutgoingDisposition::Observe, "handoff-again")
                            .await;
                        let public = (&caller, &new_agent);
                        passed_on(&at[0], &at_caller, &at_fourth, &at[1], public).await;
                        handoff_chain_support::published_once(&call, "handoff-again");
                        if passed == PassedOn::ToOneWhoAsks {
                            let side = fourth.leg().side;
                            let asker = room.fourth();
                            room.private_talk(&side, asker, (&mut third, room.agent(2)), "consult-one", Some(&at[1]))
                                .await;
                        }
                    } => {}
                    () = speaker(&fourth.client, handle, &new_agent, epoch) => unreachable!(),
                }
                return;
            }

            // The second private part, and the handoff that ends it.
            say(&agent[1], PRIVATE_AGAIN);
            say(&caller, SILENCE);
            say(&agent[2], THIRD_AGENT);
            let (handle, again) = consult(&call, &own, &mut third, "consult-two").await;
            tokio::select! {
                () = async {
                    consulting(&call, &own, "consult-two").await;
                    room.private_only(&at[1], &at[2], PRIVATE_AGAIN, "the second private part").await;
                    say(&agent[1], SILENCE);
                    floor
                        .hand_off_after(
                            &call,
                            &Some(own.clone()),
                            &third.leg(),
                            OutgoingDisposition::Observe,
                            "handoff-again",
                            Some(&again),
                        )
                        .await;
                    passed_on(&at[0], &at_caller, &at[2], &at[1], (&caller, &agent[2])).await;
                    handoff_chain_support::published_once(&call, "handoff-again");
                    if passed == PassedOn::OutOfTheSecondTalkToOneWhoAsks {
                        let (side, colleague) = (third.leg().side, (&mut fourth, room.fourth()));
                        // Agents 1, 2 and 3 have all talked in private before.
                        room.private_talk(&side, room.agent(2), colleague, "consult-three", Some(&at[1]))
                            .await;
                    }
                } => {}
                () = speaker(&third.client, handle, &agent[2], epoch) => unreachable!(),
            }
            for (who, heard) in [("the caller", &at_caller), ("agent 1", &at[0])] {
                for mark in [PRIVATE, PRIVATE_AGAIN] {
                    let late = of(heard, mark).len();
                    // Agent 2 says these words from before each request, when
                    // the call is still public.
                    eprintln!("{who} heard {late} packets of {mark:#x} before the private part");
                }
            }
        };
        tokio::select! {
            () = story => {}
            () = speaker(&second.client, two, &agent[1], epoch) => unreachable!(),
        }
        if passed == PassedOn::AndTakenBack {
            // Agent 2 still listens on the connection that had the call.
            let handle = second.prepare(&call, "prepared-second-again").await;
            tokio::select! {
                () = async {
                    let own = second.leg();
                    floor
                        .hand_off(&call, &fourth.side(), &own, OutgoingDisposition::Observe, "handoff-back")
                        .await;
                    let public = (&caller, &agent[1]);
                    passed_on(&at[0], &at_caller, &at[1], &at_fourth, public).await;
                    let asker = room.agent(1);
                    room.private_talk(&own.side, asker, (&mut third, room.agent(2)), "consult-one", Some(&at_fourth))
                        .await;
                } => {}
                () = speaker(&second.client, handle, &agent[1], epoch) => unreachable!(),
            }
        }
    };
    tokio::select! {
        () = talk => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent[0], epoch) => unreachable!(),
    }
    let _ = fourth.client.shutdown().await;
    let _ = third.client.shutdown().await;
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
/// The caller and the new agent talk, the agent who passed the call on listens
/// and agent 1 hears nobody, neither from that call nor from what was private.
async fn passed_on(
    at_first: &Arrivals,
    at_caller: &Arrivals,
    at_new: &Arrivals,
    at_old: &Arrivals,
    (caller, new): (&AtomicU8, &AtomicU8),
) {
    let handed = Instant::now();
    new.store(TAKEN, Ordering::Release);
    caller.store(FINAL, Ordering::Release);
    heard_after(at_caller, TAKEN, handed, "the caller with the new agent").await;
    heard_after(at_new, FINAL, handed, "the new agent with the caller").await;
    new.store(SILENCE, Ordering::Release);
    heard_after(at_old, FINAL, handed, "the old agent as an observer").await;
    let late = sound(at_first, handed + ON_THE_WIRE);
    assert_eq!(late, 0, "agent 1 kept listening");
    eprintln!("passed on: agent 1 heard {late}");
}
/// Everyone's words and ears while agent 2 has the call.
struct Room<'a> {
    call: &'a replace_support::Call,
    epoch: Instant,
    caller: &'a AtomicU8,
    agent: &'a [AtomicU8; 3],
    at: &'a [Arrivals; 3],
    at_caller: &'a Arrivals,
    at_fourth: &'a Arrivals,
    new_agent: &'a AtomicU8,
}
impl<'a> Room<'a> {
    fn agent(&self, index: usize) -> Voice<'a> {
        let (says, hears) = (&self.agent[index], &self.at[index]);
        Voice { says, hears }
    }
    fn fourth(&self) -> Voice<'a> {
        let (says, hears) = (self.new_agent, self.at_fourth);
        Voice { says, hears }
    }
    /// The asker talks to a colleague in private and comes back to the caller. The
    /// observer of the public call, if any, hears it again only then.
    async fn private_talk(
        &self,
        own: &Side,
        asker: Voice<'_>,
        (colleague, asked): (&mut Agent, Voice<'_>),
        operation: &str,
        observer: Option<&Arrivals>,
    ) {
        let say = |who: &AtomicU8, mark: u8| who.store(mark, Ordering::Release);
        say(self.caller, SILENCE);
        say(asker.says, PRIVATE);
        say(asked.says, THIRD_AGENT);
        let (handle, record) = consult(self.call, own, colleague, operation).await;
        tokio::select! {
            () = async {
                consulting(self.call, own, operation).await;
                self.private_only(asker.hears, asked.hears, PRIVATE, "the first private part").await;
                say(asker.says, SILENCE);
                say(asked.says, SILENCE);
                give_back(self.call, own, &record, &format!("return-{operation}")).await;
            } => {}
            () = speaker(&colleague.client, handle, asked.says, self.epoch) => unreachable!(),
        }
        let returned = Instant::now();
        say(asker.says, PUBLIC_AGAIN);
        say(self.caller, BACK);
        let what = "the caller after the return";
        heard_after(self.at_caller, PUBLIC_AGAIN, returned, what).await;
        heard_after(asker.hears, BACK, returned, "the asker after the return").await;
        if let Some(observer) = observer {
            say(asker.says, SILENCE);
            heard_after(observer, BACK, returned, "the observer after the return").await;
        }
        if !observer.is_some_and(|heard| Arc::ptr_eq(heard, &self.at[0])) {
            for (who, mark) in [("the asker", PUBLIC_AGAIN), ("the caller", BACK)] {
                let heard = of(&self.at[0], mark);
                let heard = heard.iter().filter(|at| **at > returned).count();
                assert_eq!(heard, 0, "agent 1 heard {who}");
            }
            assert_eq!(sound(&self.at[0], returned), 0, "agent 1 heard sound");
        }
        for mark in [PUBLIC_AGAIN, BACK] {
            assert!(
                of(asked.hears, mark).is_empty(),
                "the colleague kept listening"
            );
        }
    }
    /// Both sides of the private pair are heard, and nobody else hears a sound.
    async fn private_only(&self, asker: &Arrivals, asked: &Arrivals, asking: u8, what: &str) {
        let started = Instant::now() + ON_THE_WIRE;
        heard_after(asked, asking, started, what).await;
        heard_after(asker, THIRD_AGENT, started, what).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        for (who, heard) in [
            ("agent 1", &self.at[0]),
            ("the caller", self.at_caller),
            ("agent 2", &self.at[1]),
            ("agent 3", &self.at[2]),
            ("agent 4", self.at_fourth),
        ] {
            if !Arc::ptr_eq(heard, asker) && !Arc::ptr_eq(heard, asked) {
                let leaked = sound(heard, started);
                eprintln!("{what}: {who} heard {leaked}");
                assert_eq!(leaked, 0, "{what} reached {who}");
            }
        }
    }
}

macro_rules! cases {
    ($($test:ident: $taken:ident, $passed:ident;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $test() {
            whole_call(Taken::$taken, PassedOn::$passed).await;
        }
    )*};
}
// The hand-over that ends a private talk. Written out, not through `cases!`,
// because the validation index binds a test by its `fn` line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ask_return_ask_and_hand_over_after_a_direct_handoff() {
    whole_call(Taken::DirectlyAndAlone, PassedOn::OutOfTheSecondTalk).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ask_return_ask_and_hand_over_beside_an_observer() {
    whole_call(Taken::DirectlyBesideAnObserver, PassedOn::OutOfTheSecondTalk).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ask_return_ask_and_hand_over_after_a_consulted_handoff() {
    whole_call(Taken::AfterAsking, PassedOn::OutOfTheSecondTalk).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ask_return_ask_and_hand_over_after_the_consulting_agent_left() {
    whole_call(Taken::AfterAskingAndLeft, PassedOn::OutOfTheSecondTalk).await;
}
cases! {
    pass_on_after_a_consulted_handoff: AfterAsking, AtOnce;
    pass_on_after_the_consulting_agent_left: AfterAskingAndLeft, AtOnce;
    pass_on_after_a_private_talk: DirectlyAndAlone, AfterTheReturn;
    pass_on_after_a_private_talk_beside_an_observer: DirectlyBesideAnObserver, AfterTheReturn;
    pass_on_after_a_consulted_handoff_and_a_private_talk: AfterAsking, AfterTheReturn;
    a_former_private_guest_observes_again_after_a_later_private_talk: AfterAsking, ToOneWhoAsks;
    whoever_got_the_call_in_private_asks_too_after_a_direct_handoff: DirectlyAndAlone, OutOfTheSecondTalkToOneWhoAsks;
    whoever_got_the_call_in_private_asks_too_beside_an_observer: DirectlyBesideAnObserver, OutOfTheSecondTalkToOneWhoAsks;
    whoever_got_the_call_in_private_asks_too_after_a_consulted_handoff: AfterAsking, OutOfTheSecondTalkToOneWhoAsks;
    take_the_call_back_after_a_direct_handoff: DirectlyAndAlone, AndTakenBack;
    take_the_call_back_beside_an_observer: DirectlyBesideAnObserver, AndTakenBack;
    take_the_call_back_after_a_consulted_handoff: AfterAsking, AndTakenBack;
    take_the_call_back_after_the_consulting_agent_left: AfterAskingAndLeft, AndTakenBack;
}

/// The asked person may not listen, so no private part can start. The agent
/// learns that at once and stays in the public call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_that_cannot_start_ends_as_failed_with_a_reason() {
    logs();
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut deaf = floor
        .agent_who_may(&mut call, "deaf", 221, &["session.handoff"])
        .await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let (caller, agent) = (AtomicU8::new(BEFORE), AtomicU8::new(FIRST_AGENT));
    let (at_caller, at_agent) = (listen(&call.retained), listen(&call.old));
    let story = async {
        heard_at_least(&at_agent, BEFORE, 50, SOON, "agent 1 before it").await;
        heard_at_least(&at_caller, FIRST_AGENT, 50, SOON, "the caller before it").await;
        let asked = Instant::now();
        let _ = consult(&call, floor.first(), &mut deaf, "consult").await;
        let ended = outcome(&call, floor.first(), "consult", &["failed", "completed"]).await;
        eprintln!(
            "ended {} ms after the request: {ended}",
            asked.elapsed().as_millis()
        );
        assert_eq!(ended["state"], "failed", "{ended}");
        assert_eq!(ended["problem"]["code"], "forbidden", "{ended}");
        let after = Instant::now();
        heard_after(&at_agent, BEFORE, after, "agent 1 after the refusal").await;
        heard_after(
            &at_caller,
            FIRST_AGENT,
            after,
            "the caller after the refusal",
        )
        .await;
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = deaf.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// To whom the server says it gave the key tone that this connection sent.
async fn key_tone_reaches(
    (f, cid): (&Fixture, &str),
    client: &mut CanonicalClient,
    side: &Side,
    digit: &str,
) -> Result<Vec<String>, String> {
    let operation = &format!("tone-{digit}");
    let scope = replace_support::scope(cid, Some(&side.connection), Some(operation));
    let sent = client.send_native_dtmf(scope, digit, 100, "info").await;
    if let Err(error) = sent {
        return Err(format!("{error:?}"));
    }
    let mut may = Scope::collaboration(vec!["*".into()]);
    may.operations.push("dtmf.send".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let store = &f.server.store;
    let key = store.issue(&side.identity, may, until).unwrap();
    let mut own = replace_support::http_as(f, &key.token).await;
    let ends = ["completed", "failed", "cancelled", "unknown"];
    let who = (f, side.identity.as_str());
    let record =
        replace_support::wait_state(who, &mut own, cid, None, operation, &ends, SOON).await;
    if record["state"] != "completed" {
        return Err(record.to_string());
    }
    let mut reached: Vec<_> = record["result"]["recipients"]
        .as_array()
        .unwrap()
        .iter()
        .map(|one| one["connection_id"].as_str().unwrap().to_owned())
        .collect();
    reached.sort();
    Ok(reached)
}

/// The key tones that really arrived here, in order.
async fn key_tones_at(client: &mut CanonicalClient) -> String {
    let mut digits = String::new();
    let quiet = Duration::from_millis(500);
    while let Ok(Ok(frame)) = tokio::time::timeout(quiet, client.receive()).await {
        if frame.kind() == "dtmf.received" {
            digits += frame.original()["payload"]["digits"].as_str().unwrap();
        }
    }
    digits
}

/// The key tones that arrived here up to now, for somebody who stays in the
/// call. A read that is given up closes the device's connection
/// (`CanonicalClient::receive`), and the Session then ends a private talk
/// whose colleague is gone. So this asks a question of its own and reads up
/// to the answer.
async fn key_tones_so_far(client: &mut CanonicalClient, cid: &str, side: &Side) -> String {
    tokio::time::sleep(Duration::from_millis(500)).await;
    let scope = replace_support::scope(cid, Some(&side.connection), None);
    let question = json!({"operation_id": "tone-5"});
    let question = client
        .send_value("operation.get", question, scope)
        .await
        .unwrap();
    let mut digits = String::new();
    loop {
        let frame = client.receive().await.unwrap();
        if frame.scope(rvoip_uctp::v2::Scope::Reply) == Some(question.as_str()) {
            return digits;
        }
        if frame.kind() == "dtmf.received" {
            digits += frame.original()["payload"]["digits"].as_str().unwrap();
        }
    }
}

/// Key tones go where the sender's voice goes: to everybody in the public call
/// after the private talk that led to the handoff, and to the colleague alone
/// while a later private talk lasts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_tones_follow_the_call_after_a_consulted_handoff() {
    logs();
    let mut call = replace_support::call_with(&["dtmf.send", "dtmf.receive"]).await;
    let floor = Floor::new(&mut call).await;
    let may = [
        "stream.subscribe",
        "stream.unsubscribe",
        "session.handoff",
        "dtmf.send",
        "dtmf.receive",
    ];
    let mut second = floor.agent_who_may(&mut call, "second", 221, &may).await;
    let mut third = floor.agent_who_may(&mut call, "third", 222, &may).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let agent = [FIRST_AGENT, SECOND_AGENT, THIRD_AGENT].map(AtomicU8::new);
    let at_first = listen(&call.old);
    let at_second = listen(&second.client);
    let at_third = listen(&third.client);

    let first = floor.first().clone();
    let (handle, record) = consult(&call, &first, &mut second, "consult-first").await;
    let own = second.leg();
    tokio::select! {
        () = async {
            consulting(&call, &first, "consult-first").await;
            let outgoing = OutgoingDisposition::Observe;
            floor
                .hand_off_after(&call, FIRST, &own, outgoing, "handoff", Some(&record))
                .await;
            let handed = Instant::now();
            caller.store(BETWEEN, Ordering::Release);
            agent[1].store(SILENCE, Ordering::Release);
            heard_after(&at_second, BETWEEN, handed, "agent 2 in the public call").await;
            heard_after(&at_first, BETWEEN, handed, "the observer in the public call").await;
        } => {}
        () = speaker(&call.old, call.old_handle, &agent[0], epoch) => unreachable!(),
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent[1], epoch) => unreachable!(),
    }
    let own = own.side;
    let remote = Side {
        identity: call.f.peer.identity_id.clone(),
        participant: String::new(),
        connection: REMOTE.into(),
    };
    let expected = |all: &[&Side]| {
        let mut all: Vec<_> = all.iter().map(|side| side.connection.clone()).collect();
        all.sort();
        Ok::<_, String>(all)
    };
    macro_rules! tone {
        ($digit:literal, $client:expr, $side:expr) => {
            key_tone_reaches((&call.f, &call.cid), &mut $client, $side, $digit).await
        };
    }
    let public = expected(&[&remote, &first]);
    assert_eq!(tone!("1", second.client, &own), public);
    let from_the_caller = expected(&[&own, &first]);
    assert_eq!(tone!("2", call.retained, &remote), from_the_caller);
    let from_the_observer = tone!("3", call.old, &first);
    assert!(from_the_observer.is_err(), "an observer has nobody to call");

    // Agent 2 now asks agent 3 in private.
    let speaking = Instant::now();
    agent[1].store(PRIVATE, Ordering::Release);
    caller.store(SILENCE, Ordering::Release);
    let (handle_of_third, record) = {
        let quiet = speaker(&call.retained, call.retained_handle, &caller, epoch);
        tokio::select! {
            asked = consult(&call, &own, &mut third, "consult-again") => asked,
            () = quiet => unreachable!(),
            () = speaker(&second.client, handle, &agent[1], epoch) => unreachable!(),
        }
    };
    tokio::select! {
        () = async {
            consulting(&call, &own, "consult-again").await;
            heard_after(&at_third, PRIVATE, speaking, "agent 3 in private").await;
            heard_after(&at_second, THIRD_AGENT, speaking, "agent 2 in private").await;
        } => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent[1], epoch) => unreachable!(),
        () = speaker(&third.client, handle_of_third, &agent[2], epoch) => unreachable!(),
    }
    let guest = Side {
        connection: "consult-again-leg".into(),
        ..third.leg().side
    };
    assert_eq!(tone!("4", second.client, &own), expected(&[&guest]));
    assert_eq!(tone!("5", third.client, &guest), expected(&[&own]));
    // Whoever may still get it, neither of the two in private does. What
    // really arrived is counted at the end.
    let on_hold = format!("{:?}", tone!("6", call.retained, &remote));
    for private in [&own, &guest] {
        assert!(!on_hold.contains(&private.connection), "{on_hold}");
    }
    assert!(tone!("7", call.old, &first).is_err());
    let at_guest = key_tones_so_far(&mut third.client, &call.cid, &guest).await;
    assert_eq!(at_guest, "4", "agent 3");

    // Back in the public call.
    tokio::select! {
        () = give_back(&call, &own, &record, "return-again") => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent[1], epoch) => unreachable!(),
        () = speaker(&third.client, handle_of_third, &agent[2], epoch) => unreachable!(),
    }
    assert_eq!(tone!("8", second.client, &own), public);
    assert_eq!(key_tones_at(&mut second.client).await, "25", "agent 2");
    assert_eq!(key_tones_at(&mut call.retained).await, "18", "the caller");
    let observed = key_tones_at(&mut call.old).await.replace('6', "");
    assert_eq!(observed, "128", "the observer");

    let _ = third.client.shutdown().await;
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
