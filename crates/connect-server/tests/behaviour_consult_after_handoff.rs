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
            if passed != PassedOn::AtOnce {
                say(&caller, SILENCE);
                say(&agent[1], PRIVATE);
                let (handle, first) = consult(&call, &own, &mut third, "consult-one").await;
                tokio::select! {
                    () = async {
                        consulting(&call, &own, "consult-one").await;
                        private_only(&at, &at_caller, PRIVATE, "the first private part").await;
                        say(&agent[1], SILENCE);
                        say(&agent[2], SILENCE);
                        give_back(&call, &own, &first, "return-one").await;
                    } => {}
                    () = speaker(&third.client, handle, &agent[2], epoch) => unreachable!(),
                }
                let returned = Instant::now();
                say(&agent[1], PUBLIC_AGAIN);
                say(&caller, BACK);
                heard_after(
                    &at_caller,
                    PUBLIC_AGAIN,
                    returned,
                    "the caller after the return",
                )
                .await;
                heard_after(&at[1], BACK, returned, "agent 2 after the return").await;
                if observed {
                    say(&agent[1], SILENCE);
                    heard_after(&at[0], BACK, returned, "the observer after the return").await;
                } else {
                    assert_eq!(sound(&at[0], returned), 0, "agent 1 left and heard sound");
                }
                for mark in [PUBLIC_AGAIN, BACK] {
                    assert!(of(&at[2], mark).is_empty(), "agent 3 kept listening");
                }
            }

            if passed != PassedOn::OutOfTheSecondTalk {
                say(&agent[1], SILENCE);
                let handle = fourth.prepare(&call, "prepared-fourth").await;
                tokio::select! {
                    () = async {
                        floor
                            .hand_off(&call, &Some(own.clone()), &fourth.leg(), OutgoingDisposition::Observe, "handoff-again")
                            .await;
                        let public = (&caller, &new_agent);
                        passed_on(&at, &at_caller, &at_fourth, public).await;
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
                    private_only(&at, &at_caller, PRIVATE_AGAIN, "the second private part").await;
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
                    passed_on(&at, &at_caller, &at[2], (&caller, &agent[2])).await;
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
/// The caller and the new agent talk, agent 2 listens and agent 1 hears nobody,
/// neither from that call nor from what was private.
async fn passed_on(
    at: &[Arrivals; 3],
    at_caller: &Arrivals,
    at_new: &Arrivals,
    (caller, new): (&AtomicU8, &AtomicU8),
) {
    let handed = Instant::now();
    new.store(TAKEN, Ordering::Release);
    caller.store(FINAL, Ordering::Release);
    heard_after(at_caller, TAKEN, handed, "the caller with the new agent").await;
    heard_after(at_new, FINAL, handed, "the new agent with the caller").await;
    new.store(SILENCE, Ordering::Release);
    heard_after(&at[1], FINAL, handed, "agent 2 as an observer").await;
    let late = sound(&at[0], handed + ON_THE_WIRE);
    assert_eq!(late, 0, "agent 1 kept listening");
    eprintln!("passed on: agent 1 heard {late}");
}
/// Both sides of the private pair are heard, and nobody else hears a sound.
async fn private_only(at: &[Arrivals; 3], at_caller: &Arrivals, asking: u8, what: &str) {
    let started = Instant::now() + ON_THE_WIRE;
    heard_after(&at[2], asking, started, what).await;
    heard_after(&at[1], THIRD_AGENT, started, what).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let leaked = [sound(&at[0], started), sound(at_caller, started)];
    eprintln!(
        "{what}: agent 1 heard {}, the caller heard {}",
        leaked[0], leaked[1]
    );
    assert_eq!(leaked, [0, 0], "{what} reached agent 1 or the caller");
}

macro_rules! cases {
    ($($test:ident: $taken:ident, $passed:ident;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $test() {
            whole_call(Taken::$taken, PassedOn::$passed).await;
        }
    )*};
}
cases! {
    ask_return_ask_and_hand_over_after_a_direct_handoff: DirectlyAndAlone, OutOfTheSecondTalk;
    ask_return_ask_and_hand_over_beside_an_observer: DirectlyBesideAnObserver, OutOfTheSecondTalk;
    ask_return_ask_and_hand_over_after_a_consulted_handoff: AfterAsking, OutOfTheSecondTalk;
    ask_return_ask_and_hand_over_after_the_consulting_agent_left: AfterAskingAndLeft, OutOfTheSecondTalk;
    pass_on_after_a_consulted_handoff: AfterAsking, AtOnce;
    pass_on_after_the_consulting_agent_left: AfterAskingAndLeft, AtOnce;
    pass_on_after_a_private_talk: DirectlyAndAlone, AfterTheReturn;
    pass_on_after_a_private_talk_beside_an_observer: DirectlyBesideAnObserver, AfterTheReturn;
    pass_on_after_a_consulted_handoff_and_a_private_talk: AfterAsking, AfterTheReturn;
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
