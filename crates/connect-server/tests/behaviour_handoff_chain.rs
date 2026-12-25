//! A caller goes from agent 1 to agent 2 to agent 3 on a real server. The test
//! counts the caller's packets that reach each earlier agent once a handoff has
//! taken effect. Audio of the first agent flows before every step.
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

/// What the caller says before, between and after the two handoffs. The mark
/// changes only after the server reported the step as completed, so a packet
/// with a later mark was sent when the step had long taken effect. The low
/// digit names the speaker and selects its RTP source, so it never changes.
const BEFORE: u8 = 0x31;
const BETWEEN: u8 = 0x41;
const AFTER: u8 = 0x51;
const AGENTS: [u8; 3] = [0x12, 0x23, 0x44];
const SOON: Duration = Duration::from_secs(5);
/// A packet that was already on its way when the route changed.
const ON_THE_WIRE: Duration = Duration::from_millis(200);

/// Everything but silence. Two mixed speakers carry neither of their marks.
fn sound(heard: &Arrivals, from: Instant) -> usize {
    let all = heard.lock().unwrap();
    all.iter()
        .filter(|a| a.0 > from && !matches!(a.1, 0xff | 0x7f | 0xfe | 0x7e))
        .count()
}
/// Packets from the caller to one earlier agent.
fn report(
    name: &str,
    heard: &Arrivals,
    asked: Instant,
    completed: Instant,
    new_speaker_heard: Instant,
    later: &[u8],
) -> usize {
    let all = heard.lock().unwrap();
    let caller = |a: &&(Instant, u8)| [BEFORE, BETWEEN, AFTER].contains(&a.1);
    let last = all.iter().filter(caller).map(|a| a.0).max();
    let since = |at: Instant| all.iter().filter(caller).filter(|a| a.0 > at).count();
    let after = all.iter().filter(|a| later.contains(&a.1)).count();
    let ms = |at: Instant| last.map(|l| l.saturating_duration_since(at).as_millis());
    eprintln!(
        "{name}: handoff took {} ms; caller packets after the request {}, after the new agent first heard the caller {} (last {:?} ms later), after completion {} (last {:?} ms later), sent after completion {after}",
        completed.duration_since(asked).as_millis(),
        since(asked), since(new_speaker_heard), ms(new_speaker_heard),
        since(completed), ms(completed),
    );
    // Mixed speakers carry no mark, so all sound counts here.
    for (what, from) in [
        ("the new agent first heard the caller", new_speaker_heard),
        ("completion", completed),
    ] {
        let sounds: Vec<_> = all
            .iter()
            .filter(|a| a.0 > from && !matches!(a.1, 0xff | 0x7f | 0xfe | 0x7e))
            .map(|a| a.0.duration_since(from).as_millis())
            .collect();
        eprintln!(
            "{name}: any sound after {what}: {} packets, last {:?} ms later",
            sounds.len(),
            sounds.last()
        );
    }
    after
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    /// What becomes of agent 1 and agent 2.
    outgoing: [OutgoingDisposition; 2],
    /// Time between the first handoff's completion and the second request.
    pause: Duration,
}

async fn chain(case: Case) {
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    let mut third = floor.agent(&mut call, "third", 222).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let at_caller = listen(&call.retained);
    let at = [
        listen(&call.old),
        listen(&second.client),
        listen(&third.client),
    ];
    let marks = AGENTS.map(AtomicU8::new);
    // Each prepared agent proves its audio while the first call goes on.
    let handles = tokio::select! {
        handles = async {
            let two = second.prepare(&call, "prepared-second").await;
            let three = third.prepare(&call, "prepared-third").await;
            (two, three)
        } => handles,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &marks[0], epoch) => unreachable!(),
    };
    let story = async {
        // The permission of agent 1 is open and its audio flows both ways.
        heard_at_least(&at[0], BEFORE, 50, SOON, "agent 1 before it").await;
        heard_at_least(&at_caller, AGENTS[0], 50, SOON, "the caller before it").await;
        for early in &at[1..] {
            assert!(
                of(early, BEFORE).is_empty(),
                "a prepared agent heard the caller"
            );
        }
        if case.pause.is_zero() {
            // Both completions fall in one second of the server's clock.
            let into = chrono::Utc::now().timestamp_subsec_millis();
            tokio::time::sleep(Duration::from_millis(u64::from(1_005 - into.min(1_000)))).await;
        }
        let asked = Instant::now();
        let started_at = chrono::Utc::now().timestamp_millis();
        let one = floor
            .hand_off(&call, FIRST, &second.leg(), case.outgoing[0], "handoff-one")
            .await;
        eprintln!(
            "handoff one requested at {started_at} and done at {} (server clock, ms)",
            chrono::Utc::now().timestamp_millis()
        );
        let done = Instant::now();
        caller.store(BETWEEN, Ordering::Release);
        if !case.pause.is_zero() {
            heard_at_least(&at[1], BETWEEN, 50, SOON, "agent 2 after the first handoff").await;
            tokio::time::sleep(case.pause).await;
        }
        let first_heard = first(&at[1], done);
        let again = Instant::now();
        let two = floor
            .hand_off(
                &call,
                &second.side(),
                &third.leg(),
                case.outgoing[1],
                "handoff-two",
            )
            .await;
        let finished = Instant::now();
        caller.store(AFTER, Ordering::Release);
        eprintln!("{}: handoffs created at {one:?} and {two:?}", case.name);
        heard_at_least(&at[2], AFTER, 100, SOON, "agent 3 after the second handoff").await;
        heard_at_least(&at_caller, AGENTS[2], 50, SOON, "the caller after it").await;
        tokio::time::sleep(Duration::from_secs(2)).await;

        let leaves = |i: usize| case.outgoing[i] == OutgoingDisposition::Leave;
        let mut wrong = Vec::new();
        let late = report(
            &format!("{} agent 1, first handoff", case.name),
            &at[0],
            asked,
            done,
            first_heard,
            &[BETWEEN, AFTER],
        );
        if leaves(0) && late > 0 {
            wrong.push(format!("agent 1 left and heard {late} later packets"));
        }
        if leaves(0) && sound(&at[0], done + ON_THE_WIRE) > 0 {
            wrong.push("agent 1 left and still heard sound".into());
        }
        let new_heard = first(&at[2], finished);
        let late = report(
            &format!("{} agent 1, second handoff", case.name),
            &at[0],
            again,
            finished,
            new_heard,
            &[AFTER],
        );
        eprintln!(
            "{} agent 1 heard {late} packets of the call with agent 3",
            case.name
        );
        let late = report(
            &format!("{} agent 2, second handoff", case.name),
            &at[1],
            again,
            finished,
            new_heard,
            &[AFTER],
        );
        if leaves(1) && late > 0 {
            wrong.push(format!("agent 2 left and heard {late} later packets"));
        }
        if leaves(1) && sound(&at[1], finished + ON_THE_WIRE) > 0 {
            wrong.push("agent 2 left and still heard sound".into());
        }
        for (i, name) in [(0, "agent 1"), (1, "agent 2")] {
            let spoke = of(&at_caller, AGENTS[i])
                .iter()
                .filter(|t| **t > finished + ON_THE_WIRE)
                .count();
            eprintln!(
                "{} the caller heard {name} {spoke} times after it",
                case.name
            );
            if spoke > 0 {
                wrong.push(format!("the caller still heard {name}: {spoke}"));
            }
        }
        assert!(wrong.is_empty(), "{}: {wrong:?}", case.name);
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &marks[0], epoch) => unreachable!(),
        () = speaker(&second.client, handles.0, &marks[1], epoch) => unreachable!(),
        () = speaker(&third.client, handles.1, &marks[2], epoch) => unreachable!(),
    }
    let _ = third.client.shutdown().await;
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
fn first(heard: &Arrivals, otherwise: Instant) -> Instant {
    let all = heard.lock().unwrap();
    all.iter()
        .find(|a| [BEFORE, BETWEEN, AFTER].contains(&a.1))
        .map_or(otherwise, |a| a.0)
}

macro_rules! cases {
    ($($test:ident: $a:ident, $b:ident, $pause:expr;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $test() {
            chain(Case {
                name: stringify!($test),
                outgoing: [OutgoingDisposition::$a, OutgoingDisposition::$b],
                pause: Duration::from_secs($pause),
            })
            .await;
        }
    )*};
}
cases! {
    agents_who_leave_hear_nothing_when_both_handoffs_share_a_second: Leave, Leave, 0;
    agents_who_leave_hear_nothing_when_the_handoffs_are_seconds_apart: Leave, Leave, 4;
    agents_who_observe_and_two_handoffs_in_one_second: Observe, Observe, 0;
    agents_who_observe_and_handoffs_seconds_apart: Observe, Observe, 4;
    an_observer_then_an_agent_who_leaves: Observe, Leave, 4;
}

/// How agent 2 got the call before asking agent 3 in private.
#[derive(Clone, Copy, PartialEq)]
enum Before {
    /// Agent 1 asked agent 2 in private first, then stayed as an observer.
    Asked,
    /// Agent 1 handed the call over directly and stayed as an observer.
    DirectObserve,
    /// Agent 1 handed the call over directly and left.
    DirectLeave,
}

/// Agent 2 takes the call and then speaks privately with agent 3. The caller is
/// silent in that part, so any sound at agent 1 or at the caller is private.
async fn private_part(before: Before) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    const SILENCE: u8 = 0xff;
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    let mut third = floor.agent(&mut call, "third", 222).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let agent = AGENTS.map(AtomicU8::new);
    let at_caller = listen(&call.retained);
    let at = [
        listen(&call.old),
        listen(&second.client),
        listen(&third.client),
    ];
    let talk = async {
        // Two people talking make the Session active.
        heard_at_least(&at[0], BEFORE, 50, SOON, "agent 1 before it").await;
        heard_at_least(&at_caller, AGENTS[0], 50, SOON, "the caller before it").await;
        let (two, record) = if before == Before::Asked {
            let (two, record) = consult(&call, floor.first(), &mut second, "consult-first").await;
            (two, Some(record))
        } else {
            (second.prepare(&call, "prepared-second").await, None)
        };
        let story = async {
            if record.is_some() {
                consulting(&call, floor.first(), "consult-first").await;
            }
            let outgoing = if before == Before::DirectLeave {
                OutgoingDisposition::Leave
            } else {
                OutgoingDisposition::Observe
            };
            floor
                .hand_off_after(
                    &call,
                    FIRST,
                    &second.leg(),
                    outgoing,
                    "handoff",
                    record.as_deref(),
                )
                .await;
            agent[0].store(SILENCE, Ordering::Release);
            if before != Before::DirectLeave {
                // The observer hears the public call, so its counter works.
                agent[1].store(SILENCE, Ordering::Release);
                caller.store(BETWEEN, Ordering::Release);
                heard_at_least(&at[0], BETWEEN, 50, SOON, "the observer in the public call").await;
                agent[1].store(AGENTS[1], Ordering::Release);
            }
            caller.store(SILENCE, Ordering::Release);
            let asking = second.leg().side;
            let (handle, _) = consult(&call, &asking, &mut third, "consult").await;
            let private = async {
                consulting(&call, &asking, "consult").await;
                let started = Instant::now() + ON_THE_WIRE;
                heard_at_least(&at[2], AGENTS[1], 100, SOON, "agent 3 in private").await;
                heard_at_least(&at[1], AGENTS[2], 100, SOON, "agent 2 in private").await;
                tokio::time::sleep(Duration::from_secs(2)).await;
                let leaked = [sound(&at[0], started), sound(&at_caller, started)];
                eprintln!(
                    "private part: agent 1 heard {}, the caller heard {}",
                    leaked[0], leaked[1]
                );
                assert_eq!(
                    leaked,
                    [0, 0],
                    "private speech reached agent 1 or the caller"
                );
            };
            tokio::select! {
                () = private => {}
                () = speaker(&third.client, handle, &agent[2], epoch) => unreachable!(),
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
    let _ = third.client.shutdown().await;
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_hears_nothing_of_a_later_private_consultation() {
    private_part(Before::Asked).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_who_took_over_directly_can_ask_in_private_beside_an_observer() {
    private_part(Before::DirectObserve).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_who_took_over_directly_can_ask_in_private() {
    private_part(Before::DirectLeave).await;
}

/// An agent gets the call directly on a device that waited for it. Renewing its
/// login must work as on any other device, or the call ends with the first
/// login.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_who_took_over_directly_renews_their_login_and_keeps_the_call() {
    const ANEW: u8 = 0x33;
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let agent = AtomicU8::new(AGENTS[1]);
    let first = AtomicU8::new(AGENTS[0]);
    let at_caller = listen(&call.retained);
    let at_second = listen(&second.client);
    let handle = tokio::select! {
        handle = second.prepare(&call, "prepared-second") => handle,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &first, epoch) => unreachable!(),
    };
    // Both sides change what they say, so only later sound counts.
    macro_rules! both_hear {
        ($from_caller:expr, $from_agent:expr, $when:literal) => {
            caller.store($from_caller, Ordering::Release);
            agent.store($from_agent, Ordering::Release);
            heard_at_least(
                &at_second,
                $from_caller,
                50,
                SOON,
                concat!("the agent ", $when),
            )
            .await;
            heard_at_least(
                &at_caller,
                $from_agent,
                50,
                SOON,
                concat!("the caller ", $when),
            )
            .await;
        };
    }
    let leg = second.leg();
    tokio::select! {
        () = async {
            floor.hand_off(&call, FIRST, &leg, OutgoingDisposition::Leave, "handoff").await;
            both_hear!(BETWEEN, AGENTS[1], "after the handoff");
        } => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &first, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent, epoch) => unreachable!(),
    }
    second.renew_login(&call).await.unwrap();
    tokio::select! {
        () = async {
            both_hear!(AFTER, ANEW, "after the new login");
        } => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent, epoch) => unreachable!(),
    }
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// Once the handoff is through, the agent's device is an ordinary one. The
/// agent can go on with the call on another device of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_direct_handoff_the_agent_changes_their_device() {
    const ANEW: u8 = 0x33;
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let agent = AtomicU8::new(AGENTS[1]);
    let first = AtomicU8::new(AGENTS[0]);
    let handle = tokio::select! {
        handle = second.prepare(&call, "prepared-second") => handle,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &first, epoch) => unreachable!(),
    };
    let leg = second.leg();
    tokio::select! {
        _ = floor.hand_off(&call, FIRST, &leg, OutgoingDisposition::Leave, "handoff") => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &first, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent, epoch) => unreachable!(),
    }
    let pair = [leg.side.connection.as_str(), REMOTE];
    let who = leg.side.identity.clone();
    let moved = tokio::select! {
        moved = change_device(&call, &who, 231, pair, "moves") => moved,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent, epoch) => unreachable!(),
    };
    let at_new = listen(&moved.device);
    let at_caller = listen(&call.retained);
    caller.store(AFTER, Ordering::Release);
    agent.store(ANEW, Ordering::Release);
    tokio::select! {
        () = async {
            heard_at_least(&at_new, AFTER, 50, SOON, "the agent on the new device").await;
            heard_at_least(&at_caller, ANEW, 50, SOON, "the caller from the new device").await;
        } => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&moved.device, moved.handle, &agent, epoch) => unreachable!(),
    }
    let _ = moved.device.shutdown().await;
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// A device that still waits for a handoff is isolated. Asking to go on with
/// the call on another device must not be a way out of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_that_still_waits_for_a_handoff_cannot_be_moved() {
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(BEFORE);
    let agent = AtomicU8::new(AGENTS[1]);
    let first = AtomicU8::new(AGENTS[0]);
    let handle = tokio::select! {
        handle = second.prepare(&call, "prepared-second") => handle,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &first, epoch) => unreachable!(),
    };
    let at_first = listen(&call.old);
    let at_caller = listen(&call.retained);
    let at_second = listen(&second.client);
    let leg = second.leg();
    let pair = [leg.side.connection.as_str(), REMOTE];
    let story = async {
        let ended = device_change_refused(&call, &leg.side.identity, 231, pair, "moves").await;
        assert_eq!(ended, "forbidden");
        // The call goes on, and the waiting device is as isolated as before.
        caller.store(BETWEEN, Ordering::Release);
        heard_at_least(&at_first, BETWEEN, 50, SOON, "the first agent").await;
        heard_at_least(&at_caller, AGENTS[0], 50, SOON, "the caller").await;
        ended
    };
    tokio::select! {
        _ = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &first, epoch) => unreachable!(),
        () = speaker(&second.client, handle, &agent, epoch) => unreachable!(),
    };
    for mark in [BEFORE, BETWEEN, AGENTS[0]] {
        assert_eq!(of(&at_second, mark).len(), 0, "the waiting device heard");
    }
    assert_eq!(of(&at_caller, AGENTS[1]).len(), 0, "the caller heard it");
    assert_eq!(
        of(&at_first, AGENTS[1]).len(),
        0,
        "the first agent heard it"
    );
    let _ = second.client.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
