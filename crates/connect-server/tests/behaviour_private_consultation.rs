//! Two ordinary QUIC callers use a private consultation and a handoff on a real
//! server. Every claim is about audio that reached a listener.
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
        atomic::{AtomicU64, AtomicU8, Ordering},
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
#[cfg(feature = "test-support")]
#[path = "behaviour/hang_up_group.rs"]
mod hang_up_group;
#[cfg(feature = "test-support")]
#[path = "behaviour/private_readers.rs"]
mod private_readers;
#[path = "behaviour/private_support.rs"]
mod private_support;
#[cfg(feature = "test-support")]
#[path = "behaviour/private_switch_faults.rs"]
mod private_switch_faults;
#[cfg(feature = "test-support")]
#[path = "behaviour/private_ways_out.rs"]
mod private_ways_out;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;
use private_support::*;

const CALLER: u8 = 0x33;
const PUBLIC: u8 = 0x11;
const PRIVATE: u8 = 0x22;
const CONSULTED: u8 = 0x44;
const RETURNING: u8 = 0x2a;
const AGAIN: u8 = 0x55;
const SECOND: u8 = 0x66;
const TAKEN: u8 = 0x77;
const SOON: Duration = Duration::from_secs(5);

/// Keep one more person speaking while `work` runs.
async fn speaking<T>(
    (client, handle, mark): (&CanonicalClient, u16, u8),
    epoch: Instant,
    work: impl std::future::Future<Output = T>,
) -> T {
    let mark = AtomicU8::new(mark);
    tokio::select! {
        value = work => value,
        () = speaker(client, handle, &mark, epoch) => unreachable!(),
    }
}
fn silent(heard: &Arrivals, marks: &[u8], what: &str) {
    for mark in marks {
        assert_eq!(of(heard, *mark).len(), 0, "{what}: {mark:#x}");
    }
}
async fn heard_after(heard: &Arrivals, mark: u8, from: Instant, what: &str) {
    let until = from + SOON;
    while of(heard, mark).iter().filter(|at| **at > from).count() < 50 {
        assert!(Instant::now() < until, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_ordinary_callers_consult_return_and_hand_off_without_leaking_private_audio() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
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
            .consult(&call, &mut candidate, "consult-one", "consulted-one")
            .await;
        // The consultation completes once both have been heard, so the
        // consulted person speaks through its opening as well.
        speaking((&candidate, leg.handle, CONSULTED), epoch, async {
            desk.settled(&call, "consult-one").await;
            // Everything the agent says from here on is private.
            agent.store(PRIVATE, Ordering::Release);
            let opened = Instant::now();
            heard_at_least(&at_consulted, PRIVATE, 100, SOON, "the agent in private").await;
            heard_at_least(&at_agent, CONSULTED, 100, SOON, "the consulted person").await;
            silent(
                &at_caller,
                &[PRIVATE, CONSULTED],
                "the caller heard private audio",
            );
            silent(
                &at_consulted,
                &[CALLER],
                "the consulted person heard the caller",
            );
            let held = of(&at_agent, CALLER);
            // Packets already on the wire at the answer may still arrive.
            let late = held
                .iter()
                .filter(|at| **at > opened + Duration::from_millis(200))
                .count();
            assert_eq!(late, 0, "a held caller was heard");
            // The call is public again before the agent learns of it. All that
            // was said before the request is private for good; what is said
            // while it runs may be heard.
            agent.store(RETURNING, Ordering::Release);
            desk.give_back(&call, &leg, "return-one").await;
        })
        .await;
        agent.store(AGAIN, Ordering::Release);
        let returned = Instant::now();
        heard_at_least(&at_caller, AGAIN, 100, SOON, "the agent after the return").await;
        heard_after(&at_agent, CALLER, returned, "the caller after the return").await;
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

        let leg = desk
            .consult(&call, &mut candidate, "consult-two", "consulted-two")
            .await;
        speaking((&candidate, leg.handle, CONSULTED), epoch, async {
            desk.settled(&call, "consult-two").await;
            agent.store(SECOND, Ordering::Release);
            heard_at_least(&at_consulted, SECOND, 50, SOON, "the second consultation").await;
            silent(
                &at_caller,
                &[SECOND, CONSULTED],
                "the caller heard private audio",
            );
            desk.hand_off(&call, &leg, "handoff").await;
        })
        .await;
        let handed = Instant::now();
        speaking((&candidate, leg.handle, TAKEN), epoch, async {
            heard_at_least(&at_caller, TAKEN, 100, SOON, "the new speaker").await;
            heard_after(
                &at_consulted,
                CALLER,
                handed,
                "the caller at the new speaker",
            )
            .await;
        })
        .await;
        silent(&at_caller, &[PRIVATE, SECOND], "the old agent was heard");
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
