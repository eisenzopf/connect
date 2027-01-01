//! What a handoff writes, from the prepared leg to the switch and its refusal.
//! The budgets are the journal paths (JRN) of docs/developer/validation/storage.html.
#![recursion_limit = "256"]
#![cfg(feature = "test-support")]
#![allow(clippy::unwrap_used, dead_code, unused_imports)]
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

#[path = "support/transaction_meter.rs"]
mod transaction_meter;
use transaction_meter::{Lookups, Meter};

/// The caller goes to a prepared agent, and the first agent leaves.
/// Each stage asks for each of the three connections, in three statements,
/// whether a private consultation holds it. A turn that finds an owner busy
/// starts its stage again. None of it is read while sound is switched: the
/// stages "physical_cut" and those after the sealing must stay absent here.
const CONSULTATION_LOOKUPS: [Lookups; 6] = [
    Lookups {
        stage: "reserve_original",
        each: OF_A_CONSULTATION,
        reads: 3,
        besides: 6,
        turns: 18,
    },
    Lookups {
        stage: "plan_scene",
        each: OF_A_CONSULTATION,
        reads: 3,
        besides: 0,
        turns: 18,
    },
    Lookups {
        stage: "pre_begin_scene",
        each: OF_A_CONSULTATION,
        reads: 3,
        besides: 0,
        turns: 9,
    },
    Lookups {
        stage: "capture_physical_facts",
        each: OF_A_CONSULTATION,
        reads: 3,
        besides: 0,
        turns: 9,
    },
    Lookups {
        stage: "begin_and_seal",
        each: OF_A_CONSULTATION,
        reads: 3,
        besides: 6,
        turns: 18,
    },
    Lookups {
        stage: "settle_completed",
        each: "SELECT n.participant_id,",
        reads: 1,
        besides: 0,
        turns: 1,
    },
];
/// Once for each connection looked at, with two statements more.
const OF_A_CONSULTATION: &str = "SELECT n.operation_record_id,";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_writes_its_decision_the_cut_and_one_result() {
    let mut meter = Meter::start().await;
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    meter.calibrate(&call.f.server.store);
    // A switch needs the sound of the people who are on the call.
    let epoch = Instant::now() + Duration::from_millis(20);
    let marks = [0x31, 0x12, 0x23].map(AtomicU8::new);
    let heard = [
        listen(&call.retained),
        listen(&call.old),
        listen(&second.client),
    ];
    let handle = tokio::select! {
        handle = meter.step(
            "TX-005/JRN-011 prepared connection",
            &[2, 1, 2],
            second.prepare(&call, "prepared-second"),
        ) => handle,
        () = speaker(&call.retained, call.retained_handle, &marks[0], epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &marks[1], epoch) => unreachable!(),
    };
    let to = second.leg();
    let story = async {
        heard_at_least(&heard[1], 0x31, 50, Duration::from_secs(5), "the call").await;
        meter
            .step(
                "TX-011 idle call with sound",
                &[],
                tokio::time::sleep(Duration::from_secs(2)),
            )
            .await;
        meter
            .step_beyond_plan(
                "TX-011/JRN-030 handoff to a prepared agent",
                &[1, 1, 2],
                &[1, 2, 2, 2, 2, 2, 2, 2],
                &CONSULTATION_LOOKUPS,
                floor.hand_off(&call, FIRST, &to, OutgoingDisposition::Leave, "handoff-one"),
            )
            .await;
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &marks[0], epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &marks[1], epoch) => unreachable!(),
        () = speaker(&second.client, handle, &marks[2], epoch) => unreachable!(),
    }
    // What the operation itself saves is addressed to its issuer alone.
    for (kind, actor, to) in delivered(&call.f) {
        if [17, 34, 40].contains(&kind) {
            assert_eq!(to, [actor], "subject {kind}");
        }
    }
}
/// The subject kind, the actor and the recipients of every saved fact.
fn delivered(f: &Fixture) -> Vec<(i64, i64, Vec<i64>)> {
    let journal = rusqlite::Connection::open(&f.config.database).unwrap();
    let mut facts = journal
        .prepare(
            "SELECT f.subject_kind, f.actor_k, coalesce(group_concat(d.recipient_k), '')
             FROM durable_journal_facts f LEFT JOIN durable_journal_deliveries d ON d.seq = f.seq
             GROUP BY f.seq ORDER BY f.seq",
        )
        .unwrap();
    let rows = facts.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)?)));
    rows.unwrap()
        .map(Result::unwrap)
        .map(|(kind, actor, to)| {
            let to = to.split(',').filter(|k| !k.is_empty());
            (kind, actor, to.map(|k| k.parse().unwrap()).collect())
        })
        .collect()
}

/// Whether an execution belongs to a private call is asked at most once in each
/// turn. The last is the test, which asks for the result now and then.
const PRIVATE_LOOKUPS: [Lookups; 3] = [
    Lookups {
        stage: "canonical_consultation",
        each: "SELECT session_id FROM private_execution_operations",
        reads: 1,
        besides: 0,
        turns: 16,
    },
    Lookups {
        stage: "native_control:original_future_poll",
        each: "SELECT session_id FROM private_execution_operations",
        reads: 1,
        besides: 1,
        turns: 8,
    },
    Lookups {
        stage: "signed_status_get",
        each: "SELECT started,runtime_epoch FROM issued_native_consultations",
        reads: 1,
        besides: 0,
        turns: 4,
    },
];

/// The agent asks a colleague in private, and takes the caller back. Each
/// switch of the sound is saved before, and its result after. The first append
/// of each step is the login that the test itself issues to ask for the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_consultation_and_its_return_are_saved_around_each_switch() {
    let mut meter = Meter::start().await;
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut second = floor.agent(&mut call, "second", 221).await;
    meter.calibrate(&call.f.server.store);
    let epoch = Instant::now() + Duration::from_millis(20);
    let marks = [0x31, 0x12, 0x23].map(AtomicU8::new);
    let heard = [listen(&call.retained), listen(&call.old)];
    let from = floor.first().clone();
    let story = async {
        heard_at_least(&heard[1], 0x31, 50, Duration::from_secs(5), "the call").await;
        meter.clear();
        let case = "TX-010/JRN-028+JRN-011 private consultation";
        let appends = [1, 2, 1, 2, 1, 2, 1, 2, 2, 2, 1, 2, 1];
        let asking = async {
            let asked = consult(&call, &from, &mut second, "ask").await;
            tokio::select! {
                () = consulting(&call, &from, "ask") => {}
                () = speaker(&second.client, asked.0, &marks[2], epoch) => unreachable!(),
            }
            asked
        };
        let (handle, record) = meter
            .step_beyond_plan(
                case,
                &[1, 1, 2, 2, 1, 2],
                &appends,
                &PRIVATE_LOOKUPS,
                asking,
            )
            .await;
        tokio::select! {
            () = meter.step_beyond_plan(
                "TX-010/JRN-029 return of the caller",
                &[1, 2],
                &[1, 2, 2, 2, 2, 2, 2],
                &[],
                give_back(&call, &from, &record, "take-back"),
            ) => {}
            () = speaker(&second.client, handle, &marks[2], epoch) => unreachable!(),
        }
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &marks[0], epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &marks[1], epoch) => unreachable!(),
    }
    call.f.server.shutdown().await.unwrap();
}

/// The caller's partner goes to another device of theirs while both talk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_another_device_saves_each_attempt_before_its_result() {
    let mut meter = Meter::start().await;
    let call = replace_support::call().await;
    let (device, endpoint) = replace_support::replacement_device(&call.f, 222);
    let (mut mover, key) = replace_support::controller(&call.f, true).await;
    let (_, elsewhere) = replace_support::replacement_device(&call.f, 223);
    let mut rights = Scope::collaboration(vec!["*".into()]);
    rights.operations.push("connection.replace".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let store = &call.f.server.store;
    let strange = store
        .issue(&call.f.peer.identity_id, rights, until)
        .unwrap();
    let mut stranger = replace_support::http_as(&call.f, &strange.token).await;
    meter.calibrate(store);
    let epoch = Instant::now() + Duration::from_millis(20);
    let marks = [0x31, 0x12].map(AtomicU8::new);
    let heard = listen(&call.old);
    let story = async {
        heard_at_least(&heard, 0x31, 50, Duration::from_secs(5), "the call").await;
        let revision = replace_support::topology_revision(&call).await;
        let command = replace_support::command(&call, "move", &endpoint, revision);
        meter.clear();
        let mut next = meter
            .step(
                // The old device is out after the move.
                "TX-009/JRN-066+JRN-027 move to another device",
                &[1, 1, 1, 1, 1, 1, 1, 1, 2, 2],
                async {
                    let (_, mut next) =
                        replace_support::prepare(&call.f, &mut mover, device, &command).await;
                    replace_support::confirm(&mut next, epoch).await;
                    replace_support::wait_state(
                        (&call.f, &call.f.client.identity_id),
                        &mut mover,
                        &call.cid,
                        Some("codec-target"),
                        "move",
                        &["completed"],
                        Duration::from_secs(20),
                    )
                    .await;
                    next
                },
            )
            .await;
        meter
            .step("TX-009 replay of a move", &[], async {
                mover.transition(command.clone()).await
            })
            .await
            .unwrap();
        let other = replace_support::command(&call, "move", &elsewhere, revision);
        let refused = meter
            .step(
                "TX-009 refusal of another device under this name",
                &[],
                async { mover.transition(other.clone()).await },
            )
            .await;
        assert!(refused.is_err(), "one name for two moves");
        let refused = meter
            .step("TX-009 refusal of somebody else's move", &[], async {
                stranger.transition(command.clone()).await
            })
            .await;
        assert!(refused.is_err(), "the other person moved this device");
        next.device.shutdown().await.unwrap();
        command
    };
    let command = tokio::select! {
        command = story => command,
        () = speaker(&call.retained, call.retained_handle, &marks[0], epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &marks[1], epoch) => unreachable!(),
    };
    // The same answer comes from the journal after a restart.
    let mut f = call.f;
    f.server.shutdown().await.unwrap();
    let mut config = f.config.clone();
    config.bind = f.client.endpoint;
    f.server = RunningCanonicalServer::start(config).await.unwrap();
    let mut mover = replace_support::http_as(&f, &key.token).await;
    meter
        .step(
            "TX-009 replay of a move after a restart",
            &[],
            mover.transition(command),
        )
        .await
        .unwrap();
    f.server.shutdown().await.unwrap();
}
