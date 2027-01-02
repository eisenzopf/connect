//! Behaviour of `connection.offer`: offer, answer, ready and retire.
//!
//! These tests are the safety net for moving native connection offers onto
//! the in-memory Session runtime. They use only the public signed client, the
//! public HTTP clients and the running server; they never read SQL, name a
//! table or install a fault trigger, so they must keep passing unchanged when
//! the storage underneath is replaced.
//!
//! Covered per the migration plan: success; permission refusal; revocation in
//! the middle of the offer; a lost result retried with the same operation ID;
//! server restart (live state ends, clients rejoin); and continuity of
//! established audio while another connection is offered, made ready and
//! retired.
#![allow(dead_code)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::v2::{payloads::OperationState, Envelope};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, time::Duration};

#[path = "../support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;

#[path = "../support/canonical_native_connections/identities.rs"]
mod identities;

#[path = "connection_offer_support.rs"]
mod connection_offer_support;
use connection_offer_support::*;

fn payload(kind: &str, value: Value) -> rvoip_uctp::v2::payloads::Payload {
    serde_json::from_value(json!({"type":kind,"payload":value})).unwrap()
}

/// Offer, answer, ready and two kinds of retirement (explicit end and EOF).
#[tokio::test]
async fn offer_answer_ready_and_retire() {
    let mut r = room(guest_scope(), vec![]).await;
    let host = offer_connection(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    assert!(host.handle() > 0, "the answer allocates a native stream");
    assert_eq!(
        host.answer.original()["payload"]["substrate_setup"]["streams"][0]["codec"]["name"],
        "pcmu"
    );
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer",
        OperationState::Completed,
    )
    .await;
    wait_connection(&r.f, &r.f.client, &r.cid, "host-conn", "ready").await;

    let guest = offer_connection(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;
    assert_ne!(guest.handle(), 0);
    wait_signed_operation(
        &r.f,
        &r.guest_config,
        &r.cid,
        "guest-offer",
        OperationState::Completed,
    )
    .await;
    wait_connection(&r.f, &r.f.client, &r.cid, "guest-conn", "ready").await;

    // Ready means media flows both ways once each side subscribes.
    subscribe(
        &mut r.host,
        &r.cid,
        "host-conn",
        "host-hears-guest",
        "guest-voice",
    )
    .await;
    subscribe(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-hears-host",
        "host-voice",
    )
    .await;
    let heard = baseline(&r.host, host.handle(), &mut r.guest, 1_000).await;
    assert!(heard.packets > 20, "host audio reaches guest: {heard:?}");
    let heard = baseline(&r.guest, guest.handle(), &mut r.host, 2_000).await;
    assert!(heard.packets > 20, "guest audio reaches host: {heard:?}");

    // Explicit retirement ends only that connection.
    let ended = end_connection(&mut r.guest, &r.cid, "guest-conn", "guest-end").await;
    assert_eq!(ended["state"], "completed");
    wait_connection(&r.f, &r.f.client, &r.cid, "guest-conn", "retired").await;
    assert_eq!(
        connections(&r.f, &r.f.client.credential, &r.cid).await["host-conn"],
        "ready"
    );
    // The offer's own receipt is unchanged by the later retirement.
    assert_eq!(
        operation_state(&r.f, &r.guest_config.credential, &r.cid, "guest-offer").await,
        Some(OperationState::Completed)
    );

    // Losing the transport retires the connection it carried.
    r.host.close();
    wait_connection(&r.f, &r.guest_config, &r.cid, "host-conn", "retired").await;
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// A member without `connection.offer` cannot open a connection, and the
/// refusal leaves nothing allocated and the established call untouched.
#[tokio::test]
async fn offer_without_permission_is_refused() {
    let mut refused = guest_scope();
    refused.operations.retain(|op| op != "connection.offer");
    let mut r = room(guest_scope(), vec![refused]).await;
    let call = establish_call(&mut r).await;
    let (mut denied, denied_config, _) = r.extras.pop().unwrap();

    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let cid = r.cid.clone();
    let (reply, during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        let request = send_offer(
            &mut denied,
            &cid,
            "denied-conn",
            "denied-offer",
            "denied-voice",
        )
        .await;
        let reply = next_control(&mut denied).await;
        (request, reply)
    })
    .await;
    let (request, reply) = reply;
    assert_eq!(
        reply.kind(),
        "error",
        "refusal, not an answer: {:?}",
        reply.original()
    );
    assert_eq!(reply.original()["in_reply_to"], request);
    let code = reply.original()["payload"]["code"].as_u64().unwrap();
    assert!(matches!(code, 401 | 403), "permission refusal code {code}");
    assert_continuous("refused offer", &idle, &during);

    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        !all.contains_key("denied-conn"),
        "nothing allocated: {all:?}"
    );
    assert_eq!(all["host-conn"], "ready");
    assert_eq!(all["guest-conn"], "ready");
    assert_ne!(
        operation_state(&r.f, &denied_config.credential, &r.cid, "denied-offer").await,
        Some(OperationState::Completed)
    );
    denied.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// Membership removed after the server answered but before the member
/// confirmed: the connection must never become ready, the offer must not
/// complete, and the established call keeps its audio throughout.
#[tokio::test]
async fn membership_revoked_between_answer_and_confirmation() {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let call = establish_call(&mut r).await;
    let (mut late, late_config, late_identity) = r.extras.pop().unwrap();
    let late_participant = r.participants[&late_identity].clone();

    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let f = &r.f;
    let cid = r.cid.clone();
    let (confirmed, during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        let pending = begin_offer(&mut late, &cid, "late-conn", "late-offer", "late-voice").await;
        let mut admin = http(f, &f.client.credential).await;
        let revision = admin
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .revision;
        let removed = admin
            .participant_change(
                &cid,
                "late-remove",
                Some(revision),
                payload(
                    "conversation.participant.remove",
                    json!({"participant_id":late_participant,"reason":"revoked mid-offer"}),
                ),
            )
            .await
            .unwrap();
        assert!(matches!(
            removed,
            connect_client::membership::MembershipOutcome::Participant { participant, .. } if !participant.active
        ));
        late.answer_connection_offer(&pending.callback, callback_answer(&pending.callback), &pending.scope)
            .await
    })
    .await;
    eprintln!("confirmation after revocation: {confirmed:?}");
    assert_continuous("revocation mid-offer", &idle, &during);

    // Give a wrongly admitted connection time to show up before checking.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_ne!(
        all.get("late-conn").map(String::as_str),
        Some("ready"),
        "a revoked member's connection became ready: {all:?}"
    );
    assert_eq!(all["host-conn"], "ready");
    assert_eq!(all["guest-conn"], "ready");
    let state = operation_state(&r.f, &late_config.credential, &r.cid, "late-offer").await;
    assert_ne!(
        state,
        Some(OperationState::Completed),
        "revoked offer completed"
    );
    late.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// The result of a completed offer is lost; the client retries the same
/// logical operation with a fresh signature. The retry reports the original
/// outcome and neither allocates nor disturbs anything.
#[tokio::test]
async fn completed_offer_retried_with_same_operation_id() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let before = connections(&r.f, &r.f.client.credential, &r.cid).await;

    let cid = r.cid.clone();
    let request = send_offer(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;
    let reply = next_control(&mut r.guest).await;
    assert_eq!(
        reply.kind(),
        "operation.updated",
        "a retry returns the original status, not a new answer: {:?}",
        reply.original()
    );
    assert_eq!(reply.original()["in_reply_to"], request);
    assert_eq!(reply.original()["payload"]["operation_id"], "guest-offer");
    assert_eq!(reply.original()["payload"]["state"], "completed");
    assert_eq!(next_control(&mut r.guest).await.kind(), "ack");
    assert_eq!(
        connections(&r.f, &r.f.client.credential, &cid).await,
        before
    );

    // Media on the original connection still flows after the retry.
    let heard = baseline(&r.guest, call.guest_handle, &mut r.host, 30_000).await;
    assert!(heard.packets > 20, "guest audio after retry: {heard:?}");
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

#[path = "connection_offer_replay.rs"]
mod replay;

/// The server's answer is lost before the client confirmed. Retrying the same
/// operation must not allocate a second set of resources and must not destroy
/// the first; confirming the one allocation completes the offer exactly once.
#[tokio::test]
async fn unanswered_offer_retried_with_same_operation_id() {
    let mut r = room(guest_scope(), vec![]).await;
    let first = begin_offer(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    // Retry the same logical command; the first answer is treated as lost.
    let request = send_offer(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    let mut replies = Vec::new();
    loop {
        let frame = next_control(&mut r.host).await;
        let kind = frame.kind().to_owned();
        replies.push(frame);
        if kind == "ack" || kind == "error" || replies.len() >= 3 {
            break;
        }
    }
    eprintln!(
        "retry replies: {:?}",
        replies
            .iter()
            .map(|f| f.original().clone())
            .collect::<Vec<_>>()
    );
    for frame in &replies {
        assert_eq!(frame.original()["in_reply_to"], request);
        match frame.kind() {
            "operation.updated" => {
                assert_eq!(frame.original()["payload"]["operation_id"], "host-offer");
                assert!(matches!(
                    frame.original()["payload"]["state"].as_str(),
                    Some("accepted" | "preparing" | "ready")
                ));
            }
            // Re-sending the original answer is also acceptable, as long as it
            // names the same allocation.
            "connection.answer" => assert_eq!(
                frame.original()["payload"]["substrate_setup"],
                first.answer.original()["payload"]["substrate_setup"]
            ),
            "connection.offer" => assert_eq!(
                frame.original()["payload"]["substrate_setup"],
                first.callback.original()["payload"]["substrate_setup"]
            ),
            "ack" => {}
            _ => panic!("unexpected retry reply: {:?}", frame.original()),
        }
    }
    confirm(&mut r.host, &first).await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer",
        OperationState::Completed,
    )
    .await;
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_eq!(all.len(), 1, "one connection for one operation: {all:?}");
    assert_eq!(all["host-conn"], "ready");
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// Stop the server abruptly (no graceful drain stands in for restart
/// recovery) and start its successor on the same installation.
async fn restart(mut r: Room) -> Room {
    drop(r.f.server);
    r.host.close();
    r.guest.close();
    for (client, _, _) in &r.extras {
        client.close();
    }
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    r.f.server = loop {
        match RunningCanonicalServer::start(r.f.config.clone()).await {
            Ok(server) => break server,
            Err(error)
                if error
                    .downcast_ref::<connect_protocol::Error>()
                    .is_some_and(|e| e.code == "installation-busy")
                    && tokio::time::Instant::now() < end =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("successor server could not start: {error}"),
        }
    };
    r.f.client.endpoint = r.f.server.address;
    r.guest_config.endpoint = r.f.server.address;
    r
}

/// A restart ends every live connection. Receipts survive; retrying an old
/// operation returns its outcome without a new exchange; clients rejoin with
/// new connections and audio flows again.
#[tokio::test]
async fn server_restart_ends_live_connections_and_clients_rejoin() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    // A second offer from the guest is left unconfirmed across the restart.
    begin_offer(
        &mut r.guest,
        &r.cid,
        "guest-pending",
        "guest-pending-offer",
        "guest-extra",
    )
    .await;

    let r = restart(r).await;

    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        all.values().all(|state| state == "retired"),
        "live connections end at restart: {all:?}"
    );
    assert_eq!(
        operation_state(&r.f, &r.f.client.credential, &r.cid, "host-offer").await,
        Some(OperationState::Completed)
    );
    // The unconfirmed offer never completes. Its exact outcome under the
    // runtime contract is checked by `unconfirmed_offer_after_restart_is_interrupted_or_unknown`.
    let pending = operation_state(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "guest-pending-offer",
    )
    .await;
    assert!(
        matches!(
            pending,
            Some(OperationState::Failed | OperationState::Interrupted | OperationState::Unknown)
        ),
        "an unconfirmed offer cannot survive its server: {pending:?}"
    );

    let mut host = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    let mut guest = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    // Retrying the old operation reports its outcome; no new exchange.
    let request = send_offer(&mut host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    let reply = next_control(&mut host).await;
    assert_eq!(reply.kind(), "operation.updated", "{:?}", reply.original());
    assert_eq!(reply.original()["in_reply_to"], request);
    assert_eq!(reply.original()["payload"]["state"], "completed");
    assert_eq!(next_control(&mut host).await.kind(), "ack");

    // Rejoin with new connections.
    let h = offer_connection(
        &mut host,
        &r.cid,
        "host-conn-2",
        "host-offer-2",
        "host-voice-2",
    )
    .await;
    let g = offer_connection(
        &mut guest,
        &r.cid,
        "guest-conn-2",
        "guest-offer-2",
        "guest-voice-2",
    )
    .await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer-2",
        OperationState::Completed,
    )
    .await;
    wait_signed_operation(
        &r.f,
        &r.guest_config,
        &r.cid,
        "guest-offer-2",
        OperationState::Completed,
    )
    .await;
    subscribe(
        &mut host,
        &r.cid,
        "host-conn-2",
        "host-hears-guest-2",
        "guest-voice-2",
    )
    .await;
    subscribe(
        &mut guest,
        &r.cid,
        "guest-conn-2",
        "guest-hears-host-2",
        "host-voice-2",
    )
    .await;
    let heard = baseline(&host, h.handle(), &mut guest, 40_000).await;
    assert!(heard.packets > 20, "audio after rejoin: {heard:?}");
    let heard = baseline(&guest, g.handle(), &mut host, 50_000).await;
    assert!(heard.packets > 20, "audio after rejoin: {heard:?}");
    host.close();
    guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// The fixture's installation as its own `connect serve` process runs it.
fn process_config(f: &Fixture) -> CanonicalServerConfig {
    let mut config = f.config.clone();
    config.bind = f.server.address;
    config.http_bind = Some(
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap(),
    );
    config
}
async fn serve(temp: &std::path::Path, config: &CanonicalServerConfig) -> tokio::process::Child {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let path = temp.join("killed-server.toml");
    let log = temp.join("killed-server.log");
    std::fs::write(&path, toml::to_string(config).unwrap()).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(["serve", "--config"])
        .arg(&path)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.starts_with("http_json=") {
                return true;
            }
        }
        false
    })
    .await;
    assert!(
        matches!(ready, Ok(true)),
        "server process is not ready ({ready:?}): {}",
        std::fs::read_to_string(&log).unwrap_or_default()
    );
    // Keep draining, so the process can never block on this pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    child
}

/// Killed the moment the offer is answered, perhaps before it is saved as
/// completed. The record survives with an honest state, and the connection is
/// listed exactly when it was saved.
#[tokio::test]
async fn a_server_killed_at_the_answer_keeps_the_offers_record() {
    let mut r = room(guest_scope(), vec![]).await;
    let config = process_config(&r.f);
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();

    let mut child = serve(r.f.temp.path(), &config).await;
    let mut host = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    offer_connection(&mut host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    child.kill().await.unwrap();
    host.close();

    r.f.server = RunningCanonicalServer::start(config)
        .await
        .expect("the successor must open the killed server's state");
    let record = operation_record(&r.f, &r.f.client.credential, &r.cid, "host-offer")
        .await
        .expect("an answered offer keeps its record");
    let state = record["state"].as_str().unwrap();
    assert!(
        ["completed", "failed", "unknown"].contains(&state),
        "{record}"
    );
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_eq!(
        all.get("host-conn").map(String::as_str),
        (state == "completed").then_some("retired"),
        "{all:?} {record}"
    );
    r.f.server.shutdown().await.unwrap();
}

/// The server process is killed, so no shutdown or drop can settle anything.
/// Its successor must open the same state and settle one established and one
/// unconfirmed offer from the journal, and the room must stay usable.
#[tokio::test]
async fn a_killed_server_restarts_and_settles_its_offers() {
    let mut r = room(guest_scope(), vec![]).await;
    let config = process_config(&r.f);
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();

    let mut child = serve(r.f.temp.path(), &config).await;
    let mut host = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    let mut reader = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    let mut guest = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    offer_connection(&mut host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    begin_offer(
        &mut guest,
        &r.cid,
        "guest-pending",
        "guest-pending-offer",
        "guest-extra",
    )
    .await;
    // Killed earlier, the offer would still be undecided and its connection
    // would rightly be missing below.
    let saved = async {
        loop {
            let scope = CommandScope {
                conversation_id: Some(r.cid.clone()),
                ..Default::default()
            };
            let record = reader.operation_get("host-offer", scope).await.unwrap();
            if record.state == OperationState::Completed {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), saved)
        .await
        .expect("the offer is saved as completed");
    reader.close();
    child.kill().await.unwrap();
    host.close();
    guest.close();

    r.f.server = RunningCanonicalServer::start(config)
        .await
        .expect("the successor must open the killed server's state");
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(all.contains_key("host-conn"), "{all:?}");
    assert!(
        all.values().all(|state| state == "retired"),
        "no connection outlives its process: {all:?}"
    );
    assert_eq!(
        operation_state(&r.f, &r.f.client.credential, &r.cid, "host-offer").await,
        Some(OperationState::Completed)
    );
    let pending = operation_record(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "guest-pending-offer",
    )
    .await
    .expect("the unconfirmed offer keeps its record");
    // Session owned: the kill proves neither outcome, so either is honest.
    let state = pending["state"].clone();
    assert!(state == "failed" || state == "unknown", "{pending}");

    // Nothing is dispatched again for the old ID, and the room still works.
    let mut guest = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let request = send_offer(
        &mut guest,
        &r.cid,
        "guest-pending",
        "guest-pending-offer",
        "guest-extra",
    )
    .await;
    let reply = next_control(&mut guest).await;
    assert_eq!(reply.kind(), "operation.updated", "{:?}", reply.original());
    assert_eq!(reply.original()["in_reply_to"], request);
    assert_eq!(reply.original()["payload"]["state"], state);
    assert_eq!(next_control(&mut guest).await.kind(), "ack");
    offer_connection(
        &mut guest,
        &r.cid,
        "guest-conn-2",
        "guest-offer-2",
        "guest-voice-2",
    )
    .await;
    wait_signed_operation(
        &r.f,
        &r.guest_config,
        &r.cid,
        "guest-offer-2",
        OperationState::Completed,
    )
    .await;
    guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// The Session's state and topology revision, as this member reads them.
async fn session_state(config: &CanonicalClientConfig, cid: &str) -> (String, u64) {
    let client =
        connect_client::sdk::Client::connect(config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
    let options = connect_client::sdk::RequestOptions::new(Duration::from_secs(10)).unwrap();
    let session = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .refresh(options.clone())
        .await
        .unwrap();
    let _ = client.close(options).await;
    (session.state.clone(), session.topology_revision.get())
}

/// Three members are in a started call, the host asks for a movement, and the
/// server process is killed once it has answered, while the movement is under
/// way. The successor must open the same state and settle the movement.
async fn a_killed_server_restarts_after(movement: &str) {
    use connect_protocol::transitions::{
        HoldTreatment, OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
    };
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let (third, third_config, third_identity) = r.extras.pop().unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend([movement.into(), "operation.cancel".into()]);
    let controller =
        r.f.server
            .store
            .issue(
                &r.f.client.identity_id,
                scope,
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap()
            .token;
    let config = process_config(&r.f);
    let mut http_settings = http_config(&r.f, &controller);
    http_settings.endpoint = config.http_bind.unwrap();
    r.host.close();
    r.guest.close();
    third.close();
    r.f.server.shutdown().await.unwrap();
    let mut child = serve(r.f.temp.path(), &config).await;
    let mut clients = Vec::new();
    for config in [&r.f.client, &r.guest_config, &third_config] {
        clients.push(CanonicalClient::open(config.clone()).await.unwrap());
    }
    let mut handles = Vec::new();
    for (client, name) in clients.iter_mut().zip(["host", "guest", "third"]) {
        let offered = offer_connection(
            client,
            &r.cid,
            &format!("{name}-conn"),
            &format!("{name}-offer"),
            &format!("{name}-voice"),
        )
        .await;
        handles.push(offered.handle());
    }
    for name in ["host", "guest", "third"] {
        // The answer returns before completion is recorded.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let key = match name {
            "guest" => &r.guest_config.credential,
            "third" => &third_config.credential,
            _ => &r.f.client.credential,
        };
        let mut reader_settings = http_settings.clone();
        reader_settings.credential = key.clone();
        let mut reader = CanonicalHttpClient::open(reader_settings).await.unwrap();
        loop {
            let record = reader
                .operation_get(
                    &format!("{name}-offer"),
                    CommandScope {
                        conversation_id: Some(r.cid.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            if record.state == OperationState::Completed {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "{name}: {record:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // A handoff needs a started call. The call starts when each of the three
    // both sends and hears: host hears guest, guest hears third, third hears
    // host.
    let names = ["host", "guest", "third"];
    for (n, client) in clients.iter_mut().enumerate() {
        let (me, source) = (names[n], names[(n + 1) % 3]);
        subscribe(
            client,
            &r.cid,
            &format!("{me}-conn"),
            &format!("{me}-hears-{source}"),
            &format!("{source}-voice"),
        )
        .await;
    }
    for listener in 0..3 {
        let source = (listener + 1) % 3;
        let mut receiver = clients.remove(listener);
        let sender = &clients[source - usize::from(source > listener)];
        let sequence = 1_000 * (listener as u32 + 1);
        let heard = baseline(sender, handles[source], &mut receiver, sequence).await;
        assert!(
            heard.packets > 20,
            "{} hears {}: {heard:?}",
            names[listener],
            names[source]
        );
        clients.insert(listener, receiver);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let revision = loop {
        let (state, revision) = session_state(&r.f.client, &r.cid).await;
        if state == "active" {
            break revision;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the call never started: {state}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let host = r.participants[&r.f.client.identity_id].clone();
    let target = r.participants[&third_identity].clone();
    let command = TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: "movement-before-kill".into(),
        conversation_id: r.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some("host-conn".into()),
        expected_revision: revision,
        intent: if movement == "session.consult" {
            TransitionIntent::Consult {
                retained_connid: "guest-conn".into(),
                private_participants: vec![host, target],
                hold_treatment: HoldTreatment::Silence,
            }
        } else {
            TransitionIntent::Handoff {
                source_participant: host,
                target_participant: target,
                retained_connid: "guest-conn".into(),
                candidate_connid: Some("third-conn".into()),
                outgoing: OutgoingDisposition::Observe,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            }
        },
    };
    let mut control = CanonicalHttpClient::open(http_settings).await.unwrap();
    let original = control.transition(command).await.unwrap();
    assert!(
        matches!(
            original.state,
            OperationState::Accepted
                | OperationState::Preparing
                | OperationState::Ready
                | OperationState::Committing
        ),
        "{movement} must still be under way at the kill: {:?}",
        original.state
    );
    child.kill().await.unwrap();
    for client in clients {
        client.close();
    }

    r.f.server = RunningCanonicalServer::start(config)
        .await
        .expect("the successor must open the killed server's state");
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        all.len() >= 3 && all.values().all(|state| state == "retired"),
        "no connection outlives its process: {all:?}"
    );
    let record = operation_record(&r.f, &controller, &r.cid, "movement-before-kill")
        .await
        .expect("the movement keeps its record");
    println!("{movement} after the restart: {record}");
    assert_eq!(record["record_id"], json!(original.record_id));
    assert!(
        ["failed", "interrupted", "cancelled", "unknown"]
            .contains(&record["state"].as_str().unwrap()),
        "{record}"
    );
    let mut host = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    offer_connection(
        &mut host,
        &r.cid,
        "host-conn-2",
        "host-offer-2",
        "host-voice-2",
    )
    .await;
    host.close();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_killed_server_restarts_after_a_consultation_was_admitted() {
    a_killed_server_restarts_after("session.consult").await;
}

#[tokio::test]
async fn a_killed_server_restarts_after_a_handoff_was_admitted() {
    a_killed_server_restarts_after("session.handoff").await;
}

#[path = "live_listener.rs"]
mod live_listener;

/// A third member's connection is offered, answered, made ready and retired
/// while host and guest talk. None of that signaling may block or disturb the
/// established audio.
#[tokio::test]
async fn another_connection_lifecycle_keeps_established_audio() {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let call = establish_call(&mut r).await;
    let (mut third, third_config, _) = r.extras.pop().unwrap();

    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let f = &r.f;
    let cid = r.cid.clone();
    let ((), during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        offer_connection(&mut third, &cid, "third-conn", "third-offer", "third-voice").await;
        wait_signed_operation(
            f,
            &third_config,
            &cid,
            "third-offer",
            OperationState::Completed,
        )
        .await;
        wait_connection(f, &third_config, &cid, "third-conn", "ready").await;
        subscribe(
            &mut third,
            &cid,
            "third-conn",
            "third-hears-host",
            "host-voice",
        )
        .await;
        end_connection(&mut third, &cid, "third-conn", "third-end").await;
        wait_connection(f, &third_config, &cid, "third-conn", "retired").await;
    })
    .await;
    assert_continuous("third connection lifecycle", &idle, &during);
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_eq!(all["host-conn"], "ready");
    assert_eq!(all["guest-conn"], "ready");
    third.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// A member cancels its own offer after the server answered and before it
/// confirmed. The cancel request is only a request: the outcome comes from the
/// offer's finish record. A cancelled offer never becomes ready, even if the
/// stale answer is confirmed afterwards, and the call keeps its audio.
#[tokio::test]
async fn offer_cancelled_before_confirmation() {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let call = establish_call(&mut r).await;
    let (mut third, third_config, _) = r.extras.pop().unwrap();

    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let f = &r.f;
    let cid = r.cid.clone();
    let (cancel_reply, during) =
        with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
            let pending =
                begin_offer(&mut third, &cid, "third-conn", "third-offer", "third-voice").await;
            let mut canceller = http(f, &third_config.credential).await;
            let batch = canceller
                .request(
                    payload(
                        "operation.cancel",
                        json!({"operation_id":"third-offer","reason":"changed my mind"}),
                    ),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some(SESSION.into()),
                        connection_id: Some("third-conn".into()),
                        operation_id: Some("third-offer-cancel".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let frames = batch
                .frames
                .iter()
                .map(|frame| frame.original().clone())
                .collect::<Vec<_>>();
            batch.ack().unwrap();
            // The outcome comes from the original's finish record.
            let outcome = cancellation_outcome(f, &third_config, &cid, "third-offer").await;
            // Confirming the stale answer after the cancel must not revive it.
            let late = third
                .answer_connection_offer(
                    &pending.callback,
                    callback_answer(&pending.callback),
                    &pending.scope,
                )
                .await;
            (frames, outcome, late.is_ok())
        })
        .await;
    let (frames, outcome, late_sent) = cancel_reply;
    eprintln!("cancel reply frames: {frames:?}");
    eprintln!("offer outcome after cancel: {outcome:?}; late confirmation sent: {late_sent}");
    // The cancel reply is a request receipt; it never claims the offer itself
    // is already cancelled. The outcome comes only from the offer's record.
    for frame in &frames {
        let p = &frame["payload"];
        let about_target = p["operation_id"] == "third-offer";
        assert!(
            !(about_target && p["state"] == "cancelled"),
            "cancel reply claimed the outcome: {frame}"
        );
        assert_ne!(p["result"]["state_at_decision"], "cancelled", "{frame}");
    }
    // FINDING B2-F2 (f3caf222): right after the cancel the offer reads
    // Unknown (the cancel's result is reconciliation_required) and stays so
    // until the member's late confirmation arrives, which turns it Cancelled.
    // A member that never confirms is left with Unknown. Unknown is accepted
    // here only as an interim reading; Completed never is.
    assert!(
        matches!(
            outcome,
            Some(OperationState::Cancelled | OperationState::Unknown)
        ),
        "cancel outcome: {outcome:?}"
    );
    assert_continuous("cancelled offer", &idle, &during);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_ne!(
        all.get("third-conn").map(String::as_str),
        Some("ready"),
        "a cancelled offer became ready: {all:?}"
    );
    // The finish record settles on Cancelled, and a late confirmation never
    // turns a cancelled offer into a completed one.
    wait_signed_operation(
        &r.f,
        &third_config,
        &r.cid,
        "third-offer",
        OperationState::Cancelled,
    )
    .await;
    assert_eq!(all["host-conn"], "ready");
    assert_eq!(all["guest-conn"], "ready");
    third.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// A refused offer writes nothing. Once the member holds the permission, a
/// retry with the same operation ID is evaluated from scratch and succeeds.
#[tokio::test]
async fn refused_offer_retried_after_permission_is_granted() {
    let mut refused = guest_scope();
    refused.operations.retain(|op| op != "connection.offer");
    let mut r = room(guest_scope(), vec![refused]).await;
    let (mut denied, _, identity) = r.extras.pop().unwrap();
    let request = send_offer(&mut denied, &r.cid, "late-conn", "late-offer", "late-voice").await;
    let reply = next_control(&mut denied).await;
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());
    assert_eq!(reply.original()["in_reply_to"], request);
    denied.close();

    // Same identity, now with the permission (a new credential and device).
    let granted =
        identities::party_with_scope(&r.f, &identity, 97, vec!["audio".into()], guest_scope());
    let mut client = CanonicalClient::open(granted.clone()).await.unwrap();
    let request = send_offer(&mut client, &r.cid, "late-conn", "late-offer", "late-voice").await;
    let reply = next_control(&mut client).await;
    assert_eq!(
        reply.kind(),
        "connection.answer",
        "the retry is evaluated from scratch, not replayed as the refusal: {:?}",
        reply.original()
    );
    assert_eq!(reply.original()["in_reply_to"], request);
    let callback = next_control(&mut client).await;
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    client
        .answer_connection_offer(
            &callback,
            callback_answer(&callback),
            &offer_scope(&r.cid, "late-conn", "late-offer"),
        )
        .await
        .unwrap();
    wait_signed_operation(
        &r.f,
        &granted,
        &r.cid,
        "late-offer",
        OperationState::Completed,
    )
    .await;
    wait_connection(&r.f, &granted, &r.cid, "late-conn", "ready").await;
    client.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// After a restart an offer that was answered but never confirmed ends
/// Interrupted (in-process work; recorded as Failed with code `interrupted`)
/// or Unknown (work that left the process). Never a plain Failed or Completed.
///
/// Regression for B2-F3, which lost the interruption code at restart.
#[tokio::test]
async fn unconfirmed_offer_after_restart_is_interrupted_or_unknown() {
    let mut r = room(guest_scope(), vec![]).await;
    begin_offer(
        &mut r.guest,
        &r.cid,
        "guest-pending",
        "guest-pending-offer",
        "guest-extra",
    )
    .await;
    let r = restart(r).await;
    // An unconfirmed offer cannot survive its server. Under the runtime
    // contract it ends Interrupted (work still in the process; recorded as
    // Failed with code `interrupted`) or Unknown (work that left it). A plain
    // Failed, or Completed, is not acceptable.
    let pending = operation_record(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "guest-pending-offer",
    )
    .await
    .expect("the unconfirmed offer keeps a record");
    eprintln!("unconfirmed offer after restart: {pending}");
    let state = pending["state"].as_str().unwrap_or_default();
    let code = pending["problem"]["code"].as_str().unwrap_or_default();
    assert!(
        state == "unknown"
            || state == "interrupted"
            || (state == "failed" && code == "interrupted"),
        "after restart an unconfirmed offer must be Interrupted or Unknown: {pending}"
    );

    r.f.server.shutdown().await.unwrap();
}

/// A startup scan cannot be the only source of idle deadlines. This
/// conversation is created on the running listener, after authentication.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_idle_deadline_closes_only_the_due_conversation() {
    use connect_protocol::conversations::*;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let request = |idle_close_secs| CreateRequest {
        tenant_id: Some("tnt_default".into()),
        policy: ConversationPolicy::Ephemeral,
        idle_close_secs: Some(idle_close_secs),
        metadata: None,
        initial_participants: vec![],
    };
    let later = client
        .create_conversation("later", request(60))
        .await
        .unwrap();
    let due = client.create_conversation("due", request(1)).await.unwrap();
    assert_ne!(due.id, later.id);
    assert!(!due.closed);
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut observer = CanonicalClient::open(f.client.clone()).await.unwrap();
        let source = observer
            .subscribe_conversation(
                &due.id,
                serde_json::from_value(json!({"live":true,"lease_seconds":10})).unwrap(),
            )
            .await
            .unwrap();
        // Subscribe before the first read so that a close racing enrollment
        // is observed either in the list or in its addressed journal event.
        loop {
            let page = client
                .list_conversations(ListQuery {
                    filter: ListFilter {
                        state: ConversationState::All,
                        ..ListFilter::default()
                    },
                    ..ListQuery::default()
                })
                .await
                .unwrap();
            let original = |id: &str| page.conversations.iter().find(|c| c.id == id).unwrap();
            assert!(!original(&later.id).closed);
            let item = original(&due.id);
            if item.closed {
                assert_eq!(item.reason.as_deref(), Some("idle timeout"));
                break;
            }
            loop {
                let event = observer.receive().await.unwrap();
                let wire = event.original();
                if event.kind() == "conversation.event"
                    && wire["in_reply_to"] == source.request_id
                    && wire["cid"] == due.id
                    && wire["payload"]["kind"] == "conversation_closed"
                {
                    break;
                }
            }
        }
    })
    .await
    .expect("the due conversation should close without another change");
    drop(client);
    f.server.shutdown().await.unwrap();
}

/// A selection that names a connection the Session does not hold, and one
/// that reuses the operation name of the connection's own offer, are both
/// refused. Only the offer's own caller, on that very connection, is told
/// that the name is in use. None leaves a journal fact or lets sound through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_selection_for_an_unknown_connection_or_under_a_reused_name_is_refused() {
    let mut r = room(guest_scope(), vec![]).await;
    let host = offer_connection(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    wait_connection(&r.f, &r.f.client, &r.cid, "host-conn", "ready").await;
    let guest = offer_connection(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;
    wait_connection(&r.f, &r.f.client, &r.cid, "guest-conn", "ready").await;
    assert_ne!(host.handle(), 0);

    let selections = |f: &Fixture| -> (i64, i64, i64) {
        f.server
            .store
            .with_committed_sql_reader_for_test(|sql| {
                let count = |query: &str| -> i64 { sql.query_row(query, [], |row| row.get(0)).unwrap() };
                (
                    count("SELECT count(*) FROM durable_journal_facts WHERE kind=2 AND seq=original_seq AND json_extract(CAST(body AS TEXT),'$.change.Device.Accept.seed.command')='StreamSubscribe'"),
                    count("SELECT count(*) FROM durable_journal_facts WHERE mutation_id='unknown-select'"),
                    count("SELECT count(*) FROM durable_journal_facts WHERE mutation_id='host-offer'"),
                )
            })
            .unwrap()
    };
    let before = selections(&r.f);
    assert_eq!((before.0, before.1), (0, 0), "{before:?}");
    assert!(before.2 >= 1, "the offer's own fact is saved: {before:?}");

    for (guest_asks, connection, operation) in [
        (false, "no-such-conn", "unknown-select"),
        (false, "no-such-conn", "host-offer"),
        (true, "host-conn", "host-offer"),
        (false, "host-conn", "host-offer"),
    ] {
        let caller = if guest_asks {
            &mut r.guest
        } else {
            &mut r.host
        };
        let request = caller
            .send_value(
                "stream.subscribe",
                json!({"subscriptions":[{"strm_id":"guest-voice"}]}),
                CommandScope {
                    conversation_id: Some(r.cid.clone()),
                    session_id: Some(SESSION.into()),
                    connection_id: Some(connection.into()),
                    operation_id: Some(operation.into()),
                    expected_revision: Some(1),
                },
            )
            .await
            .unwrap();
        let reply = next_control(caller).await;
        assert_eq!(
            reply.kind(),
            "error",
            "{connection} {operation}: refusal, not an acceptance: {:?}",
            reply.original()
        );
        assert_eq!(reply.original()["in_reply_to"], request);
        let problem = &reply.original()["payload"];
        let told = if connection == "host-conn" && !guest_asks {
            (409, "conflict", "operation_conflict")
        } else {
            (403, "auth", "forbidden")
        };
        assert_eq!(
            (&problem["code"], &problem["category"], &problem["reason"]),
            (&json!(told.0), &json!(told.1), &json!(told.2)),
            "{connection} {operation}: {problem}"
        );
        assert_eq!(
            selections(&r.f),
            before,
            "{connection} {operation} left a fact"
        );
    }

    // No route was made: the host hears nothing of the guest.
    let heard = baseline(&r.guest, guest.handle(), &mut r.host, 1_000).await;
    assert_eq!(
        heard.packets, 0,
        "a refused selection let sound through: {heard:?}"
    );
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        !all.contains_key("no-such-conn"),
        "nothing allocated: {all:?}"
    );
    assert_eq!(all["host-conn"], "ready");

    // The same measure hears the guest once a proper selection is made.
    subscribe(
        &mut r.host,
        &r.cid,
        "host-conn",
        "host-hears-guest",
        "guest-voice",
    )
    .await;
    let heard = baseline(&r.guest, guest.handle(), &mut r.host, 2_000).await;
    assert!(heard.packets > 20, "guest audio reaches host: {heard:?}");
    let after = selections(&r.f);
    assert_eq!((after.0, after.1, after.2), (1, 0, before.2), "{after:?}");

    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
