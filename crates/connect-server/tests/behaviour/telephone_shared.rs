//! What the telephone tests share: moving a call to a phone, reading an
//! operation until it has ended, talking, rejoining and closing. The text is
//! the one that stood in telephone.rs, moved so that a second test program
//! can use it.
#![allow(dead_code)]

use super::replace_harness::*;
use super::sip_harness::*;
use connect_client::canonical::{CanonicalClient, CanonicalClientConfig, CommandScope};
use connect_protocol::events::SnapshotItem;
use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
use connect_store::{InitialTelephonePolicy, Scope};
use rvoip_sip_core::prelude::{Method, StatusCode};
use rvoip_uctp::v2::{
    payloads::{OperationUpdated, Payload},
    Envelope,
};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::Instant;

pub const REPLACE_OPS: &[&str] = &["connection.replace", "operation.cancel", "connection.end"];
pub const ELSEWHERE: &str = "elsewhere-device";
pub const TERMINAL: &[&str] = &[
    "completed",
    "failed",
    "cancelled",
    "unknown",
    "expired",
    "rejected",
];

pub fn terminal(state: &str) -> bool {
    TERMINAL.contains(&state)
}

pub fn payload(kind: &str, value: Value) -> Payload {
    serde_json::from_value(json!({"type":kind,"payload":value})).unwrap()
}

pub fn observe(label: &str, value: impl std::fmt::Display) {
    eprintln!("CONTRACT-OBSERVATION {label} {value}");
}

/// A transfer of the owner's native device to the phone, driven through the
/// public HTTP controller.
pub struct Transfer {
    pub controller: Controller,
    pub command: TransitionCommand,
    pub reader: CanonicalClientConfig,
}

pub async fn start_transfer(host: &Host, call: &Call, route: &PhoneRoute, id: &str) -> Transfer {
    let (reader, _) = host.device(&host.owner.identity_id, &format!("{id}-reader"), &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command(id, &call.cid, revision, &route.endpoint);
    let mut controller = Controller::open(host, REPLACE_OPS).await;
    let root = controller.http.transition(command.clone()).await.unwrap();
    assert_eq!(root.operation_id.as_str(), id);
    Transfer {
        controller,
        command,
        reader,
    }
}

/// An unrelated call of the remote party on the same host, with one device
/// connected to it.
pub async fn another_call(host: &Host) -> CanonicalClient {
    use connect_client::session_control::{Action, Request};
    const OTHER: &str = "elsewhere-session";
    let identity = host
        .server()
        .store
        .create_identity("behaviour-elsewhere")
        .unwrap()
        .id;
    let (config, _) = host.device(&identity, "elsewhere", &[]);
    let mut client = CanonicalClient::open(config).await.unwrap();
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![host
        .peer
        .identity_id
        .clone()]);
    input.tenant_id = Some(TENANT.into());
    let room = client
        .create_conversation("elsewhere-room", input)
        .await
        .unwrap();
    let peer = room
        .participants
        .iter()
        .find(|p| p.identity_id == host.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let media = json!({"audio":["g.711-mu"]});
    let command = |operation: &str, revision, action| Request {
        operation_id: operation.into(),
        conversation_id: room.id.clone(),
        session_id: OTHER.into(),
        by_participant: None,
        expected_revision: revision,
        action,
    };
    client
        .session_command(command(
            "elsewhere-invite",
            None,
            Action::Invite {
                participants: vec![peer],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: media.clone(),
            },
        ))
        .await
        .unwrap();
    let key = host.issue(&host.peer.identity_id, &[]);
    connect_client::canonical::CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap()
        .session_command(command(
            "elsewhere-accept",
            Some(0),
            Action::Accept {
                capabilities: media,
            },
        ))
        .await
        .unwrap();
    // The inviter hears the accept before it offers media.
    let accepted = receive_control(&mut client).await.unwrap();
    assert_eq!(accepted.kind(), "session.accept", "{accepted:?}");
    join_audio_in(
        &mut client,
        (&room.id, OTHER),
        "elsewhere-offer",
        ELSEWHERE,
        "elsewhere-voice",
    )
    .await;
    client
}

/// Transfer to an answering phone and confirm with the right digits; returns
/// the transfer and the phone's connection ID.
pub async fn transfer_to_phone(
    host: &Host,
    call: &Call,
    route: &PhoneRoute,
    id: &str,
) -> (Transfer, String) {
    let mut transfer = start_transfer(host, call, route, id).await;
    let done = answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command).await;
    assert_eq!(
        state_of(&done),
        "completed",
        "{}",
        serde_json::to_value(&done).unwrap()
    );
    let phone = done.result.as_ref().unwrap()["connection_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, &phone)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    (transfer, phone)
}

/// Read the original's status. Today a read can fail with
/// `storage-unavailable` while telephone work settles; that is recorded as a
/// contract observation (a status read must not fail) and retried.
pub async fn poll_status(
    controller: &mut Controller,
    command: &TransitionCommand,
) -> OperationUpdated {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        match controller.status(command).await {
            Ok(current) => return current,
            Err(error) => {
                observe(
                    &format!("status-read-error({})", command.operation_id),
                    format!("{error:?}"),
                );
                assert!(
                    Instant::now() < until,
                    "status reads kept failing: {error:?}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// The phone talks for `within`, keying `digits` (one per 100 ms) once a
/// second after the first second, until the original is terminal or time is
/// up. Returns the last status.
pub async fn talk(
    phone: &Phone,
    controller: &mut Controller,
    command: &TransitionCommand,
    digits: &[&str],
    within: Duration,
) -> OperationUpdated {
    let until = Instant::now() + within;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let mut frame = 0u64;
    let mut current = poll_status(controller, command).await;
    while Instant::now() < until && !terminal(&state_of(&current)) {
        tick.tick().await;
        phone.speak().await;
        frame += 1;
        let mut sink = [0; 4096];
        while let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_millis(1), phone.media.recv_from(&mut sink)).await
        {
        }
        let slot = (frame % 50) as usize;
        if frame >= 50 && slot.is_multiple_of(5) && slot / 5 < digits.len() {
            phone.digit(digits[slot / 5]).await;
        }
        if frame.is_multiple_of(10) {
            current = poll_status(controller, command).await;
        }
    }
    current
}

/// The original two native devices still talk both ways.
pub async fn natives_still_talk(call: &mut Call, what: &str) {
    assert!(
        hears(&mut call.remote, &mut call.old).await,
        "{what}: remote→old"
    );
    assert!(
        hears(&mut call.old, &mut call.remote).await,
        "{what}: old→remote"
    );
}

/// The Session's topology revision, as its members read it.
pub async fn session_revision(owner: &mut CanonicalClient, cid: &str) -> u64 {
    let page = owner
        .conversation_snapshot(cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap();
    page.items
        .into_iter()
        .find_map(|item| {
            match serde_json::from_value::<connect_protocol::events::SnapshotItem>(item).unwrap() {
                connect_protocol::events::SnapshotItem::Session(s) if s.id == SESSION => {
                    Some(s.topology_revision)
                }
                _ => None,
            }
        })
        .unwrap()
}

pub async fn settle(controller: &mut Controller, command: &TransitionCommand) -> OperationUpdated {
    let until = Instant::now() + Duration::from_secs(25);
    loop {
        let current = poll_status(controller, command).await;
        if terminal(&state_of(&current)) {
            return current;
        }
        assert!(
            Instant::now() < until,
            "{} stayed {}",
            command.operation_id,
            state_of(&current)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn cancel(controller: &mut Controller, command: &TransitionCommand, id: &str) {
    let reply = controller
        .http
        .request_value(
            "operation.cancel",
            json!({"operation_id":command.operation_id}),
            CommandScope {
                operation_id: Some(id.into()),
                ..source_scope(&command.conversation_id)
            },
        )
        .await
        .unwrap();
    reply.ack().unwrap();
    for frame in &reply.frames {
        observe(
            &format!("cancel-reply({id}) kind={}", frame.kind()),
            &frame.original()["payload"],
        );
    }
}

pub async fn wait_connection(
    reader: &CanonicalClientConfig,
    cid: &str,
    connection: &str,
    state: &str,
    within: Duration,
) -> Option<(String, u64)> {
    let until = Instant::now() + within;
    loop {
        let current = connection_state(reader, cid, connection).await;
        if current.as_ref().is_some_and(|(s, _)| s == state) || Instant::now() >= until {
            return current;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Both native parties reconnect after a restart and talk both ways.
pub async fn rejoin(host: &Host, call: Call, tag: &str) {
    close(rejoined(host, call, tag).await).await;
}

/// The same call once both native parties are back after a restart. Their
/// connections are `{tag}-old` and `{tag}-remote`.
pub async fn rejoined(host: &Host, call: Call, tag: &str) -> Call {
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    let mut old = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let mut remote = CanonicalClient::open(call.remote_config.clone())
        .await
        .unwrap();
    let (old_conn, remote_conn) = (format!("{tag}-old"), format!("{tag}-remote"));
    let old_handle = join_audio(
        &mut old,
        &call.cid,
        &format!("{tag}-old-offer"),
        &old_conn,
        &format!("{tag}-old-voice"),
    )
    .await;
    let remote_handle = join_audio(
        &mut remote,
        &call.cid,
        &format!("{tag}-remote-offer"),
        &remote_conn,
        &format!("{tag}-remote-voice"),
    )
    .await;
    wait_completed(
        host,
        &host.owner.credential,
        &call.cid,
        &format!("{tag}-old-offer"),
    )
    .await;
    wait_completed(
        host,
        &call.remote_config.credential,
        &call.cid,
        &format!("{tag}-remote-offer"),
    )
    .await;
    subscribe(
        &mut old,
        &call.cid,
        &old_conn,
        &format!("{tag}-old-hears"),
        1,
        &format!("{tag}-remote-voice"),
    )
    .await;
    subscribe(
        &mut remote,
        &call.cid,
        &remote_conn,
        &format!("{tag}-remote-hears"),
        1,
        &format!("{tag}-old-voice"),
    )
    .await;
    let mut old = Party::new(old, &old_conn, old_handle, 0x6f6c_6403);
    let mut remote = Party::new(remote, &remote_conn, remote_handle, 0x7265_6d03);
    assert!(hears(&mut remote, &mut old).await, "rejoined remote→old");
    assert!(hears(&mut old, &mut remote).await, "rejoined old→remote");
    Call {
        old,
        remote,
        ..call
    }
}

pub async fn close(call: Call) {
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
}
