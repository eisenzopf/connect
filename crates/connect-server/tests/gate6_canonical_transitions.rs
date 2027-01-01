//! Consultation, handoff and device-move requests on a real call, given over
//! the signed protocol and over HTTP: the same admission, status, replay,
//! cancellation and refusal on both. Nothing here reads a table.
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
mod private_support;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;
use private_support::*;

use connect_client::{
    canonical::{CanonicalHttpClient, CommandScope},
    ClientError,
};
use connect_protocol::transitions::{OperationAction, MAX_OPERATION_TTL};
use replace_support::Call;

const EVERY: &[&str] = &[
    "session.consult",
    "session.consult.return",
    "session.handoff",
    "connection.replace",
    "operation.cancel",
    "operation.get",
];

/// One more device of the agent, speaking the signed protocol and HTTP with
/// the same credential.
struct Device {
    native: CanonicalClient,
    http: CanonicalHttpClient,
    credential: String,
    config: CanonicalClientConfig,
}
async fn device(call: &Call, index: usize, operations: &[&str], recipients: Vec<String>) -> Device {
    let identity = call.f.client.identity_id.clone();
    device_of(call, &identity, index, operations, recipients).await
}
async fn device_of(
    call: &Call,
    identity: &str,
    index: usize,
    operations: &[&str],
    recipients: Vec<String>,
) -> Device {
    let mut scope = Scope::collaboration(recipients);
    scope
        .operations
        .extend(operations.iter().map(|name| (*name).to_owned()));
    let config = canonical_native_connections::party_with_scope(
        &call.f,
        identity,
        index,
        vec!["audio".into()],
        scope,
    );
    Device {
        native: CanonicalClient::open(config.clone()).await.unwrap(),
        http: replace_support::http_as(&call.f, &config.credential).await,
        credential: config.credential.clone(),
        config,
    }
}
/// A two-party call with audio, a consulted person who accepted, and the
/// agent's controlling device.
struct Line {
    call: Call,
    desk: Desk,
    candidate: CanonicalClient,
    agent: Device,
}
impl Line {
    async fn new() -> Self {
        let mut call = replace_support::call().await;
        let (desk, candidate) = Desk::new(&mut call).await;
        let agent = device(&call, 223, EVERY, vec!["*".into()]).await;
        Self {
            call,
            desk,
            candidate,
            agent,
        }
    }
    async fn revision(&self) -> u64 {
        replace_support::topology_revision(&self.call).await
    }
    async fn consult(&self, id: &str) -> TransitionCommand {
        TransitionCommand {
            payload_extensions: Default::default(),
            operation_id: id.into(),
            conversation_id: self.call.cid.clone(),
            session_id: replace_support::SESSION.into(),
            connection_id: Some(PRIMARY.into()),
            expected_revision: self.revision().await,
            intent: TransitionIntent::Consult {
                retained_connid: REMOTE.into(),
                private_participants: vec![self.desk.primary.clone(), self.desk.target.clone()],
                hold_treatment: HoldTreatment::Silence,
            },
        }
    }
    /// A handoff to a connection that nobody offered or prepared.
    async fn unprepared_handoff(&self, id: &str) -> TransitionCommand {
        TransitionCommand {
            intent: TransitionIntent::Handoff {
                source_participant: self.desk.primary.clone(),
                target_participant: self.desk.target.clone(),
                retained_connid: REMOTE.into(),
                candidate_connid: Some("never-offered".into()),
                outgoing: OutgoingDisposition::Leave,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            },
            ..self.consult(id).await
        }
    }
    /// A move to a provisioned second device of the agent that has not
    /// offered yet.
    async fn replace(&self, id: &str, index: usize) -> TransitionCommand {
        let (_, endpoint) = replace_support::replacement_device(&self.call.f, index);
        replace_support::command(&self.call, id, &endpoint, self.revision().await)
    }
    /// Consultation or device move, both of which wait for a device.
    async fn waiting(&self, kind: usize, id: &str) -> TransitionCommand {
        match kind {
            0 => self.consult(id).await,
            _ => self.replace(id, 230).await,
        }
    }
    fn scope(&self) -> CommandScope {
        replace_support::scope(&self.call.cid, Some(PRIMARY), None)
    }
    /// The full record, as the Store answers the owner's own credential.
    fn record(&self, id: &str) -> connect_protocol::transitions::OperationRecord {
        let store = &self.call.f.server.store;
        let credential = store
            .authenticate(&self.agent.credential)
            .unwrap()
            .credential_id;
        store
            .execute_operation_action(
                &credential,
                OperationAction::Get {
                    operation_id: id.into(),
                },
            )
            .unwrap()
    }
    async fn cancel_over_http(&mut self, id: &str) {
        let cancel = serde_json::from_value(json!({"type":"operation.cancel",
            "payload":{"operation_id":id,"reason":"cancel pending intent"}}))
        .unwrap();
        let scope = CommandScope {
            operation_id: Some(format!("{id}-cancel")),
            ..self.scope()
        };
        let batch = self.agent.http.request(cancel, scope).await.unwrap();
        batch.ack().unwrap();
        self.ended(id).await;
    }
    async fn cancel_signed(&mut self, id: &str) {
        let cancel = serde_json::from_value(json!({"type":"operation.cancel",
            "payload":{"operation_id":id,"reason":"cancel pending intent"}}))
        .unwrap();
        let scope = CommandScope {
            operation_id: Some(format!("{id}-cancel")),
            ..self.scope()
        };
        let batch = self.agent.native.request(cancel, scope).await.unwrap();
        batch.ack().unwrap();
        self.ended(id).await;
    }
    /// The acknowledgement of a cancellation records the decision. A device
    /// move that was already switching ends a moment later, so wait until
    /// the operation is no longer open before anything is compared.
    async fn ended(&mut self, id: &str) {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let scope = self.scope();
            let now = value(self.agent.http.operation_get(id, scope).await.unwrap());
            if !matches!(
                now["state"].as_str(),
                Some("accepted" | "preparing" | "committing")
            ) {
                return;
            }
            assert!(Instant::now() < until, "{id} stayed open: {now}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    /// What both transports read now. They must agree. The two reads are
    /// not one instant, so the signed read stands between two HTTP reads: it
    /// equals one of them, and when the operation moved in between its
    /// revision lies between theirs.
    async fn read(&mut self, id: &str) -> Value {
        let scope = self.scope();
        let before = self.agent.http.operation_get(id, scope.clone()).await;
        let signed = self.agent.native.operation_get(id, scope.clone()).await;
        let after = self.agent.http.operation_get(id, scope).await;
        let (before, signed, after) = (
            value(before.unwrap()),
            value(signed.unwrap()),
            value(after.unwrap()),
        );
        assert!(
            signed == before || signed == after,
            "the transports read {id} differently: {before} / {signed} / {after}"
        );
        assert!(
            before["revision"].as_u64() <= signed["revision"].as_u64()
                && signed["revision"].as_u64() <= after["revision"].as_u64(),
            "{id} went back: {before} / {signed} / {after}"
        );
        after
    }
    /// Neither transport knows `id`: a refused request left no operation.
    async fn unrecorded(&mut self, id: &str) {
        let scope = self.scope();
        refused(
            &self.agent.http.operation_get(id, scope.clone()).await,
            "forbidden",
        );
        refused(
            &self.agent.native.operation_get(id, scope).await,
            "forbidden",
        );
    }
    async fn close(self) {
        let _ = self.agent.native.shutdown().await;
        let _ = self.candidate.shutdown().await;
        let _ = self.call.old.shutdown().await;
        let _ = self.call.retained.shutdown().await;
        self.call.f.server.shutdown().await.unwrap();
    }
}
fn value<T: serde::Serialize>(reply: T) -> Value {
    serde_json::to_value(reply).unwrap()
}
#[track_caller]
fn refused<T: std::fmt::Debug>(reply: &Result<T, ClientError>, code: &str) {
    assert!(
        matches!(reply, Err(ClientError::Application(e)) if e.code == code),
        "expected {code}: {reply:?}"
    );
}
/// The one place this file counts rows: a refusal must not write a fact, a
/// delivery or an operation, and no status read can show that.
fn written(line: &Line) -> [u64; 4] {
    let c = rusqlite::Connection::open_with_flags(
        line.call.f.server.store.path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    [
        "durable_journal_facts",
        "durable_journal_deliveries",
        "journal",
        "operations",
    ]
    .map(|table| {
        c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| {
            r.get::<_, u64>(0)
        })
        .unwrap()
    })
}
/// The same operation, whatever its progress since.
#[track_caller]
fn same_operation(later: &Value, first: &Value) {
    for field in [
        "operation_id",
        "record_id",
        "command_type",
        "expected_revision",
    ] {
        assert_eq!(later[field], first[field], "{field}: {later} / {first}");
    }
    assert!(later.get("result").is_none(), "{later}");
    assert!(later["revision"].as_u64() >= first["revision"].as_u64());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn canonical_http_transition_commands_share_native_admission_and_current_operation_decisions()
{
    for kind in 0..2 {
        let mut line = Line::new().await;
        let before = line.revision().await;
        let command = line.waiting(kind, "http-transition").await;
        let admitted = value(line.agent.http.transition(command.clone()).await.unwrap());
        assert_eq!(admitted["state"], "accepted");
        assert_eq!(admitted["revision"], 1);
        let replay = value(line.agent.native.transition(command.clone()).await.unwrap());
        same_operation(&replay, &admitted);
        if kind == 0 {
            // Nothing moves a consultation before its leg is offered.
            assert_eq!(replay, admitted);
        }
        let current = line.read("http-transition").await;
        same_operation(&current, &admitted);

        let mut foreign = line.scope();
        foreign.session_id = Some("foreign".into());
        refused(
            &line
                .agent
                .http
                .operation_get("http-transition", foreign.clone())
                .await,
            "forbidden",
        );
        refused(
            &line
                .agent
                .native
                .operation_get("http-transition", foreign)
                .await,
            "forbidden",
        );

        line.cancel_over_http("http-transition").await;
        let ended = line.read("http-transition").await;
        assert_eq!(ended["state"], "cancelled");
        same_operation(&ended, &admitted);
        // The original request now answers with the end, on both transports.
        assert_eq!(
            value(line.agent.native.transition(command.clone()).await.unwrap()),
            ended
        );
        assert_eq!(
            value(line.agent.http.transition(command).await.unwrap()),
            ended
        );
        assert_eq!(
            line.revision().await,
            before,
            "a cancelled request moved the call"
        );
        line.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_consult_handoff_replace_share_http_receipts_and_cancellation_without_claiming_media(
) {
    for kind in 0..2 {
        let mut line = Line::new().await;
        let before = line.revision().await;
        let command = line.waiting(kind, "signed-transition").await;
        let first = value(line.agent.native.transition(command.clone()).await.unwrap());
        assert_eq!(first["state"], "accepted");
        assert!(first.get("result").is_none());
        let status = line.read("signed-transition").await;
        same_operation(&status, &first);
        let expiry = (kind == 0).then(|| line.record("signed-transition").expires_at);

        let replay = value(line.agent.http.transition(command.clone()).await.unwrap());
        same_operation(&replay, &first);
        let again = value(line.agent.native.transition(command.clone()).await.unwrap());
        same_operation(&again, &first);
        if kind == 0 {
            assert_eq!(replay, first);
            assert_eq!(again, first);
        }
        let mut changed = command.clone();
        changed.expected_revision += 9;
        refused(
            &line.agent.native.transition(changed.clone()).await,
            "conflict",
        );
        refused(&line.agent.http.transition(changed).await, "conflict");

        line.cancel_over_http("signed-transition").await;
        let ended = line.read("signed-transition").await;
        assert_eq!(ended["state"], "cancelled");
        same_operation(&ended, &first);
        assert_eq!(
            value(line.agent.native.transition(command.clone()).await.unwrap()),
            ended
        );
        if let Some(expiry) = expiry {
            assert!(expiry.is_some());
            assert_eq!(line.record("signed-transition").expires_at, expiry);
        }
        // No media was claimed: the call is as it was, and can still be moved.
        assert_eq!(line.revision().await, before);
        let next = line.consult("after-cancel").await;
        let next = value(line.agent.http.transition(next).await.unwrap());
        assert_eq!(next["state"], "accepted");
        assert_ne!(next["record_id"], first["record_id"]);
        line.cancel_signed("after-cancel").await;
        assert_eq!(line.read("after-cancel").await["state"], "cancelled");
        line.close().await;
    }
}

/// A handoff to a connection nobody prepared is refused at once, the same way
/// on both transports, and leaves nothing to read, cancel or replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unprepared_handoff_is_refused_alike_on_both_transports_and_records_nothing() {
    let mut line = Line::new().await;
    let before = line.revision().await;
    let command = line.unprepared_handoff("bare-handoff").await;
    refused(
        &line.agent.http.transition(command.clone()).await,
        "forbidden",
    );
    refused(
        &line.agent.native.transition(command.clone()).await,
        "forbidden",
    );
    line.unrecorded("bare-handoff").await;
    let cancel = serde_json::from_value(json!({"type":"operation.cancel",
        "payload":{"operation_id":"bare-handoff","reason":"nothing to cancel"}}))
    .unwrap();
    let scope = CommandScope {
        operation_id: Some("bare-handoff-cancel".into()),
        ..line.scope()
    };
    let batch = line.agent.http.request(cancel, scope).await.unwrap();
    refused(&batch.ack().map(|_| ()), "forbidden");
    refused(
        &line.agent.native.transition(command.clone()).await,
        "forbidden",
    );
    // The state of the call is not told before the right to ask is settled:
    // with a stale revision the answer stays the same.
    let mut stale = command;
    stale.operation_id = "bare-handoff-stale".into();
    stale.expected_revision += 9;
    refused(
        &line.agent.http.transition(stale.clone()).await,
        "forbidden",
    );
    refused(&line.agent.native.transition(stale).await, "forbidden");
    line.unrecorded("bare-handoff-stale").await;
    assert_eq!(line.revision().await, before);
    line.close().await;
}

/// A caller who may ask is told of the call's state: a consultation that
/// already waits is a conflict on both transports, a stale revision is one
/// over HTTP. The signed protocol checks the revision at admission, where its
/// dispatch knows only "current authority denied", so there a stale revision
/// is refused as `forbidden`: less told, never more. Neither leaves an
/// operation behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_with_rights_is_told_of_stale_state_as_a_conflict_over_http() {
    let mut line = Line::new().await;
    let mut stale = line.consult("stale-consult").await;
    stale.expected_revision += 9;
    refused(&line.agent.http.transition(stale.clone()).await, "conflict");
    refused(&line.agent.native.transition(stale).await, "forbidden");
    line.unrecorded("stale-consult").await;
    let waiting = line.consult("waiting").await;
    let first = value(line.agent.native.transition(waiting).await.unwrap());
    assert_eq!(first["state"], "accepted");
    let second = line.consult("second-consult").await;
    refused(
        &line.agent.http.transition(second.clone()).await,
        "conflict",
    );
    refused(&line.agent.native.transition(second).await, "conflict");
    line.unrecorded("second-consult").await;
    assert_eq!(line.read("waiting").await, first);
    line.close().await;
}

/// A handoff after a real private consultation, asked for over the signed
/// protocol: HTTP answers the same operation, both read the same end, and a
/// late cancellation or a changed replay cannot touch it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_signed_handoff_of_a_consulted_call_is_the_same_operation_over_http() {
    const SOON: Duration = Duration::from_secs(5);
    let mut line = Line::new().await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&line.call.retained);
    let (caller, agent, consulted) = (
        AtomicU8::new(0x33),
        AtomicU8::new(0x11),
        AtomicU8::new(0x44),
    );
    let Line {
        call,
        desk,
        candidate,
        agent: device,
    } = &mut line;
    let story = async {
        heard_at_least(&at_caller, 0x11, 25, SOON, "the agent before it").await;
        let leg = desk.consult(call, candidate, "consult", "consulted").await;
        let command = tokio::select! {
            command = async {
                desk.settled(call, "consult").await;
                let command = TransitionCommand {
                    operation_id: "handoff".into(),
                    expected_revision: replace_support::topology_revision(call).await,
                    intent: TransitionIntent::Handoff {
                        source_participant: desk.primary.clone(),
                        target_participant: desk.target.clone(),
                        retained_connid: REMOTE.into(),
                        candidate_connid: Some(leg.connection.clone()),
                        outgoing: OutgoingDisposition::Observe,
                        role_scope: RoleScope::Session,
                        expected_conversation_revision: None,
                    },
                    payload_extensions: std::collections::BTreeMap::from([
                        ("policy_ref".into(), leg.policy.clone()),
                        ("consultation_record_id".into(), json!(leg.record)),
                    ]),
                    ..leg.consult.clone()
                };
                let first = value(device.native.transition(command.clone()).await.unwrap());
                assert_eq!(first["command_type"], "session.handoff");
                let replay = value(device.http.transition(command.clone()).await.unwrap());
                for field in ["operation_id", "record_id", "command_type", "expected_revision"] {
                    assert_eq!(replay[field], first[field], "{field}");
                }
                desk.settled(call, "handoff").await;
                command
            } => command,
            () = speaker(candidate, leg.handle, &consulted, epoch) => unreachable!(),
        };
        consulted.store(0x77, Ordering::Release);
        tokio::select! {
            () = heard_at_least(&at_caller, 0x77, 50, SOON, "the new speaker") => {}
            () = speaker(candidate, leg.handle, &consulted, epoch) => unreachable!(),
        }
        command
    };
    let command = tokio::select! {
        command = story => command,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    let ended = line.read("handoff").await;
    assert_eq!(ended["state"], "completed");
    assert_eq!(
        value(line.agent.http.transition(command.clone()).await.unwrap()),
        ended
    );
    assert_eq!(
        value(line.agent.native.transition(command.clone()).await.unwrap()),
        ended
    );
    let mut changed = command;
    changed.expected_revision += 9;
    refused(
        &line.agent.native.transition(changed.clone()).await,
        "conflict",
    );
    refused(&line.agent.http.transition(changed).await, "conflict");
    line.cancel_over_http("handoff").await;
    assert_eq!(
        line.read("handoff").await,
        ended,
        "a finished handoff was cancelled"
    );
    line.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_first_transition_retains_original_expiry_and_lost_source_policy_blocks_signed_replay()
{
    let mut line = Line::new().await;
    let command = line.consult("http-first").await;
    let first = value(line.agent.http.transition(command.clone()).await.unwrap());
    assert_eq!(first["state"], "accepted");
    assert_eq!(
        value(line.agent.native.transition(command.clone()).await.unwrap()),
        first
    );
    let now = chrono::Utc::now().timestamp();
    let expiry = line.record("http-first").expires_at.unwrap();
    assert!(expiry > now && expiry <= now + MAX_OPERATION_TTL);

    // The consulted person's departure ends the question for good. It does not
    // erase an otherwise authorized owner's receipt, which now says so.
    line.desk.remove_consulted(&line.call).await;
    line.ended("http-first").await;
    let ended = line.read("http-first").await;
    assert_eq!(ended["state"], "failed");
    assert_eq!(ended["problem"]["code"], "private-leg-ended");
    same_operation(&ended, &first);
    assert_eq!(line.record("http-first").expires_at, Some(expiry));
    // While the removal is applied to the call a request can be answered
    // `authority-busy`, which says to ask again with the same operation ID.
    let until = Instant::now() + Duration::from_secs(5);
    let replayed = loop {
        match line.agent.native.transition(command.clone()).await {
            Err(ClientError::Application(e)) if e.code == "authority-busy" => {
                assert!(Instant::now() < until, "busy for five seconds");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            answer => break answer,
        }
    };
    assert_eq!(value(replayed.unwrap()), ended);
    assert_eq!(
        value(line.agent.http.transition(command.clone()).await.unwrap()),
        ended
    );
    // Another credential of the same owner with every right reads the receipt.
    assert_eq!(
        value(
            line.desk
                .controller
                .transition(command.clone())
                .await
                .unwrap()
        ),
        ended
    );
    // One whose policy no longer reaches the other people is told nothing,
    // on either transport, for the replay, the status and a new request.
    let own = vec![line.call.f.client.identity_id.clone()];
    let mut narrowed = device(&line.call, 224, EVERY, own).await;
    refused(
        &narrowed.native.transition(command.clone()).await,
        "forbidden",
    );
    refused(
        &narrowed.http.transition(command.clone()).await,
        "forbidden",
    );
    let scope = line.scope();
    refused(
        &narrowed
            .http
            .operation_get("http-first", scope.clone())
            .await,
        "forbidden",
    );
    refused(
        &narrowed.native.operation_get("http-first", scope).await,
        "forbidden",
    );
    let mut fresh = command.clone();
    fresh.operation_id = "lost-source".into();
    refused(
        &narrowed.native.transition(fresh.clone()).await,
        "forbidden",
    );
    refused(&narrowed.http.transition(fresh.clone()).await, "forbidden");
    // Nor does a stale revision tell it anything.
    fresh.expected_revision += 9;
    refused(
        &narrowed.native.transition(fresh.clone()).await,
        "forbidden",
    );
    refused(&narrowed.http.transition(fresh).await, "forbidden");
    line.unrecorded("lost-source").await;
    // The refusals changed nothing of the one operation.
    assert_eq!(line.read("http-first").await, ended);
    assert_eq!(line.record("http-first").expires_at, Some(expiry));
    let _ = narrowed.native.shutdown().await;
    line.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_transition_invalid_resource_and_missing_permission_have_no_ledger_effect() {
    let mut line = Line::new().await;
    let before = line.revision().await;
    // Provisioning a device is a write of its own, so both come first.
    let mut reduced = device(&line.call, 225, &["operation.get"], vec!["*".into()]).await;
    let mut invalid = line.replace("invalid-replacement", 230).await;
    invalid.connection_id = None;
    let rows = written(&line);
    let mut unknown = line.consult("unavailable-resource").await;
    unknown.session_id = "unknown-session".into();
    refused(
        &line.agent.native.transition(unknown.clone()).await,
        "forbidden",
    );
    refused(&line.agent.http.transition(unknown).await, "forbidden");
    refused(
        &line.agent.native.transition(invalid.clone()).await,
        "invalid-request",
    );
    refused(
        &line.agent.http.transition(invalid).await,
        "invalid-request",
    );
    let missing = line.consult("missing-permission").await;
    refused(
        &reduced.native.transition(missing.clone()).await,
        "forbidden",
    );
    refused(&reduced.http.transition(missing).await, "forbidden");
    for id in [
        "unavailable-resource",
        "invalid-replacement",
        "missing-permission",
    ] {
        line.unrecorded(id).await;
    }
    assert_eq!(line.revision().await, before);
    assert_eq!(written(&line), rows, "a refusal wrote something");
    // A refused name was never taken: every one of them admits a new intent,
    // which a recorded name would refuse as a conflict.
    for id in [
        "unavailable-resource",
        "invalid-replacement",
        "missing-permission",
    ] {
        let fresh = line.consult(id).await;
        let admitted = value(line.agent.native.transition(fresh).await.unwrap());
        assert_eq!(admitted["state"], "accepted", "{id}");
        assert_eq!(admitted["revision"], 1, "{id}");
        line.cancel_signed(id).await;
        assert_eq!(line.read(id).await["state"], "cancelled");
    }
    // The count does see an admission, so it would have seen a refusal's.
    assert_ne!(written(&line), rows);
    let _ = reduced.native.shutdown().await;
    line.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_and_http_transition_extensions_share_exact_original_intent_and_refuse_changed_replay(
) {
    for kind in 0..2 {
        let mut line = Line::new().await;
        let mut command = line.waiting(kind, "transition-extensions").await;
        command.payload_extensions = std::collections::BTreeMap::from([
            (
                "future".into(),
                json!({"ordered":[2,1],"label":"λ","assertion":{"approved":true}}),
            ),
            ("null-value".into(), json!(null)),
            ("type".into(), json!("optional-payload-type")),
        ]);
        let original = value(line.agent.native.transition(command.clone()).await.unwrap());
        assert_eq!(original["state"], "accepted");
        let replay = value(line.agent.http.transition(command.clone()).await.unwrap());
        same_operation(&replay, &original);
        let before = line.read("transition-extensions").await;

        let mut reordered = command.clone();
        reordered.payload_extensions.get_mut("future").unwrap()["ordered"] = json!([1, 2]);
        refused(
            &line.agent.native.transition(reordered.clone()).await,
            "conflict",
        );
        refused(&line.agent.http.transition(reordered).await, "conflict");
        let mut absent = command.clone();
        absent.payload_extensions.remove("null-value");
        refused(
            &line.agent.native.transition(absent.clone()).await,
            "conflict",
        );
        refused(&line.agent.http.transition(absent).await, "conflict");
        let mut bare = command.clone();
        bare.payload_extensions.clear();
        refused(
            &line.agent.native.transition(bare.clone()).await,
            "conflict",
        );
        refused(&line.agent.http.transition(bare).await, "conflict");
        // An extension may not stand in for a field of the command itself.
        let mut override_known = command.clone();
        override_known
            .payload_extensions
            .insert("retained_connid".into(), json!("foreign"));
        refused(
            &line.agent.native.transition(override_known.clone()).await,
            "invalid-request",
        );
        refused(
            &line.agent.http.transition(override_known).await,
            "invalid-request",
        );
        // The refusals wrote nothing to the operation, and the exact original
        // still answers on both transports.
        assert_eq!(line.read("transition-extensions").await, before);
        assert_eq!(
            value(line.agent.http.transition(command.clone()).await.unwrap()),
            before
        );
        assert_eq!(
            value(line.agent.native.transition(command).await.unwrap()),
            before
        );
        line.close().await;
    }
}

/// One command on both transports of a device: the HTTP answer, the signed one.
async fn both(
    device: &mut Device,
    scope: &CommandScope,
    kind: &str,
    payload: Value,
    id: &str,
) -> [Result<Value, ClientError>; 2] {
    let scope = CommandScope {
        operation_id: Some(id.into()),
        ..scope.clone()
    };
    let http = device
        .http
        .request_value(kind, payload.clone(), scope.clone())
        .await
        .unwrap();
    let signed = device
        .native
        .request_value(kind, payload, scope)
        .await
        .unwrap();
    [http, signed].map(|batch| {
        batch.ack().map(drop)?;
        Ok(batch.frames.last().unwrap().original()["payload"].clone())
    })
}

/// Who may do what to an operation is the same before and after refusals and
/// a reconnect: its owner repeats a cancellation and is told the same, nobody
/// changes it under the same name or settles it on their own word, and a
/// person outside the conversation learns nothing and leaves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refusals_and_a_reconnect_change_nobodys_rights_to_an_operation() {
    let mut line = Line::new().await;
    let command = line.consult("kept-rights").await;
    let first = value(line.agent.native.transition(command.clone()).await.unwrap());
    assert_eq!(first["state"], "accepted");
    // Every right and every recipient of the tenant, in no conversation.
    let stranger = line.call.f.server.durable_identity("stranger").await.id;
    let every = [EVERY, &["operation.reconcile"]].concat();
    let mut stranger = device_of(&line.call, &stranger, 226, &every, vec!["*".into()]).await;
    let mut operator = device(&line.call, 227, &every, vec!["*".into()]).await;
    let scope = line.scope();
    let cancel = json!({"operation_id":"kept-rights","reason":"cancel pending intent"});
    let changed = json!({"operation_id":"kept-rights","reason":"another reason"});
    let settle =
        json!({"operation_id":"kept-rights","outcome":"cancelled","evidence_id":"unattributed"});

    let mut cancelled = None;
    for round in ["open", "cancelled", "reconnected"] {
        if round == "reconnected" {
            line.agent.native.shutdown().await.unwrap();
            line.agent.native = CanonicalClient::open(line.agent.config.clone())
                .await
                .unwrap();
        }
        let before = line.read("kept-rights").await;
        let rows = written(&line);
        for scope in [scope.clone(), CommandScope::default()] {
            let asks = [
                ("operation.get", json!({"operation_id":"kept-rights"})),
                ("operation.cancel", cancel.clone()),
                ("operation.reconcile", settle.clone()),
            ];
            for (kind, payload) in asks {
                for answer in both(&mut stranger, &scope, kind, payload, "stranger-asks").await {
                    refused(&answer, "forbidden");
                }
            }
        }
        refused(
            &stranger.native.transition(command.clone()).await,
            "forbidden",
        );
        refused(
            &stranger.http.transition(command.clone()).await,
            "forbidden",
        );
        for answer in both(
            &mut operator,
            &CommandScope::default(),
            "operation.reconcile",
            settle.clone(),
            "own-word",
        )
        .await
        {
            assert!(
                matches!(&answer, Err(ClientError::Application(_))),
                "settled without evidence: {answer:?}"
            );
        }
        if cancelled.is_some() {
            for answer in both(
                &mut line.agent,
                &scope,
                "operation.cancel",
                changed.clone(),
                "kept-rights-cancel",
            )
            .await
            {
                refused(&answer, "conflict");
            }
        }
        assert_eq!(written(&line), rows, "{round}: a refusal wrote something");
        assert_eq!(line.read("kept-rights").await, before, "{round}");

        // The owner's own cancellation, given once and then repeated.
        let answers = both(
            &mut line.agent,
            &scope,
            "operation.cancel",
            cancel.clone(),
            "kept-rights-cancel",
        )
        .await
        .map(Result::unwrap);
        line.ended("kept-rights").await;
        assert_eq!(answers[0], answers[1], "{round}");
        match &cancelled {
            None => {
                assert_ne!(written(&line), rows, "the count sees a cancellation");
                cancelled = Some(answers[0].clone());
            }
            Some(first) => {
                assert_eq!(&answers[0], first, "{round}");
                assert_eq!(written(&line), rows, "{round}: a repeat wrote something");
            }
        }
        assert_eq!(line.read("kept-rights").await["state"], "cancelled");
    }
    let ended = line.read("kept-rights").await;
    same_operation(&ended, &first);
    let _ = stranger.native.shutdown().await;
    let _ = operator.native.shutdown().await;
    line.close().await;
}

/// A backup taken in the middle of a call. A server started from the copy has
/// the same conversation, the same private messages for the same people and
/// the same operation, and nothing of the call: no connection, no Session and
/// no consultation that still waits. The original goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_started_from_a_backup_keeps_names_and_audiences_and_no_live_claim() {
    use connect_client::MessageDraft;
    use connect_protocol::messages::MessageAudience;
    use connect_store::Store;
    let mut line = Line::new().await;
    let command = line.consult("waiting-at-backup").await;
    let first = value(line.agent.native.transition(command.clone()).await.unwrap());
    assert_eq!(first["state"], "accepted");
    let cid = line.call.cid.clone();
    let directory = tempfile::tempdir().unwrap();
    let earlier = directory.path().join("earlier.sqlite3");
    let earlier = line.call.f.server.store.backup(&earlier).unwrap();
    line.agent
        .http
        .send_message(
            "private-send",
            &cid,
            "private-at-backup",
            MessageDraft::text(
                MessageAudience::Participants(vec![line.call.peer_participant.clone()]),
                "only for the caller",
            ),
        )
        .await
        .unwrap();
    let f = &line.call.f;
    let busy = f.server.service.canonical_runtime_snapshot().unwrap();
    assert!(busy.live_sessions > 0 && busy.connections > 0, "{busy:?}");

    let saved = directory.path().join("saved.sqlite3");
    let snapshot = f.server.store.backup(&saved).unwrap();
    assert!(Store::inspect_snapshot(&saved).unwrap() == snapshot);
    let bytes = std::fs::read(&saved).unwrap();
    let restored = directory.path().join("restored.sqlite3");
    // The digest is of the whole state: equal for equal state, and another one
    // for a message that only one person may read.
    assert!(f.server.store.backup(&restored).unwrap() == snapshot);
    assert_ne!(earlier.digest, snapshot.digest);
    // The installation's private file goes with every copy of its database.
    let private = connect_service::durable_installation_for_backup(&f.config.database)
        .unwrap()
        .unwrap();
    std::fs::copy(
        private,
        directory
            .path()
            .join("restored.sqlite3.durable-installation"),
    )
    .unwrap();

    let mut config = f.config.clone();
    config.database = restored;
    let copy = RunningCanonicalServer::start(config).await.unwrap();
    assert_eq!(
        copy.store.installation_id().unwrap(),
        f.server.store.installation_id().unwrap()
    );
    assert_ne!(copy.store.runtime_epoch(), f.server.store.runtime_epoch());
    let idle = copy.service.canonical_runtime_snapshot().unwrap();
    assert_eq!((idle.live_sessions, idle.connections), (0, 0), "{idle:?}");
    let at_copy = |credential: &str| {
        let mut config = canonical_http_config(f);
        config.endpoint = copy.http_address.unwrap();
        config.credential = credential.into();
        CanonicalHttpClient::open(config)
    };
    let mut agent = at_copy(&line.agent.credential).await.unwrap();
    // The same operation under the same record, and no longer waiting.
    let scope = line.scope();
    let ended = value(
        agent
            .operation_get("waiting-at-backup", scope.clone())
            .await
            .unwrap(),
    );
    assert_eq!(ended["record_id"], first["record_id"]);
    assert!(
        matches!(
            ended["state"].as_str(),
            Some("failed" | "interrupted" | "unknown")
        ),
        "the copy still holds the consultation: {ended}"
    );
    assert!(ended.get("result").is_none(), "{ended}");
    assert_eq!(
        value(agent.transition(command.clone()).await.unwrap()),
        ended
    );
    // A new one is not admitted: the copy has no call to consult in.
    let mut fresh = command.clone();
    fresh.operation_id = "asked-of-the-copy".into();
    let refused_there = agent.transition(fresh).await;
    assert!(
        matches!(&refused_there, Err(ClientError::Application(_))),
        "{refused_there:?}"
    );
    // The private message is there for the two people it belongs to.
    let whole = || serde_json::from_value(json!({"limit":100})).unwrap();
    for (credential, reads) in [
        (line.agent.credential.clone(), true),
        (line.call.f.peer.credential.clone(), true),
        (line.desk.config.credential.clone(), false),
    ] {
        let mut there = at_copy(&credential).await.unwrap();
        let mut here = replace_support::http_as(f, &credential).await;
        let there = there.history(&cid, whole()).await.unwrap().messages;
        let here = here.history(&cid, whole()).await.unwrap().messages;
        assert_eq!(
            there
                .iter()
                .filter(|m| m.msg_id.as_str() == "private-at-backup")
                .count(),
            usize::from(reads)
        );
        assert_eq!(value(&there), value(&here));
    }
    copy.shutdown().await.unwrap();

    // The backup is as it was, and the original call goes on waiting.
    assert_eq!(std::fs::read(&saved).unwrap(), bytes);
    assert!(Store::inspect_snapshot(&saved).unwrap() == snapshot);
    let still = line.call.f.server.service.canonical_runtime_snapshot();
    let still = still.unwrap();
    assert_eq!(
        (still.live_sessions, still.connections),
        (busy.live_sessions, busy.connections)
    );
    assert_eq!(line.read("waiting-at-backup").await, first);
    line.cancel_signed("waiting-at-backup").await;
    line.close().await;
}
