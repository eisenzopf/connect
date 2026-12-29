//! One installation seen by its server, by the Rust library that embeds Connect,
//! and by itself after a restart. Every command uses a public operation.
#![allow(clippy::unwrap_used)]
#[path = "support/agent_mcp_fixture.rs"]
mod agent;
use connect_client::{
    application::ApplicationClientConfig, canonical::CanonicalHttpClient, ClientError,
};
use connect_protocol::{
    conversations::CreateRequest,
    membership::*,
    messages::MessageDraft,
    provisioning::IdentityKind,
    session_control::{Action, Request},
    tasks::{
        TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope, TaskState,
    },
    Error, Operation, Outcome, Response, Result,
};
use connect_server::{config::ServerConfig, runtime::RunningServer};
use connect_service::Service;
use connect_store::{Scope, Store};
use std::{path::Path, sync::Arc};

struct Installation {
    _directory: tempfile::TempDir,
    /// `None` while the installation is closed.
    server: Option<RunningServer>,
    expires_at: i64,
    http: reqwest::Client,
    config: ServerConfig,
    /// Credential tokens for the wire, and their IDs for the library.
    owner: connect_client::ClientConfig,
    peer: connect_client::ClientConfig,
    guest: connect_client::ClientConfig,
    cid: String,
    /// The peer as a member of the room, and the member list they joined.
    peer_member: String,
    revision: u64,
}

fn payload<T: serde::de::DeserializeOwned>(kind: &str, value: serde_json::Value) -> T {
    serde_json::from_value(serde_json::json!({"type":kind,"payload":value})).unwrap()
}

async fn start(config: &ServerConfig) -> anyhow::Result<RunningServer> {
    RunningServer::start_local(config.clone(), Some("127.0.0.1:0".parse().unwrap()), false).await
}

impl Installation {
    async fn new() -> Self {
        let f = agent::Fixture::start().await;
        let issue = |c| f.issue_as_operator(c, Scope::operator());
        let (owner, peer, guest) = (issue(&f.agent), issue(&f.peer), issue(&f.foreign));
        let (config, expires_at) = (f.server_config(), f.expires_at);
        let (_directory, server) = f.into_installation();
        let mut this = Self {
            _directory,
            server: Some(server),
            expires_at,
            config,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            owner,
            peer,
            guest,
            cid: String::new(),
            peer_member: String::new(),
            revision: 0,
        };
        let mut request = CreateRequest::persistent(vec![this.peer.identity_id.clone()]);
        request.tenant_id = Some("tnt_default".into());
        let mut client = this.client(&this.owner).await;
        this.cid = client
            .create_conversation("room", request)
            .await
            .unwrap()
            .id;
        let members = Operation::MembershipSnapshot {
            conversation_id: this.cid.clone(),
        };
        let Ok(Outcome::MembershipSnapshot(members)) = this.post(&this.owner, &members).await
        else {
            panic!("no members")
        };
        this.revision = members.revision;
        this.peer_member = members
            .participants
            .into_iter()
            .find(|p| p.identity_id == this.peer.identity_id)
            .unwrap()
            .participant_id;
        this
    }

    fn address(&self) -> std::net::SocketAddr {
        self.server.as_ref().unwrap().http_address.unwrap()
    }

    async fn client(&self, caller: &connect_client::ClientConfig) -> CanonicalHttpClient {
        CanonicalHttpClient::open(ApplicationClientConfig {
            endpoint: self.address(),
            credential: caller.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: caller.timeout_ms,
        })
        .await
        .unwrap()
    }

    /// Ask the running server over HTTP. Messages, calls and members have their
    /// own signed commands. Every other operation has one common address.
    async fn post(
        &self,
        caller: &connect_client::ClientConfig,
        operation: &Operation,
    ) -> Result<Outcome> {
        let answer = match operation {
            Operation::SessionControl { request } => {
                let mut client = self.client(caller).await;
                client.session_command(request.clone()).await
            }
            Operation::Send {
                request_id,
                conversation_id,
                message,
            } => {
                let id = message.msg_id.clone().unwrap();
                let mut client = self.client(caller).await;
                client
                    .send_message(request_id, conversation_id, &id, message.clone())
                    .await
                    .map(|sent| Outcome::Accepted {
                        receipt: Some(sent.receipt),
                        request_id: sent.request_id,
                        message_id: sent.message_id,
                        conversation_id: sent.conversation_id,
                    })
            }
            Operation::Membership { request } => {
                let change = match &request.change {
                    MembershipAction::Add {
                        identity_id,
                        kind,
                        role,
                    } => payload(
                        "conversation.participant.add",
                        serde_json::json!({"identity_id":identity_id,"kind":kind,"role":role}),
                    ),
                    MembershipAction::Remove {
                        participant_id,
                        reason,
                    } => payload(
                        "conversation.participant.remove",
                        serde_json::json!({"participant_id":participant_id,"reason":reason}),
                    ),
                    other => panic!("no command for {other:?}"),
                };
                let mut client = self.client(caller).await;
                client
                    .participant_change(
                        &request.conversation_id,
                        &request.operation_id,
                        Some(request.expected_revision),
                        change,
                    )
                    .await
                    .map(Outcome::Membership)
            }
            _ => {
                let address = self.address();
                return self
                    .http
                    .post(format!("http://{address}/v1/operations"))
                    .bearer_auth(&caller.credential)
                    .json(operation)
                    .send()
                    .await
                    .unwrap()
                    .json::<Response>()
                    .await
                    .unwrap()
                    .result;
            }
        };
        answer.map_err(|error| match error {
            ClientError::Application(error) => error,
            other => panic!("{operation:?}: {other:?}"),
        })
    }

    async fn stop(&mut self) {
        self.server.take().unwrap().shutdown().await.unwrap();
    }

    async fn start(&mut self) {
        self.server = Some(start(&self.config).await.unwrap());
    }

    async fn restart(&mut self) {
        self.stop().await;
        self.start().await;
    }

    fn task(&self, id: &str) -> Operation {
        task(TaskCommand::Create {
            request_id: id.into(),
            definition: TaskDefinition {
                conversation_id: self.cid.clone(),
                scope: TaskScope {
                    sms_enrollments: vec![],
                    operations: vec![TaskPermission::Send],
                    recipients: vec![self.peer.identity_id.clone()],
                },
                // Fixed for the installation, so that a retry is the same request.
                expires_at: self.expires_at,
                initiating_event_id: None,
            },
        })
    }

    fn invite(&self, id: &str) -> Operation {
        self.call(
            id,
            Action::Invite {
                participants: vec![self.peer_member.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: serde_json::json!({"audio":["g.711-mu"]}),
            },
        )
    }

    fn call(&self, id: &str, action: Action) -> Operation {
        self.call_at("the-call", id, None, action)
    }

    fn call_at(&self, session: &str, id: &str, revision: Option<u64>, action: Action) -> Operation {
        Operation::SessionControl {
            request: Request {
                operation_id: id.into(),
                conversation_id: self.cid.clone(),
                session_id: session.into(),
                by_participant: None,
                expected_revision: revision,
                action,
            },
        }
    }

    fn member(&self, id: &str, expected_revision: u64, change: MembershipAction) -> Operation {
        Operation::Membership {
            request: MembershipRequest {
                operation_id: id.into(),
                conversation_id: self.cid.clone(),
                expected_revision,
                change,
            },
        }
    }

    fn send(&self, id: &str) -> Operation {
        let mut message = MessageDraft::text_all(id);
        message.msg_id = Some(id.into());
        Operation::Send {
            request_id: format!("send-{id}"),
            conversation_id: self.cid.clone(),
            message,
        }
    }
}

fn task(command: TaskCommand) -> Operation {
    Operation::Task {
        request: Box::new(TaskRequest::new(command)),
    }
}

fn full(outcome: &Result<Outcome>) -> bool {
    matches!(outcome, Err(Error { code, .. }) if code == "capacity-exceeded")
}

/// Create tasks until the journal cannot promise another one its end.
async fn fill(room: &Installation) {
    for n in 0..400 {
        let result = room
            .post(&room.owner, &room.task(&format!("fill-{n}")))
            .await;
        if full(&result) {
            return;
        }
        result.unwrap();
    }
    panic!("the journal limit was never reached");
}

/// ALIGN-050. Tasks and Sessions draw on one journal capacity. Two writers that
/// arrive together cannot both have the last of it. What was promised to
/// each is still there after a restart, with the journal full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_and_a_session_written_together_share_one_capacity() {
    const LIMIT: u64 = 100;
    // Equal installations use equal capacity. One of them measures the limit
    // at which a call just fits, with its answer, its departures and its end.
    // A task needs less, so at that limit either fits and both do not.
    let mut alone = Installation::new().await;
    alone.config.limits.journal_events = LIMIT;
    alone.restart().await;
    fill(&alone).await;
    let mut limit = LIMIT;
    while let Err(error) = alone.post(&alone.owner, &alone.invite("call")).await {
        assert_eq!(error.code, "capacity-exceeded");
        limit += 1;
        assert!(limit < LIMIT + 40, "a call never fits");
        alone.config.limits.journal_events = limit;
        alone.restart().await;
    }
    assert!(limit > LIMIT + 1, "a call needs more room than a task");
    let second = alone.post(&alone.owner, &alone.task("racing")).await;
    assert!(full(&second), "{second:?}");
    alone.stop().await;

    let mut room = Installation::new().await;
    room.config.limits.journal_events = LIMIT;
    room.restart().await;
    fill(&room).await;
    // A restart is recorded as well, so both have the same number of them.
    for next in LIMIT + 1..=limit {
        room.config.limits.journal_events = next;
        room.restart().await;
    }
    let (create, invite) = (room.task("racing"), room.invite("call"));
    let ready = tokio::sync::Barrier::new(2);
    let (created, invited) = tokio::join!(
        async {
            ready.wait().await;
            room.post(&room.owner, &create).await
        },
        async {
            ready.wait().await;
            room.post(&room.owner, &invite).await
        }
    );
    assert_ne!(created.is_ok(), invited.is_ok(), "one writer must win");
    let (winner, original, loser) = if created.is_ok() {
        assert!(full(&invited), "{invited:?}");
        (&create, created, &invite)
    } else {
        assert!(full(&created), "{created:?}");
        (&invite, invited, &create)
    };
    for restart in [false, true] {
        if restart {
            room.restart().await;
        }
        assert_eq!(room.post(&room.owner, winner).await, original);
        assert!(full(&room.post(&room.owner, loser).await));
    }
    // Given just enough room, the refused request goes through under its own
    // name, and nothing more fits.
    let later = loop {
        room.config.limits.journal_events += 1;
        assert!(room.config.limits.journal_events < limit + 40);
        room.restart().await;
        let later = room.post(&room.owner, loser).await;
        if !full(&later) {
            break later;
        }
    };
    assert!(later.is_ok(), "{later:?}");
    assert!(full(&room.post(&room.owner, &room.task("extra")).await));
    room.restart().await;
    assert_eq!(room.post(&room.owner, loser).await, later);

    // Both ends were paid for in advance.
    let Ok(Outcome::Task(racing)) = room.post(&room.owner, &create).await else {
        panic!("missing task")
    };
    let TaskOutcome::Record(racing) = *racing else {
        panic!("missing task")
    };
    let cancelled = room
        .post(
            &room.owner,
            &task(TaskCommand::Cancel {
                request_id: "cancel".into(),
                task_id: racing.id,
                reason: None,
            }),
        )
        .await;
    assert!(
        matches!(&cancelled, Ok(Outcome::Task(t)) if matches!(&**t, TaskOutcome::Record(t) if t.state == TaskState::Cancelled)),
        "{cancelled:?}"
    );
    let withdraw = room.call(
        "withdraw",
        Action::Cancel {
            reason_code: 1000,
            reason: "finished".into(),
        },
    );
    let withdrawn = room.post(&room.owner, &withdraw).await;
    assert!(
        matches!(&withdrawn, Ok(Outcome::SessionDecision(d)) if d.state == "cancelled"),
        "{withdrawn:?}"
    );
    room.stop().await;
}

/// The call's revision in any answer to a call command.
fn call_revision(outcome: &Result<Outcome>) -> u64 {
    fn find(value: &serde_json::Value) -> Option<u64> {
        match value {
            serde_json::Value::Object(map) => map
                .get("topology_revision")
                .and_then(|v| v.as_u64())
                .or_else(|| map.values().find_map(find)),
            serde_json::Value::Array(items) => items.iter().find_map(find),
            _ => None,
        }
    }
    let value = serde_json::to_value(outcome.as_ref().unwrap()).unwrap();
    find(&value).unwrap_or_else(|| panic!("no call revision in {value}"))
}

/// ALIGN-050. With the journal full a new call is refused before it is saved.
/// A call that already rings can still be answered, left and ended, because
/// its invitation reserved that room, and the same holds after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_journal_refuses_a_new_call_but_never_an_answer_or_an_end() {
    for restart in [false, true] {
        let mut room = Installation::new().await;
        room.config.limits.journal_events = 100;
        room.restart().await;
        let invited = room.post(&room.owner, &room.invite("call")).await;
        assert!(invited.is_ok(), "{invited:?}");
        fill(&room).await;
        if restart {
            room.restart().await;
        }
        let voice = || serde_json::json!({"audio":["g.711-mu"]});
        let other = room.call_at(
            "another-call",
            "other",
            None,
            Action::Invite {
                participants: vec![room.peer_member.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: voice(),
            },
        );
        for _ in 0..2 {
            assert!(full(&room.post(&room.owner, &other).await));
            assert!(full(&room.post(&room.owner, &room.send("no-room")).await));
            assert!(full(&room.post(&room.owner, &room.task("no-room")).await));
        }
        // The refused call left nothing behind: the first call is as it was.
        assert_eq!(room.post(&room.owner, &room.invite("call")).await, invited);

        let accept = room.call_at(
            "the-call",
            "answer",
            Some(call_revision(&invited)),
            Action::Accept {
                capabilities: voice(),
            },
        );
        let accepted = room.post(&room.peer, &accept).await;
        assert!(accepted.is_ok(), "{accepted:?}");
        if restart {
            room.restart().await;
            assert_eq!(room.post(&room.peer, &accept).await, accepted);
        }
        // A change to a call that goes on is not owed any room. Role changes
        // cannot make a full journal grow: one is refused, at the latest once
        // the few rows left are used, and leaves the call as it was.
        let mut current = call_revision(&accepted);
        let mut refused = false;
        for n in 0..12 {
            let role = room.call_at(
                "the-call",
                &format!("role-{n}"),
                Some(current),
                Action::Role {
                    participant_id: room.peer_member.clone(),
                    role: if n % 2 == 0 { "observer" } else { "speaker" }.into(),
                },
            );
            let changed = room.post(&room.owner, &role).await;
            if full(&changed) {
                assert!(full(&room.post(&room.owner, &role).await));
                refused = true;
                break;
            }
            current = call_revision(&changed);
        }
        assert!(refused, "role changes were never refused");
        let leave = room.call_at(
            "the-call",
            "leave",
            Some(current),
            Action::Leave {
                participant_id: room.peer_member.clone(),
            },
        );
        let left = room.post(&room.peer, &leave).await;
        assert!(left.is_ok(), "{left:?}");
        let end = room.call_at(
            "the-call",
            "end",
            Some(call_revision(&left)),
            Action::End {
                reason_code: 200,
                reason: "finished".into(),
            },
        );
        let ended = room.post(&room.owner, &end).await;
        assert!(ended.is_ok(), "{ended:?}");
        // What the call gave back is not free room: the journal stays full.
        assert!(full(&room.post(&room.owner, &other).await));
        room.stop().await;
    }
}

/// The library opens the installation the way an embedding program does.
async fn library(config: &ServerConfig) -> Arc<Service> {
    library_and_store(config).await.0
}

async fn library_and_store(config: &ServerConfig) -> (Arc<Service>, Arc<Store>) {
    let store = Arc::new(Store::open(&config.database, config.limits.clone()).unwrap());
    let (service, _core) = Service::connector_host(
        store.clone(),
        Default::default(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    service.activate_session_journal().await.unwrap();
    (service, store)
}

/// Recipient rows of every call fact in the installation's file.
fn call_rows(config: &ServerConfig) -> u64 {
    let c = rusqlite::Connection::open(&config.database).unwrap();
    c.query_row(
        "SELECT count(*) FROM durable_journal_deliveries d
         JOIN durable_journal_facts f ON f.seq=d.seq WHERE f.subject_kind IN (7,8)",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// ALIGN-050. What calls hold of the installation's capacity is one count:
/// every recipient row that is saved, what a live call may still write, and
/// one receipt per command. A restart derives the same numbers from the
/// journal. An answer uses its invitation's reservation, and an ended call
/// holds nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_room_that_calls_hold_is_counted_once_and_survives_a_restart() {
    // The invitation reserves the most. The answer and the departure are each
    // counted against that reservation, and the end gives the rest back.
    let talked = ledger_after(&["invite", "answer", "leave", "end"]).await;
    for pair in talked.windows(2) {
        assert!(pair[0].0 > pair[1].0 && pair[0].1 > pair[1].1, "{talked:?}");
    }
    assert_eq!(talked[3], (0, 0), "{talked:?}");
    // An invitation that is declined or withdrawn gives its room back too.
    let declined = ledger_after(&["invite", "reject"]).await;
    assert_eq!(declined[1], (0, 0), "{declined:?}");
    // Changes to a call that goes on are counted row for row as well, and
    // leave what was promised for its answers and its end as it was.
    let changed = ledger_after(&["invite", "answer", "role", "role-back", "leave", "end"]).await;
    assert_eq!(changed[1], talked[1], "{changed:?}");
    assert_eq!(changed[2], changed[1], "{changed:?}");
    assert!(changed[3].0 >= changed[2].0, "{changed:?}");
    assert_eq!(changed[5], (0, 0), "{changed:?}");
    // A member who is removed from the Conversation during a call gives
    // back what the call held for them, at once and not only at a restart.
    let removed = ledger_after(&["invite", "answer", "remove"]).await;
    assert!(
        removed[2].0 < removed[1].0 && removed[2].1 < removed[1].1,
        "{removed:?}"
    );
    let unanswered = ledger_after(&["invite", "remove"]).await;
    assert!(
        unanswered[1].0 < unanswered[0].0 && unanswered[1].1 < unanswered[0].1,
        "{unanswered:?}"
    );
    let withdrawn = ledger_after(&["invite", "cancel"]).await;
    assert_eq!(withdrawn[1], (0, 0), "{withdrawn:?}");
    assert_eq!(talked[0], declined[0]);
    assert_eq!(talked[0], withdrawn[0]);
}

/// Run one call through the library, with a restart before every command,
/// and return what the call still holds (rows, receipts) after each.
async fn ledger_after(script: &[&'static str]) -> Vec<(u64, u64)> {
    let mut room = Installation::new().await;
    room.stop().await;
    let voice = || serde_json::json!({"audio":["g.711-mu"]});
    let mut revision = None;
    // (saved rows, promised rows, kept receipts, promised receipts)
    let mut before = None;
    let mut promised = Vec::new();
    let mut kept = 0;
    for (step, name) in script.iter().copied().enumerate() {
        let mut member = None;
        let (caller, action) = match name {
            "invite" => (
                &room.owner,
                Action::Invite {
                    participants: vec![room.peer_member.clone()],
                    medium: "voice".into(),
                    intent: "conference".into(),
                    capabilities: voice(),
                },
            ),
            "answer" => (
                &room.peer,
                Action::Accept {
                    capabilities: voice(),
                },
            ),
            "reject" => (
                &room.peer,
                Action::Reject {
                    reason_code: 603,
                    reason: "declined".into(),
                },
            ),
            "role" => (
                &room.owner,
                Action::Role {
                    participant_id: room.peer_member.clone(),
                    role: "observer".into(),
                },
            ),
            "role-back" => (
                &room.owner,
                Action::Role {
                    participant_id: room.peer_member.clone(),
                    role: "speaker".into(),
                },
            ),
            "leave" => (
                &room.peer,
                Action::Leave {
                    participant_id: room.peer_member.clone(),
                },
            ),
            "cancel" => (
                &room.owner,
                Action::Cancel {
                    reason_code: 1000,
                    reason: "finished".into(),
                },
            ),
            "end" => (
                &room.owner,
                Action::End {
                    reason_code: 200,
                    reason: "finished".into(),
                },
            ),
            // Not a call command: the member list changes under the call.
            "remove" => {
                member = Some(room.member(
                    "remove-peer",
                    room.revision,
                    MembershipAction::Remove {
                        participant_id: room.peer_member.clone(),
                        reason: Some("finished".into()),
                    },
                ));
                (
                    &room.owner,
                    Action::End {
                        reason_code: 0,
                        reason: String::new(),
                    },
                )
            }
            other => panic!("unknown step {other}"),
        };
        let (library, store) = library_and_store(&room.config).await;
        let start = store.session_capacity_for_test();
        let rows = call_rows(&room.config);
        // The restart found what the last process counted.
        if let Some(last) = before {
            assert_eq!(start, last, "after a restart, before {name}");
        }
        let call = member.is_none();
        let command = member.unwrap_or_else(|| room.call_at("the-call", name, revision, action));
        let answer = library
            .execute(caller.credential_id.clone(), command.clone())
            .await;
        assert!(answer.is_ok(), "{name}: {answer:?}");
        if call && step + 1 < script.len() {
            revision = Some(call_revision(&answer));
        }
        // One receipt for each call command, none for anything else.
        kept += u64::from(call);
        // The member list answers first; the call hears of it right after.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !call
            && store.session_capacity_for_test().1 >= start.1
            && std::time::Instant::now() < until
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let now = store.session_capacity_for_test();
        // Each new row is counted exactly once. A change to the member list
        // saves rows of its own beside the call's; the restart before the
        // next step, or after the last, compares those with the journal.
        if call {
            assert_eq!(
                now.0 - start.0,
                call_rows(&room.config) - rows,
                "rows of {name}"
            );
        }
        assert_eq!(now.2, kept, "receipts after {name}");
        // A repeated command is the same answer and costs nothing.
        assert_eq!(
            library.execute(caller.credential_id.clone(), command).await,
            answer
        );
        assert_eq!(store.session_capacity_for_test(), now, "replay of {name}");
        promised.push((now.1, now.3));
        before = Some(now);
        library.drain_canonical_runtime().await.unwrap();
    }
    // After the last step too, however the call ended: the restart derives
    // from the journal what the process before it had counted.
    let (library, store) = library_and_store(&room.config).await;
    assert_eq!(
        Some(store.session_capacity_for_test()),
        before,
        "after the last restart"
    );
    library.drain_canonical_runtime().await.unwrap();
    promised
}

fn revision(outcome: &Result<Outcome>) -> u64 {
    match outcome {
        Ok(Outcome::Membership(MembershipOutcome::Participant { revision, .. })) => *revision,
        other => panic!("expected a member change, got {other:?}"),
    }
}

/// ALIGN-036. The library and the server write one member list. Each starts on
/// what the other left: the same members, revision, calls and answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_library_and_the_server_continue_one_membership_after_restarts() {
    let mut room = Installation::new().await;
    let add = room.member(
        "add-guest",
        room.revision,
        MembershipAction::Add {
            identity_id: room.guest.identity_id.clone(),
            kind: IdentityKind::Human,
            role: "guest".into(),
        },
    );
    let added = room.post(&room.owner, &add).await;
    let Ok(Outcome::Membership(MembershipOutcome::Participant { participant, .. })) = &added else {
        panic!("{added:?}")
    };
    let guest = participant.participant_id.clone();
    let invite = room.invite("call");
    let invited = room.post(&room.owner, &invite).await;
    assert!(invited.is_ok(), "{invited:?}");
    let remove = room.member(
        "remove-guest",
        revision(&added),
        MembershipAction::Remove {
            participant_id: guest,
            reason: Some("finished".into()),
        },
    );
    room.stop().await;

    let mut removed = None;
    for _ in 0..2 {
        let library = library(&room.config).await;
        let run = |caller: &connect_client::ClientConfig, operation: &Operation| {
            library.execute(caller.credential_id.clone(), operation.clone())
        };
        // Answers of the server, given again by the library. A repeated
        // request for a member who has left is refused on either side.
        let again = run(&room.owner, &add).await;
        match removed {
            None => assert_eq!(again, added),
            Some(_) => assert_eq!(again.unwrap_err().code, "forbidden"),
        }
        assert_eq!(run(&room.owner, &invite).await, invited);
        let result = run(&room.owner, &remove).await;
        assert!(revision(&result) > revision(&added));
        assert_eq!(removed.get_or_insert(result.clone()), &result);
        let refused = run(&room.guest, &room.send("from-guest")).await;
        assert_eq!(refused.unwrap_err().code, "forbidden");
        library.drain_canonical_runtime().await.unwrap();
    }
    let removed = removed.unwrap();

    for _ in 0..2 {
        room.start().await;
        let again = room.post(&room.owner, &add).await;
        assert_eq!(again.unwrap_err().code, "forbidden");
        assert_eq!(room.post(&room.owner, &remove).await, removed);
        assert_eq!(room.post(&room.owner, &invite).await, invited);
        let refused = room.post(&room.guest, &room.send("from-guest")).await;
        assert_eq!(refused.unwrap_err().code, "forbidden");
        // A change made for the list before the library's change is stale.
        let stale = room.member(
            "stale",
            revision(&added),
            MembershipAction::Add {
                identity_id: room.guest.identity_id.clone(),
                kind: IdentityKind::Human,
                role: "guest".into(),
            },
        );
        assert_eq!(
            room.post(&room.owner, &stale).await.unwrap_err().code,
            "conflict"
        );
        room.stop().await;
    }
}

fn copy(from: &Path, to: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let name = |p: &Path| std::path::PathBuf::from(format!("{}{suffix}", p.display()));
        let _ = std::fs::remove_file(name(to));
        if name(from).exists() {
            std::fs::copy(name(from), name(to)).unwrap();
        }
    }
}

/// ALIGN-052. Messages, tasks, calls and member changes share one history. If a
/// recipient is missing from it, or it holds something this version does
/// not know, the server does not start on it. Repaired, it serves again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_mixed_history_is_refused_before_the_server_listens() {
    let mut room = Installation::new().await;
    let commands = [
        room.send("hello"),
        room.task("task"),
        room.invite("call"),
        room.member(
            "add-guest",
            room.revision,
            MembershipAction::Add {
                identity_id: room.guest.identity_id.clone(),
                kind: IdentityKind::Human,
                role: "guest".into(),
            },
        ),
        room.send("goodbye"),
    ];
    let mut originals = Vec::new();
    for command in &commands {
        originals.push(room.post(&room.owner, command).await);
        assert!(originals.last().unwrap().is_ok(), "{originals:?}");
    }
    room.stop().await;
    let database = room.config.database.clone();
    let sound = database.with_extension("sound");
    copy(&database, &sound);
    let kinds: Vec<(i64, i64, i64)> = {
        let c = rusqlite::Connection::open(&database).unwrap();
        let mut q = c
            .prepare(
                "SELECT f.subject_kind,max(f.seq),
                        (SELECT count(*) FROM durable_journal_deliveries d WHERE d.seq=max(f.seq))
                 FROM durable_journal_facts f GROUP BY f.subject_kind",
            )
            .unwrap();
        let rows = q
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap();
        rows.map(|r| r.unwrap()).collect()
    };
    let mut served = Vec::new();
    for (kind, seq, deliveries) in &kinds {
        let mut damages = vec![(
            "unknown",
            format!("UPDATE durable_journal_facts SET subject_kind=9999 WHERE seq={seq}"),
        )];
        if *deliveries != 0 {
            damages.push((
                "missing",
                format!(
                    "DELETE FROM durable_journal_deliveries WHERE seq={seq} AND recipient_k=
                     (SELECT max(recipient_k) FROM durable_journal_deliveries WHERE seq={seq})"
                ),
            ));
        }
        for (what, sql) in damages {
            copy(&sound, &database);
            let c = rusqlite::Connection::open(&database).unwrap();
            assert_eq!(c.execute(&sql, []).unwrap(), 1);
            drop(c);
            if let Ok(server) = start(&room.config).await {
                served.push((*kind, what));
                server.shutdown().await.unwrap();
            }
        }
    }
    copy(&sound, &database);
    room.start().await;
    for (command, original) in commands.iter().zip(&originals) {
        assert_eq!(&room.post(&room.owner, command).await, original);
    }
    room.stop().await;
    assert_eq!(served, [], "a damaged history was served");
}

#[path = "installation_restart/ended_calls.rs"]
mod ended_calls;
