#![recursion_limit = "256"]
//! What the review app and the first review-loop example of gates 1, 4 and 5
//! proved, on today's server: the installed `connect` program, an installation
//! made by its own `init`, and only the public client crate.
//!
//! Every assertion names the acceptance sentence it stands for:
//! A4-11 "An independent public-SDK app initiates a review and answers another
//! participant's independent request. Artifact access, reply correlation,
//! restart, denials and one observable business effect pass."
//! A5-03 "The separate review app uses only public interfaces to ask for a
//! decision and answer an incoming request. The developer installs it without
//! editing Connect internals. Restart both processes; recover the inbox and
//! preserve one logical business effect and reply."
//! Gate 1 A6 "Offline catch-up, pagination and app-owned action deduplication".
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::STANDARD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient},
    conversations::CreateRequest,
    sdk::{self, Client, ConversationPolicy, MutationOptions, NonEmpty, RequestOptions},
    MessageDraft,
};
use connect_protocol::{
    messages::{AttachmentRef, MessageAudience},
    Operation, Outcome,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};

#[path = "support/installed_program.rs"]
mod installed_program;
use installed_program::Installed;

const TENANT: &str = "tnt_default";
const DRAFT: &[u8] = b"Release note, second draft: calls now continue on a phone.\n";

// ---------------------------------------------------------------------------
// The review app. It holds two public clients and one file of its own. It
// never sees Connect's database, its server settings or another credential.
// ---------------------------------------------------------------------------

#[derive(Default, Serialize, Deserialize)]
struct Ledger {
    review_room: Option<String>,
    question: Option<String>,
    /// Journal cursor per conversation, saved after the work on it was saved.
    cursors: BTreeMap<String, String>,
    /// Question message to the decision taken on it.
    decisions: BTreeMap<String, String>,
    /// Request message to its ticket.
    tickets: BTreeMap<String, String>,
    refused: BTreeSet<String>,
    unrelated: BTreeSet<String>,
}

struct ReviewApp {
    signed: CanonicalClient,
    files: ApplicationClient,
    path: PathBuf,
    ledger: Ledger,
    me: String,
    reviewer: String,
    /// The app's own policy: whose requests it takes.
    contacts: Vec<String>,
}

fn sha(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn room(identities: Vec<String>) -> CreateRequest {
    let mut request = CreateRequest::persistent(identities);
    request.tenant_id = Some(TENANT.into());
    request
}

fn text(body: &str, reply_to: Option<&str>) -> MessageDraft {
    let mut draft = MessageDraft::text_all(body);
    draft.in_reply_to_msg = reply_to.map(str::to_owned);
    draft
}

async fn file(client: &mut ApplicationClient, operation: Operation) -> Result<Outcome, String> {
    client
        .execute(operation.try_into().unwrap())
        .await
        .map_err(|error| format!("{error:?}"))
}

/// Read one file whole and check it against what Connect says about it.
async fn read_file(
    client: &mut ApplicationClient,
    conversation: &str,
    id: &str,
) -> Result<Vec<u8>, String> {
    let Outcome::ArtifactChunk(chunk) = file(
        client,
        Operation::ArtifactGet {
            conversation_id: conversation.into(),
            artifact_id: id.into(),
            offset: 0,
            limit: 32768,
        },
    )
    .await?
    else {
        return Err("no file bytes".into());
    };
    let bytes = STANDARD.decode(&chunk.data).map_err(|e| e.to_string())?;
    assert!(chunk.eof);
    assert_eq!(chunk.artifact.size, bytes.len() as u64);
    assert_eq!(chunk.artifact.sha256, sha(&bytes));
    Ok(bytes)
}

/// Every message of a conversation as the caller may read it, oldest first.
async fn messages(client: &mut CanonicalClient, conversation: &str) -> Vec<Value> {
    let page = client
        .history(
            conversation,
            serde_json::from_value(json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap();
    assert!(page.messages.len() < 100, "one page holds this test");
    page.messages
        .iter()
        .map(|message| serde_json::to_value(message).unwrap())
        .collect()
}

fn with_body<'a>(all: &'a [Value], body: &str) -> Vec<&'a Value> {
    all.iter().filter(|m| m["body"] == body).collect()
}

impl ReviewApp {
    async fn open(installed: &Installed, path: &Path, reviewer: &str, contacts: &[&str]) -> Self {
        let config = installed.signed("reviews");
        let ledger = match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
            Err(_) => Ledger::default(),
        };
        Self {
            me: config.identity_id.clone(),
            signed: CanonicalClient::open(config).await.unwrap(),
            files: ApplicationClient::open(installed.application("reviews"))
                .await
                .unwrap(),
            path: path.into(),
            ledger,
            reviewer: reviewer.into(),
            contacts: contacts.iter().map(|v| (*v).to_owned()).collect(),
        }
    }

    fn save(&self) {
        let next = self.path.with_extension("next");
        std::fs::write(&next, serde_json::to_vec_pretty(&self.ledger).unwrap()).unwrap();
        std::fs::rename(next, &self.path).unwrap();
    }

    async fn cursor(&mut self, conversation: &str) -> String {
        self.signed
            .conversation_snapshot(conversation, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .cursor
    }

    /// Ask the reviewer for a decision on a draft. Every step has a fixed ID,
    /// so asking again after an interruption creates nothing twice.
    async fn ask(&mut self, draft: &[u8]) -> String {
        let created = self
            .signed
            .create_conversation("review-room", room(vec![self.reviewer.clone()]))
            .await
            .unwrap();
        let reviewer = created
            .participants
            .iter()
            .find(|p| p.identity_id == self.reviewer)
            .unwrap()
            .participant_id
            .clone();
        let cid = created.id;
        if !self.ledger.cursors.contains_key(&cid) {
            let cursor = self.cursor(&cid).await;
            self.ledger.cursors.insert(cid.clone(), cursor);
        }
        self.ledger.review_room = Some(cid.clone());
        self.save();
        let Outcome::Artifact(begun) = file(
            &mut self.files,
            Operation::ArtifactBegin {
                request_id: "review-draft.begin".into(),
                conversation_id: cid.clone(),
                name: "draft.txt".into(),
                media_type: "text/plain".into(),
                size: draft.len() as u64,
                sha256: sha(draft),
                to: MessageAudience::Participants(vec![reviewer]),
                expires_at: None,
            },
        )
        .await
        .unwrap() else {
            panic!("file")
        };
        file(
            &mut self.files,
            Operation::ArtifactAppend {
                request_id: "review-draft.bytes".into(),
                conversation_id: cid.clone(),
                artifact_id: begun.id.clone(),
                offset: 0,
                data: STANDARD.encode(draft),
            },
        )
        .await
        .unwrap();
        file(
            &mut self.files,
            Operation::ArtifactFinish {
                request_id: "review-draft.finish".into(),
                conversation_id: cid.clone(),
                artifact_id: begun.id.clone(),
            },
        )
        .await
        .unwrap();
        let mut question = text(
            &format!(
                "Please decide on this draft: approve or reject. sha256 {}",
                sha(draft)
            ),
            None,
        );
        question.attachments = vec![AttachmentRef {
            id: begun.id,
            content_type: "text/plain".into(),
            size_bytes: draft.len() as u64,
        }];
        self.signed
            .send_message("review-question", &cid, "review-question-1", question)
            .await
            .unwrap();
        self.ledger.question = Some("review-question-1".into());
        self.save();
        cid
    }

    /// Message IDs that the journal holds after the saved cursor, and the
    /// cursor behind them.
    async fn news(&mut self, conversation: &str, after: &str) -> (Vec<String>, String) {
        let (mut ids, mut cursor) = (Vec::new(), after.to_owned());
        loop {
            let batch = self
                .signed
                .subscribe_conversation(
                    conversation,
                    serde_json::from_value(json!({"after":cursor,"live":false,"limit":10}))
                        .unwrap(),
                )
                .await
                .unwrap();
            for frame in batch
                .frames
                .iter()
                .filter(|f| f.kind() == "conversation.event")
            {
                let event = &frame.original()["payload"]["data"]["data"];
                if event["kind"] == "message" {
                    ids.push(event["data"]["id"].as_str().unwrap().to_owned());
                }
            }
            let details = batch.ack().unwrap().details.clone().unwrap();
            assert_eq!(details["resync_required"], false);
            cursor = details["cursor"].as_str().unwrap().to_owned();
            if details["has_more"] != true {
                return (ids, cursor);
            }
        }
    }

    /// Read what arrived and act on it. With `stop_before_saving` the app
    /// stops right after its first effect left for Connect and before it
    /// saved anything: what a process that died at that point leaves behind.
    async fn work(&mut self, stop_before_saving: bool) -> bool {
        let list = self
            .signed
            .list_conversations(Default::default())
            .await
            .unwrap();
        for conversation in list.conversations {
            let cid = conversation.id.clone();
            let all = messages(&mut self.signed, &cid).await;
            let (new, cursor) = match self.ledger.cursors.get(&cid).cloned() {
                Some(after) => self.news(&cid, &after).await,
                // A conversation somebody else opened: everything in it is new.
                None => {
                    let cursor = self.cursor(&cid).await;
                    let ids = all
                        .iter()
                        .map(|m| m["msg_id"].as_str().unwrap().to_owned())
                        .collect();
                    (ids, cursor)
                }
            };
            for id in new {
                let message = all.iter().find(|m| m["msg_id"] == id.as_str()).unwrap();
                let sender = conversation
                    .participants
                    .iter()
                    .find(|p| message["from"] == p.participant_id.as_str())
                    .map(|p| p.identity_id.clone())
                    .unwrap();
                if sender == self.me {
                    continue;
                }
                let body = message["body"].as_str().unwrap();
                let in_review = self.ledger.review_room.as_deref() == Some(cid.as_str());
                let answers_question = self.ledger.question.is_some()
                    && message["in_reply_to_msg"].as_str() == self.ledger.question.as_deref();
                if in_review && answers_question && sender == self.reviewer {
                    let question = self.ledger.question.clone().unwrap();
                    if self.ledger.decisions.contains_key(&question) {
                        continue;
                    }
                    // The business effect: one confirmation under an ID made
                    // from the question, then the decision in the ledger.
                    self.signed
                        .send_message(
                            &format!("confirm-{question}"),
                            &cid,
                            &format!("confirmation-{question}"),
                            text(&format!("Recorded your decision: {body}"), Some(&id)),
                        )
                        .await
                        .unwrap();
                    if stop_before_saving {
                        return true;
                    }
                    self.ledger.decisions.insert(question, body.to_owned());
                } else if !in_review && body.starts_with("request:") {
                    if !self.contacts.contains(&sender)
                        || !body.starts_with("request: please review")
                    {
                        self.ledger.refused.insert(id.clone());
                    } else if !self.ledger.tickets.contains_key(&id) {
                        let ticket = format!("ticket-{}", self.ledger.tickets.len() + 1);
                        self.signed
                            .send_message(
                                &format!("answer-{id}"),
                                &cid,
                                &format!("answer-to-{id}"),
                                text(&format!("Accepted as {ticket}"), Some(&id)),
                            )
                            .await
                            .unwrap();
                        self.ledger.tickets.insert(id.clone(), ticket);
                    }
                } else {
                    self.ledger.unrelated.insert(id.clone());
                }
                self.save();
            }
            self.ledger.cursors.insert(cid, cursor);
            self.save();
        }
        false
    }

    fn close(self) {
        self.signed.close();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_public_sdk_app_asks_for_a_decision_answers_a_request_and_keeps_one_effect_after_both_restart(
) {
    let mut installed = Installed::start().await;
    let reviewer_config = installed.signed("agent");
    let reviewer_id = reviewer_config.identity_id.clone();
    let app_id = installed.signed("reviews").identity_id.clone();
    let ordinary = connect_store::Scope::collaboration(vec![]).operations;
    let ordinary: Vec<&str> = ordinary.iter().map(String::as_str).collect();
    let (_outsider_id, outsider) = installed.newcomer("outside", &ordinary, &[&app_id]).await;
    let state = installed.temp.path().join("review-app.json");

    // A4-11 "initiates a review", A5-03 "ask for a decision".
    let mut app = ReviewApp::open(&installed, &state, &reviewer_id, &[&reviewer_id]).await;
    let review = app.ask(DRAFT).await;
    assert_eq!(
        app.ask(DRAFT).await,
        review,
        "asking again is the same review"
    );

    let mut reviewer = CanonicalClient::open(reviewer_config.clone())
        .await
        .unwrap();
    let mut reviewer_files = ApplicationClient::open(installed.application("agent"))
        .await
        .unwrap();
    let seen = messages(&mut reviewer, &review).await;
    assert_eq!(
        seen.len(),
        1,
        "A4-11 initiates a review: one question, {seen:?}"
    );
    let question = &seen[0];
    assert_eq!(question["msg_id"], "review-question-1");
    assert!(question["body"].as_str().unwrap().contains(&sha(DRAFT)));
    let draft = question["attachments"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // A4-11 "Artifact access".
    assert_eq!(
        read_file(&mut reviewer_files, &review, &draft)
            .await
            .unwrap(),
        DRAFT,
        "A4-11 artifact access: the reviewer reads the draft's own bytes"
    );
    // A4-11 "denials": Connect refuses somebody outside the review.
    let mut outsider_files = ApplicationClient::open(outsider.clone()).await.unwrap();
    let refused = read_file(&mut outsider_files, &review, &draft).await;
    assert!(
        refused.is_err(),
        "A4-11 denials: an outsider must not read the draft"
    );
    let mut outside = CanonicalHttpClient::open(outsider.clone()).await.unwrap();
    assert!(
        outside
            .history(
                &review,
                serde_json::from_value(json!({"limit":10})).unwrap()
            )
            .await
            .is_err(),
        "A4-11 denials: an outsider must not read the review"
    );

    // A4-11 "reply correlation": a message that answers no question decides nothing.
    reviewer
        .send_message("chatter", &review, "chatter-1", text("approve", None))
        .await
        .unwrap();
    assert!(!app.work(false).await);
    assert!(
        app.ledger.decisions.is_empty() && app.ledger.unrelated.contains("chatter-1"),
        "A4-11 reply correlation: only a reply bound to the question decides"
    );
    reviewer
        .send_message(
            "decision",
            &review,
            "decision-1",
            text("approve", Some("review-question-1")),
        )
        .await
        .unwrap();

    // A4-11 "restart", A5-03 "Restart both processes": the app stops after its
    // effect left and before it saved; then the server process stops too.
    assert!(app.work(true).await);
    app.close();
    reviewer.close();
    installed.restart().await;
    let saved: Ledger = serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
    assert!(saved.decisions.is_empty(), "the app had saved no decision");

    // A5-03 "recover the inbox": the app reads on from its saved cursor and
    // meets the same reply again.
    let mut app = ReviewApp::open(&installed, &state, &reviewer_id, &[&reviewer_id]).await;
    assert!(!app.work(false).await);
    assert_eq!(
        app.ledger
            .decisions
            .get("review-question-1")
            .map(String::as_str),
        Some("approve"),
        "A5-03 recover the inbox: the reply is delivered again after both restarted"
    );
    let mut reviewer = CanonicalClient::open(installed.signed("agent"))
        .await
        .unwrap();
    let after = messages(&mut reviewer, &review).await;
    // A4-11 "one observable business effect", A5-03 "preserve one logical
    // business effect and reply".
    let confirmations = with_body(&after, "Recorded your decision: approve");
    assert_eq!(
        confirmations.len(),
        1,
        "A4-11 one business effect: one confirmation, {after:?}"
    );
    assert_eq!(
        confirmations[0]["in_reply_to_msg"], "decision-1",
        "A4-11 reply correlation: the confirmation names the reply"
    );
    assert_eq!(after.len(), 4, "question, chatter, reply, confirmation");

    // A4-11 "answers another participant's independent request",
    // A5-03 "answer an incoming request".
    let intake = reviewer
        .create_conversation("intake-room", room(vec![app_id.clone()]))
        .await
        .unwrap()
        .id;
    reviewer
        .send_message(
            "intake-request",
            &intake,
            "request-1",
            text("request: please review chapter two", None),
        )
        .await
        .unwrap();
    // A4-11 "denials", the app's own policy: it takes review requests only.
    reviewer
        .send_message(
            "other-request",
            &intake,
            "request-2",
            text("request: publish chapter two unreviewed", None),
        )
        .await
        .unwrap();
    // A4-11 "denials", Connect's part: the app's credential names the
    // reviewer as its only contact, so what an outsider writes to the app is
    // kept by Connect and never shown to it.
    let stranger = outside
        .create_conversation("stranger-room", room(vec![app_id.clone()]))
        .await
        .unwrap()
        .id;
    outside
        .send_message(
            "stranger-request",
            &stranger,
            "request-x",
            text("request: please review my book", None),
        )
        .await
        .unwrap();
    assert!(!app.work(false).await);
    assert_eq!(
        app.ledger.tickets.get("request-1").map(String::as_str),
        Some("ticket-1"),
        "A4-11 answers an independent request: one ticket"
    );
    assert!(
        app.ledger.refused.contains("request-2") && app.ledger.tickets.len() == 1,
        "A4-11 denials: the app's policy gives no ticket for another kind of request"
    );
    assert!(
        messages(&mut app.signed, &stranger).await.is_empty(),
        "A4-11 denials: Connect shows the app nothing from somebody outside its contacts"
    );
    let theirs = outside
        .history(
            &stranger,
            serde_json::from_value(json!({"limit":10})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(theirs.messages.len(), 1, "the outsider got no answer");
    let answered = messages(&mut reviewer, &intake).await;
    assert_eq!(
        answered.len(),
        3,
        "two requests and one answer: {answered:?}"
    );
    let answer = with_body(&answered, "Accepted as ticket-1");
    assert_eq!(answer.len(), 1);
    assert_eq!(
        answer[0]["in_reply_to_msg"], "request-1",
        "A4-11 reply correlation: the answer names the request"
    );

    // A5-03 "Restart both processes ... preserve one logical business effect
    // and reply": after a second restart of both nothing is done again.
    app.close();
    reviewer.close();
    installed.restart().await;
    let mut app = ReviewApp::open(&installed, &state, &reviewer_id, &[&reviewer_id]).await;
    assert!(!app.work(false).await);
    assert_eq!(app.ledger.decisions.len(), 1);
    assert_eq!(app.ledger.tickets.len(), 1);
    let mut reviewer = CanonicalClient::open(installed.signed("agent"))
        .await
        .unwrap();
    assert_eq!(
        messages(&mut reviewer, &review).await,
        after,
        "A5-03 one business effect and reply: the review is unchanged"
    );
    assert_eq!(messages(&mut reviewer, &intake).await, answered);
    assert_eq!(
        read_file(&mut reviewer_files, &review, &draft)
            .await
            .unwrap(),
        DRAFT,
        "A4-11 artifact access after the restarts"
    );
    app.close();
    reviewer.close();
    installed.stop().await;
}

// ---------------------------------------------------------------------------
// Gate 1 A6
// ---------------------------------------------------------------------------

fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(15)).unwrap()
}
fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
async fn typed(config: CanonicalClientConfig) -> Client {
    Client::connect(config, TENANT.parse().unwrap())
        .await
        .unwrap()
}

/// Read message events until the journal has no more for now.
async fn read_messages(
    events: &mut sdk::EventStream,
    mut each: impl FnMut(&sdk::JournalEvent) -> bool,
) {
    loop {
        let event = match tokio::time::timeout(Duration::from_secs(3), events.next()).await {
            Ok(event) => event.unwrap().expect("the journal does not end"),
            Err(_) => return,
        };
        if event.data["kind"] == "message" && !each(&event) {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_catch_up_arrives_in_pages_once_and_a_repeated_delivery_is_not_acted_on_twice() {
    const COUNT: usize = 75;
    let mut installed = Installed::start().await;
    let reader_config = installed.signed("reviews");
    let writer_config = installed.signed("agent");

    // The reader opens a conversation, takes its place in the journal and leaves.
    let reader = typed(reader_config.clone()).await;
    let room = reader
        .create_conversation(
            vec![writer_config.identity_id.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("catch-up-room"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let cid = room.id().clone();
    let mut events = room.events(None, options());
    events.snapshot().await.unwrap().unwrap();
    let left_at = events.cursor().unwrap().as_str().to_owned();
    events.close().await.unwrap();
    reader.close(options()).await.unwrap();

    // While the reader is away the writer sends more than two pages.
    let writer = typed(writer_config.clone()).await;
    let theirs = writer.conversation_by_id(cid.clone());
    let to = theirs
        .refresh(options())
        .await
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id.as_str() == reader_config.identity_id)
        .unwrap()
        .id;
    for index in 0..COUNT {
        theirs
            .send(
                format!("away-{index:03}").parse().unwrap(),
                NonEmpty {
                    first: to.clone(),
                    rest: vec![],
                },
                format!("written while you were away {index}"),
                mutation(&format!("away-send-{index:03}")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
    }
    writer.close(options()).await.unwrap();
    // The server stops and starts too: the catch-up comes from what was saved.
    installed.restart().await;
    let expected: Vec<String> = (0..COUNT).map(|index| format!("away-{index:03}")).collect();

    // Gate 1 A6 "pagination": the same span read page by page.
    let mut raw = CanonicalClient::open(installed.signed("reviews"))
        .await
        .unwrap();
    let (mut pages, mut after) = (Vec::<Vec<String>>::new(), left_at.clone());
    loop {
        let batch = raw
            .subscribe_conversation(
                cid.as_str(),
                serde_json::from_value(json!({"after":after,"live":false,"limit":32})).unwrap(),
            )
            .await
            .unwrap();
        let ids: Vec<String> = batch
            .frames
            .iter()
            .filter(|f| f.kind() == "conversation.event")
            .map(|f| &f.original()["payload"]["data"]["data"])
            .filter(|event| event["kind"] == "message")
            .map(|event| event["data"]["id"].as_str().unwrap().to_owned())
            .collect();
        let details = batch.ack().unwrap().details.clone().unwrap();
        after = details["cursor"].as_str().unwrap().to_owned();
        assert!(
            ids.len() <= 32,
            "A6 pagination: a page holds at most its limit"
        );
        pages.push(ids);
        if details["has_more"] != true {
            break;
        }
        assert!(pages.len() < 16);
    }
    raw.close();
    assert!(
        pages.len() >= 3,
        "A6 pagination: {COUNT} messages need more than two pages of 32, got {:?}",
        pages.iter().map(Vec::len).collect::<Vec<_>>()
    );
    assert_eq!(
        pages.concat(),
        expected,
        "A6 pagination: the pages together hold every message once, in order, \
         with nothing twice across a page boundary"
    );

    // Gate 1 A6 "Offline catch-up" through the SDK's reader, from the saved
    // place. The app acts on each message and saves its place after the
    // action; after message 40 it stops saving, and after 50 it dies.
    let mut ledger = BTreeMap::<String, usize>::new();
    let mut deliveries = Vec::<String>::new();
    let mut saved = left_at.clone();
    let reader = typed(installed.signed("reviews")).await;
    let mut events = reader
        .conversation_by_id(cid.clone())
        .events(Some(left_at.parse().unwrap()), options());
    assert!(events.snapshot().await.unwrap().is_none());
    read_messages(&mut events, |event| {
        let id = event.data["data"]["id"].as_str().unwrap().to_owned();
        deliveries.push(id.clone());
        ledger.entry(event.event_id.clone()).or_insert(0);
        *ledger.get_mut(&event.event_id).unwrap() += 1;
        if deliveries.len() <= 40 {
            saved = event.cursor.as_str().to_owned();
        }
        deliveries.len() < 50
    })
    .await;
    assert_eq!(
        deliveries,
        expected[..50],
        "A6 offline catch-up: in order, each once, across the first page boundary"
    );
    events.close().await.unwrap();
    reader.close(options()).await.unwrap();

    // The app starts again from the place it had saved. Ten messages come a
    // second time; its ledger knows them by their event.
    let reader = typed(installed.signed("reviews")).await;
    let mut events = reader
        .conversation_by_id(cid.clone())
        .events(Some(saved.parse().unwrap()), options());
    let mut again = Vec::<String>::new();
    let mut actions = ledger.len();
    let mut repeated = 0;
    read_messages(&mut events, |event| {
        again.push(event.data["data"]["id"].as_str().unwrap().to_owned());
        if ledger.contains_key(&event.event_id) {
            repeated += 1;
        } else {
            ledger.insert(event.event_id.clone(), 1);
            actions += 1;
        }
        true
    })
    .await;
    assert_eq!(
        again,
        expected[40..],
        "A6 offline catch-up: reading resumes exactly behind the saved place"
    );
    assert_eq!(repeated, 10, "ten messages were delivered a second time");
    assert_eq!(
        (actions, ledger.len()),
        (COUNT, COUNT),
        "A6 app-owned action deduplication: one action for each message"
    );
    events.close().await.unwrap();
    reader.close(options()).await.unwrap();
    installed.stop().await;
}
