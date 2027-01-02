#![recursion_limit = "256"]
//! The independently written Prism connector on today's server.
//!
//! The installation is made by the installed `connect init`, Prism is named in
//! its `server.toml`, and the server is started with Prism by the start
//! function `connect serve` uses. Messages, tasks and inboxes go through the
//! public interface. Where a test looks at saved receipts it says so.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/contributed_host.rs"]
mod support;
use connect_connector_api::{
    conformance::{Fixture, Injection},
    Connector,
};
use connect_protocol::{Operation, Outcome};
use connect_server::{canonical::RunningCanonicalServer, providers::Worker};
use prism_fixture::Prism;
use std::{sync::Arc, time::Duration};
use support::{Installation, ROUTE};

const CONNECTOR: &str = "prism-fixture";
/// The account reference Prism's own configuration names.
const REFERENCE: &str = "prism-offline-key";

fn open(installation: &Installation) -> Arc<Prism> {
    Arc::new(Prism::open_file(installation.fixture.clone()).unwrap())
}
async fn fixture() -> (Installation, RunningCanonicalServer, Arc<Prism>) {
    let installation = Installation::with_account_reference(CONNECTOR, REFERENCE).await;
    let provider = open(&installation);
    let server = installation.start(vec![provider.clone()]).await.unwrap();
    (installation, server, provider)
}
async fn task(
    f: &Installation,
    command: connect_client::tasks::TaskCommand,
) -> connect_client::tasks::TaskOutcome {
    let request = Box::new(connect_client::tasks::TaskRequest::new(command));
    match f.request(Operation::Task { request }).await {
        Outcome::Task(outcome) => *outcome,
        other => panic!("task: {other:?}"),
    }
}
async fn inbox(f: &Installation) -> Vec<connect_protocol::Event> {
    let page = f
        .request(Operation::Inbox {
            cursor: None,
            limit: 100,
            wait_ms: 0,
        })
        .await;
    match page {
        Outcome::Inbox { events, .. } => events,
        other => panic!("inbox: {other:?}"),
    }
}
fn task_definition(f: &Installation) -> connect_client::tasks::TaskDefinition {
    use connect_client::tasks::*;
    TaskDefinition {
        conversation_id: f.conversation.clone(),
        scope: TaskScope {
            operations: vec![
                TaskPermission::Send,
                TaskPermission::History,
                TaskPermission::Inbox,
            ],
            // The room has a third member, so a message to everybody needs both.
            recipients: vec![f.assistant.clone(), f.person.clone()],
            sms_enrollments: vec![],
        },
        expires_at: chrono::Utc::now().timestamp() + 600,
        initiating_event_id: None,
    }
}
fn question(
    f: &Installation,
    name: &str,
    task_id: &str,
    text: &str,
) -> connect_client::tasks::TaskCommand {
    connect_client::tasks::TaskCommand::Invoke {
        request_id: name.into(),
        task_id: task_id.into(),
        step_id: "ask".into(),
        operation: Box::new(Operation::Send {
            request_id: name.into(),
            conversation_id: f.conversation.clone(),
            message: connect_protocol::messages::MessageDraft::text_all(text),
        }),
        reply_to: None,
        wait_for_reply: true,
    }
}
/// What a refused start may leave behind: no connector contract. (No message
/// can be waiting for a connector that no server has carried yet, so there is
/// no work a refused start could take.)
fn no_contract_saved(f: &Installation) {
    let db = rusqlite::Connection::open(f.state.join("state.sqlite3")).unwrap();
    let manifests: u32 = db
        .query_row("SELECT COUNT(*) FROM connector_manifests", [], |r| r.get(0))
        .unwrap();
    assert_eq!(manifests, 0);
}
async fn refused(f: &Installation, drivers: Vec<Arc<dyn Connector>>) -> String {
    match f.start(drivers).await {
        Ok(server) => {
            server.shutdown().await.unwrap();
            panic!("the server started")
        }
        Err(error) => format!("{error:#}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_prism_context_and_contact_survive_host_and_adapter_restart() {
    let (f, server, provider) = fixture().await;
    let receipt = f
        .say("contributor-first", "The approved color is violet.")
        .await;
    let id = f.delivery(CONNECTOR, "delivered").await;
    assert_eq!(provider.effects(&id), 1);
    assert!(f
        .bodies()
        .await
        .iter()
        .any(|body| body.contains("Historical context:") && body.contains("violet")));
    assert_eq!(
        f.say("contributor-first", "The approved color is violet.")
            .await,
        receipt
    );
    server.shutdown().await.unwrap();
    drop(provider);
    let provider = open(&f);
    let server = f.start(vec![provider.clone()]).await.unwrap();
    assert_eq!(
        f.say("contributor-first", "The approved color is violet.")
            .await,
        receipt
    );
    assert_eq!(provider.effects(&id), 1);
    // The remote peer independently initiates a new message on the same route.
    // Ingress authenticates the adapter response; the host maps the existing
    // route credential and journals it without invoking outbound send.
    let contact = provider
        .independent_message("remote-contact", "Independently proposed color is amber.")
        .unwrap();
    let incoming_id =
        Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &contact).unwrap();
    assert_eq!(
        Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &contact).unwrap(),
        incoming_id
    );
    assert_eq!(provider.effects("remote-contact"), 1);
    assert_eq!(
        f.messages()
            .await
            .iter()
            .filter(|m| m.id == incoming_id && m.body.contains("amber"))
            .count(),
        1
    );
    // A fresh local request exports that inbound source as bounded history.
    f.say(
        "contact-follow-up",
        "What did the independent peer propose?",
    )
    .await;
    f.wait_for_body(&["amber", "Historical context:"]).await;
    let next = f
        .delivery_where(CONNECTOR, |job, state| job != id && state == "delivered")
        .await;
    // Saved receipt: the reply names the incoming message as its source.
    let attributed = server
        .store
        .connector_receipt(&next, provider.name())
        .unwrap();
    assert!(attributed
        .reply_sources
        .iter()
        .any(|source| source.ends_with(&format!(":{incoming_id}"))));
    // The route's own Identity reads the contact with its own credential.
    assert!(f
        .messages_for(&f.assistant_token)
        .await
        .iter()
        .any(|m| m.body.contains("amber")));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_effect_is_not_repeated_after_worker_and_adapter_restart() {
    use connect_connector_api::lifecycle::{Apply, Verification};
    let (f, server, provider) = fixture().await;
    provider.inject(Injection::UncertainMessage);
    let receipt = f
        .say("contributor-unknown", "Uncertain provider response")
        .await;
    let id = f.delivery(CONNECTOR, "uncertain").await;
    assert_eq!(provider.effects(&id), 1);
    server.shutdown().await.unwrap();
    drop(provider);
    let provider = open(&f);
    let server = f.start(vec![provider.clone()]).await.unwrap();
    assert_eq!(
        f.say("contributor-unknown", "Uncertain provider response")
            .await,
        receipt
    );
    assert_eq!(provider.effects(&id), 1);
    assert_eq!(f.delivery(CONNECTOR, "uncertain").await, id);
    // An authoritative read under the original durable job ID resolves acceptance
    // and commits the saved reply/provenance without another provider send.
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &id)
            .await
            .unwrap(),
        Apply::Applied
    );
    assert_eq!(f.delivery(CONNECTOR, "delivered").await, id);
    assert_eq!(provider.effects(&id), 1);
    let saved = server
        .store
        .connector_receipt(&id, provider.name())
        .unwrap();
    assert_eq!(saved.observation.verification, Verification::Reconciliation);
    assert!(!saved.reply_sources.is_empty());
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &id)
            .await
            .unwrap(),
        Apply::Duplicate
    );
    assert_eq!(provider.effects(&id), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_composition_is_rejected_before_worker_claims() {
    let f = Installation::with_account_reference(CONNECTOR, REFERENCE).await;
    let provider = open(&f);
    let reason = refused(&f, vec![provider.clone(), provider]).await;
    assert!(
        reason.contains("Message composition differs from selected accounts"),
        "{reason}"
    );
    no_contract_saved(&f);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_or_unready_composition_cannot_persist_contracts_or_claim_work() {
    use async_trait::async_trait;
    use connect_connector_api::{
        manifest::{Manifest, Readiness},
        Completion, DeliveryRequest, Failure,
    };
    /// With `ready` set this connector is in order and starts.
    struct MissingSecret {
        ready: bool,
    }
    #[async_trait]
    impl Connector for MissingSecret {
        fn name(&self) -> &'static str {
            "missing-secret"
        }
        fn readiness(&self) -> Readiness {
            if self.ready {
                Readiness::Ready
            } else {
                Readiness::MissingSecret
            }
        }
        async fn deliver(
            &self,
            _: &DeliveryRequest,
            permit: connect_connector_api::DispatchPermit,
        ) -> Result<Completion, Failure> {
            permit.admit_effect()?;
            panic!("must not dispatch");
        }
    }
    /// With `claims_media` unset this connector is in order and starts.
    struct Unsupported {
        claims_media: bool,
    }
    #[async_trait]
    impl Connector for Unsupported {
        fn name(&self) -> &'static str {
            "unsupported"
        }
        fn manifest(&self) -> Manifest {
            let mut value = Manifest::messaging(self.descriptor());
            if self.claims_media {
                value.media = connect_connector_api::media::MediaSupport::LifecycleFixture {
                    audio: connect_connector_api::manifest::AudioFormat {
                        codec: "unsupported-video".into(),
                        sample_rate: 16000,
                        channels: 1,
                        frame_ms: 20,
                    },
                };
            }
            value
        }
        async fn deliver(
            &self,
            _: &DeliveryRequest,
            permit: connect_connector_api::DispatchPermit,
        ) -> Result<Completion, Failure> {
            permit.admit_effect()?;
            panic!("must not dispatch");
        }
    }
    let f = Installation::new("missing-secret").await;
    refused(&f, vec![Arc::new(MissingSecret { ready: false })]).await;
    no_contract_saved(&f);
    // Control: the same connector, ready, starts on the same installation.
    f.start(vec![Arc::new(MissingSecret { ready: true })])
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let f = Installation::new("unsupported").await;
    refused(&f, vec![Arc::new(Unsupported { claims_media: true })]).await;
    no_contract_saved(&f);
    f.start(vec![Arc::new(Unsupported {
        claims_media: false,
    })])
    .await
    .unwrap()
    .shutdown()
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_prism_accepts_actual_task_recall_projection_through_public_sdk() {
    use connect_client::tasks::*;
    let (f, server, _provider) = fixture().await;
    let seed = f
        .say("task-history-seed", "Approved task color is violet.")
        .await;
    // Saved message: the time the server recorded for the seed.
    let Outcome::History { messages, .. } = server
        .store
        .execute(
            &f.operator_credential,
            &Operation::History {
                conversation_id: f.conversation.clone(),
                after: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("history")
    };
    let accepted_at = messages
        .into_iter()
        .find(|m| m.id == seed.message_id)
        .unwrap()
        .accepted_at
        .expect("recorded message timestamp");
    let TaskOutcome::Record(made) = task(
        &f,
        TaskCommand::Create {
            request_id: "prism-task".into(),
            definition: task_definition(&f),
        },
    )
    .await
    else {
        panic!("task created");
    };
    let ask = question(&f, "prism-task-question", &made.id, "What was approved?");
    task(&f, ask.clone()).await;
    let reply = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let TaskOutcome::Inbox { events, .. } = task(
                &f,
                TaskCommand::Inbox {
                    task_id: made.id.clone(),
                    after: None,
                    limit: 100,
                    wait_ms: 0,
                },
            )
            .await
            else {
                panic!("task inbox");
            };
            if let Some(reply) = events.into_iter().find_map(|e| match e.data {
                TaskEventData::Reply(reply) => Some(reply),
                _ => None,
            }) {
                break reply;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let event = inbox(&f)
        .await
        .into_iter()
        .find(|event| event.id == reply.event_id)
        .expect("task reply references ordinary journal event");
    let message = event.message.expect("ordinary reply message");
    assert!(message.body.contains("violet"));
    assert!(message.body.contains("conversation-journal:"));
    assert!(message
        .body
        .contains(&format!("\"created_at\":{accepted_at}")));
    assert!(!message.body.contains("timestamp-not-recorded"));
    assert!(message.body.contains("Historical context:"));
    assert_eq!(task(&f, ask.clone()).await, task(&f, ask).await);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn normalized_cancelled_task_reconciliation_retains_unassigned_reply_and_sources_once() {
    use connect_client::tasks::*;
    use connect_connector_api::lifecycle::Apply;
    let (f, server, provider) = fixture().await;
    let TaskOutcome::Record(made) = task(
        &f,
        TaskCommand::Create {
            request_id: "late-task".into(),
            definition: task_definition(&f),
        },
    )
    .await
    else {
        panic!("created task");
    };
    provider.inject(Injection::UncertainMessage);
    task(
        &f,
        question(
            &f,
            "late-question",
            &made.id,
            "The approved task color is amber.",
        ),
    )
    .await;
    let job = f.delivery(CONNECTOR, "uncertain").await;
    assert_eq!(provider.effects(&job), 1);
    task(
        &f,
        TaskCommand::Cancel {
            request_id: "cancel-uncertain-task".into(),
            task_id: made.id.clone(),
            reason: None,
        },
    )
    .await;
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &job)
            .await
            .unwrap(),
        Apply::Applied
    );
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &job)
            .await
            .unwrap(),
        Apply::Duplicate
    );
    assert_eq!(provider.effects(&job), 1);
    let receipt = server
        .store
        .connector_receipt(&job, provider.name())
        .unwrap();
    assert!(!receipt.reply_sources.is_empty());
    let TaskOutcome::Replies { items, .. } = task(
        &f,
        TaskCommand::Replies {
            conversation_id: f.conversation.clone(),
            after: None,
            limit: 100,
        },
    )
    .await
    else {
        panic!("ordinary replies");
    };
    assert_eq!(items.len(), 1);
    assert!(items[0].task_id.is_none() && items[0].reply_to.is_some());
    let TaskOutcome::Record(current) = task(
        &f,
        TaskCommand::Get {
            task_id: made.id.clone(),
        },
    )
    .await
    else {
        panic!("retained task");
    };
    assert_eq!(current.state, TaskState::Cancelled);
    let TaskOutcome::Inbox { events, .. } = task(
        &f,
        TaskCommand::Inbox {
            task_id: made.id,
            after: None,
            limit: 100,
            wait_ms: 0,
        },
    )
    .await
    else {
        panic!("task inbox");
    };
    assert!(events
        .iter()
        .all(|event| !matches!(event.data, TaskEventData::Reply(_))));
    // The journal holds the one submission of this task, however often its
    // outcome was asked for.
    let db = rusqlite::Connection::open(f.state.join("state.sqlite3")).unwrap();
    let effects: u32 = db
        .query_row(
            "SELECT COUNT(DISTINCT original_seq) FROM durable_journal_facts WHERE subject_kind=?1",
            [32], // SUBJECT_TASK_EFFECT in connect-durable
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(effects, 1);
    assert_eq!(
        f.bodies()
            .await
            .iter()
            .filter(|body| body.contains("Historical context:") && body.contains("amber"))
            .count(),
        1
    );
    // Once the route's credential is revoked, a status read is refused. The
    // saved receipt was recorded before the revocation; hearing it again
    // (changed on 2027-01-02: it used to be refused) is known as a duplicate
    // and delivers nothing: no new message and no second call to the provider.
    let authority = server.store.authenticate(&f.operator.credential).unwrap();
    server
        .store
        .revoke(&authority, &f.assistant_credential)
        .unwrap();
    assert!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &job)
            .await
            .is_err()
    );
    let before = f.bodies().await;
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &receipt)
            .unwrap(),
        connect_connector_api::lifecycle::Apply::Duplicate
    );
    assert_eq!(f.bodies().await, before);
    assert_eq!(provider.effects(&job), 1);
    server.shutdown().await.unwrap();
}

/// Prism with a status read that waits, so a test can overlap requests.
struct HeldStatus {
    prism: Arc<Prism>,
    reads: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
#[async_trait::async_trait]
impl Connector for HeldStatus {
    fn name(&self) -> &'static str {
        Connector::name(self.prism.as_ref())
    }
    fn descriptor(&self) -> connect_connector_api::Descriptor {
        Connector::descriptor(self.prism.as_ref())
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        Connector::manifest(self.prism.as_ref())
    }
    fn configuration(&self) -> std::collections::BTreeMap<String, String> {
        Connector::configuration(self.prism.as_ref())
    }
    async fn deliver(
        &self,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::Completion, connect_connector_api::Failure> {
        self.prism.deliver(request, permit).await
    }
    fn message_extension(&self) -> Option<&dyn connect_connector_api::lifecycle::MessageExtension> {
        Some(self)
    }
    async fn deliver_observed(
        &self,
        id: &str,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        self.prism.deliver_observed(id, request, permit).await
    }
}
#[async_trait::async_trait]
impl connect_connector_api::lifecycle::MessageExtension for HeldStatus {
    async fn message_status(
        &self,
        id: &str,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        let earlier = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if earlier == 0 {
            return Err(connect_connector_api::Failure::Uncertain);
        }
        self.prism.message_status(id, permit).await
    }
    async fn send(
        &self,
        request: &connect_connector_api::lifecycle::MessageRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        self.prism.send(request, permit).await
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requested_status_passes_run_one_at_a_time_and_never_send_again() {
    let f = Installation::with_account_reference(CONNECTOR, REFERENCE).await;
    let prism = open(&f);
    prism.inject(Injection::UncertainMessage);
    let provider = Arc::new(HeldStatus {
        prism: prism.clone(),
        reads: Default::default(),
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let reads = || provider.reads.load(std::sync::atomic::Ordering::SeqCst);
    let server = f.start(vec![provider.clone()]).await.unwrap();
    // The worker the server owns, as the operator's signal reaches it.
    let worker = server.provider_message_worker().unwrap();
    f.say("status-pass", "Unclear provider answer").await;
    let id = f.delivery(CONNECTOR, "uncertain").await;
    assert_eq!(reads(), 0, "no status is read before the host asks");

    worker.request_reconciliation().unwrap();
    let wait = Duration::from_secs(5);
    let entered = || async {
        tokio::time::timeout(wait, provider.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    };
    entered().await;
    // Two more requests while the first read is held make one later pass.
    worker.request_reconciliation().unwrap();
    worker.request_reconciliation().unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(reads(), 1);
    // The first answer is unclear, so the original stays uncertain.
    provider.release.add_permits(1);
    entered().await;
    assert_eq!(f.delivery(CONNECTOR, "uncertain").await, id);
    provider.release.add_permits(1);
    assert_eq!(f.delivery(CONNECTOR, "delivered").await, id);
    // A settled send is not read again.
    worker.request_reconciliation().unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(reads(), 2);
    assert_eq!(prism.effects(&id), 1);
    server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connector_without_a_status_operation_refuses_a_requested_pass() {
    struct SendOnly;
    #[async_trait::async_trait]
    impl Connector for SendOnly {
        fn name(&self) -> &'static str {
            "send-only"
        }
        async fn deliver(
            &self,
            _: &connect_connector_api::DeliveryRequest,
            _: connect_connector_api::DispatchPermit,
        ) -> Result<connect_connector_api::Completion, connect_connector_api::Failure> {
            Err(connect_connector_api::Failure::Rejected)
        }
    }
    let f = Installation::new("send-only").await;
    let server = f.start(vec![Arc::new(SendOnly)]).await.unwrap();
    assert_eq!(
        server
            .provider_message_worker()
            .unwrap()
            .request_reconciliation()
            .unwrap_err()
            .code,
        "unsupported-connector-operation"
    );
    server.shutdown().await.unwrap();
}
