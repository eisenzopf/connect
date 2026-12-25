//! Independently authored Prism fixture integrated after the host-schema guide repair.
//! Uses public SDK/composition only; no conversation/routing/authorization edits.
#![allow(clippy::unwrap_used)]
use connect_client::ClientConfig;
use connect_connector_api::{
    conformance::{Fixture, Injection},
    Connector,
};
use connect_protocol::{Error, Operation, Outcome};
use connect_server::{cli::init, config::ServerConfig, providers::Worker, runtime::RunningServer};
use connect_store::{Route, Store};
use prism_fixture::Prism;
use std::{sync::Arc, time::Duration};

/// One credential's application operations. The old JSON line client no longer
/// reaches these, so the tests ask the running server's Store directly.
struct Caller {
    store: Arc<Store>,
    key: String,
}
impl Caller {
    fn open(server: &RunningServer, config: ClientConfig) -> Self {
        Self {
            store: server.store.clone(),
            key: config.credential_id,
        }
    }
    fn request(&self, operation: Operation) -> Result<Outcome, Error> {
        self.store.execute(&self.key, &operation)
    }
    fn create(&self, participants: Vec<String>) -> String {
        let created = self.request(Operation::Create {
            request_id: "conversation".into(),
            request: connect_protocol::conversations::CreateRequest::persistent(participants),
        });
        match created.unwrap() {
            Outcome::Conversation(conversation) => conversation.id,
            other => panic!("conversation: {other:?}"),
        }
    }
    fn inbox(&self) -> Vec<connect_protocol::Event> {
        let page = self.request(Operation::Inbox {
            cursor: None,
            limit: 100,
            wait_ms: 0,
        });
        match page.unwrap() {
            Outcome::Inbox { events, .. } => events,
            other => panic!("inbox: {other:?}"),
        }
    }
    fn send(&self, id: &str, cid: &str, body: &str) -> String {
        let sent = self.request(Operation::Send {
            request_id: id.into(),
            conversation_id: cid.into(),
            message: connect_protocol::messages::MessageDraft::text_all(body),
        });
        match sent.unwrap() {
            Outcome::Accepted { message_id, .. } => message_id,
            other => panic!("message was not accepted: {other:?}"),
        }
    }
    fn history(&self, cid: &str) -> Vec<connect_protocol::Message> {
        let page = self.request(Operation::History {
            conversation_id: cid.into(),
            after: None,
            limit: 100,
        });
        match page.unwrap() {
            Outcome::History { messages, .. } => messages,
            other => panic!("history: {other:?}"),
        }
    }
    fn deliveries(&self, cid: &str) -> Vec<connect_protocol::ContextDelivery> {
        let page = self.request(Operation::ContextDeliveries {
            conversation_id: cid.into(),
            before: None,
            limit: 100,
        });
        match page.unwrap() {
            Outcome::ContextDeliveries(page) => page.deliveries,
            other => panic!("deliveries: {other:?}"),
        }
    }
    fn task(
        &self,
        command: connect_client::tasks::TaskCommand,
    ) -> connect_client::tasks::TaskOutcome {
        let request = Box::new(connect_client::tasks::TaskRequest::new(command));
        match self.request(Operation::Task { request }).unwrap() {
            Outcome::Task(outcome) => *outcome,
            other => panic!("task: {other:?}"),
        }
    }
}

async fn fixture() -> (tempfile::TempDir, RunningServer, Caller, String, Arc<Prism>) {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    init::initialize(&state, true, "127.0.0.1:0".parse().unwrap()).unwrap();
    let server = RunningServer::start_local(
        ServerConfig::load(&state.join("server.toml")).unwrap(),
        Some("127.0.0.1:0".parse().unwrap()),
        false,
    )
    .await
    .unwrap();
    let config = ClientConfig::load(&state.join("reviews.toml")).unwrap();
    let agent = ClientConfig::load(&state.join("agent.toml")).unwrap();
    let operator = ClientConfig::load(&state.join("operator.toml")).unwrap();
    let client = Caller::open(&server, config);
    let conversation = client.create(vec![agent.identity_id.clone()]);
    let provider = Arc::new(Prism::open_file(tmp.path().join("provider.json")).unwrap());
    server
        .store
        .register_connector(provider.descriptor())
        .unwrap();
    server
        .store
        .configure_route(
            &operator.credential_id,
            &Route {
                id: "contribution".into(),
                identity_id: agent.identity_id,
                credential_id: agent.credential_id,
                conversation_id: conversation.clone(),
                connector: provider.name().into(),
                target: "fixture-peer".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    (tmp, server, client, conversation, provider)
}
async fn delivery(client: &Caller, conversation: &str, expected: &str) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = client.deliveries(conversation);
            if let Some(item) = page
                .iter()
                .find(|d| d.provider == "prism-fixture" && d.state == expected)
            {
                return item.id.strip_prefix("provider-job:").unwrap().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn independent_prism_context_and_contact_survive_host_and_adapter_restart() {
    let (tmp, server, client, cid, provider) = fixture().await;
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    let send = Operation::Send {
        request_id: "contributor-first".into(),
        conversation_id: cid.clone(),
        message: connect_protocol::messages::MessageDraft::text_all(
            "The approved color is violet.",
        ),
    };
    let receipt = client.request(send.clone()).unwrap();
    let id = delivery(&client, &cid, "delivered").await;
    assert_eq!(provider.effects(&id), 1);
    assert!(client
        .history(&cid)
        .iter()
        .any(|m| m.body.contains("Historical context:") && m.body.contains("violet")));
    assert_eq!(client.request(send.clone()).unwrap(), receipt);
    worker.shutdown().await.unwrap();
    drop(client);
    server.shutdown().await.unwrap();
    let state = tmp.path().join("state");
    let server = RunningServer::start_local(
        ServerConfig::load(&state.join("server.toml")).unwrap(),
        Some("127.0.0.1:0".parse().unwrap()),
        false,
    )
    .await
    .unwrap();
    let provider = Arc::new(Prism::open_file(tmp.path().join("provider.json")).unwrap());
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    let config = ClientConfig::load(&state.join("reviews.toml")).unwrap();
    let client = Caller::open(&server, config);
    assert_eq!(client.request(send).unwrap(), receipt);
    assert_eq!(provider.effects(&id), 1);
    // The remote peer independently initiates a new message on the same route.
    // Ingress authenticates the adapter response; the host maps the existing
    // route credential and journals it without invoking outbound send.
    let contact = provider
        .independent_message("remote-contact", "Independently proposed color is amber.")
        .unwrap();
    let incoming_id = Worker::receive(
        server.service.as_ref(),
        provider.as_ref(),
        "contribution",
        &contact,
    )
    .unwrap();
    assert_eq!(
        Worker::receive(
            server.service.as_ref(),
            provider.as_ref(),
            "contribution",
            &contact
        )
        .unwrap(),
        incoming_id
    );
    assert_eq!(provider.effects("remote-contact"), 1);
    let history = client.history(&cid);
    assert_eq!(
        history
            .iter()
            .filter(|m| m.id == incoming_id && m.body.contains("amber"))
            .count(),
        1
    );
    // A fresh local request exports that inbound source as bounded history.
    client.send(
        "contact-follow-up",
        &cid,
        "What did the independent peer propose?",
    );
    let follow_up = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let history = client.history(&cid);
            if history
                .iter()
                .any(|m| m.body.contains("amber") && m.body.contains("Historical context:"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(follow_up.is_ok());
    let deliveries = client.deliveries(&cid);
    let next = deliveries
        .iter()
        .find_map(|delivery| {
            let job = delivery.id.strip_prefix("provider-job:")?;
            (job != id && delivery.state == "delivered").then_some(job)
        })
        .expect("new context reply committed");
    let attributed = server
        .store
        .connector_receipt(next, provider.name())
        .unwrap();
    assert!(attributed
        .reply_sources
        .iter()
        .any(|source| source.ends_with(&format!(":{incoming_id}"))));
    let config = ClientConfig::load(&state.join("agent.toml")).unwrap();
    let app = Caller::open(&server, config);
    let incoming = app.inbox();
    assert!(incoming.iter().any(|event| event
        .message
        .as_ref()
        .is_some_and(|m| m.body.contains("amber"))));
    worker.shutdown().await.unwrap();
    drop(client);
    drop(app);
    server.shutdown().await.unwrap();
}
#[tokio::test]
async fn unknown_effect_is_not_repeated_after_worker_and_adapter_restart() {
    let (tmp, server, client, cid, provider) = fixture().await;
    provider.inject(Injection::UncertainMessage);
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    let send = Operation::Send {
        request_id: "contributor-unknown".into(),
        conversation_id: cid.clone(),
        message: connect_protocol::messages::MessageDraft::text_all("Uncertain provider response"),
    };
    let receipt = client.request(send.clone()).unwrap();
    let id = delivery(&client, &cid, "uncertain").await;
    assert_eq!(provider.effects(&id), 1);
    worker.shutdown().await.unwrap();
    drop(client);
    server.shutdown().await.unwrap();
    let state = tmp.path().join("state");
    let server = RunningServer::start_local(
        ServerConfig::load(&state.join("server.toml")).unwrap(),
        Some("127.0.0.1:0".parse().unwrap()),
        false,
    )
    .await
    .unwrap();
    let provider = Arc::new(Prism::open_file(tmp.path().join("provider.json")).unwrap());
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    let config = ClientConfig::load(&state.join("reviews.toml")).unwrap();
    let client = Caller::open(&server, config);
    assert_eq!(client.request(send).unwrap(), receipt);
    assert_eq!(provider.effects(&id), 1);
    assert_eq!(delivery(&client, &cid, "uncertain").await, id);
    // An authoritative read under the original durable job ID resolves acceptance
    // and commits the saved reply/provenance without another provider send.
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &id)
            .await
            .unwrap(),
        connect_connector_api::lifecycle::Apply::Applied
    );
    assert_eq!(delivery(&client, &cid, "delivered").await, id);
    assert_eq!(provider.effects(&id), 1);
    let receipt = server
        .store
        .connector_receipt(&id, provider.name())
        .unwrap();
    assert_eq!(
        receipt.observation.verification,
        connect_connector_api::lifecycle::Verification::Reconciliation
    );
    assert!(!receipt.reply_sources.is_empty());
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &id)
            .await
            .unwrap(),
        connect_connector_api::lifecycle::Apply::Duplicate
    );
    assert_eq!(provider.effects(&id), 1);
    worker.shutdown().await.unwrap();
    drop(client);
    server.shutdown().await.unwrap();
}
#[tokio::test]
async fn duplicate_composition_is_rejected_before_worker_claims() {
    let (_tmp, server, client, _cid, provider) = fixture().await;
    assert!(
        Worker::with_drivers(server.service.clone(), vec![provider.clone(), provider])
            .await
            .is_err()
    );
    drop(client);
    server.shutdown().await.unwrap();
}
#[tokio::test]
async fn invalid_or_unready_composition_cannot_persist_contracts_or_claim_work() {
    use async_trait::async_trait;
    use connect_connector_api::{
        manifest::{Manifest, Readiness},
        Completion, DeliveryRequest, Failure,
    };
    struct MissingSecret;
    #[async_trait]
    impl Connector for MissingSecret {
        fn name(&self) -> &'static str {
            "missing-secret"
        }
        fn readiness(&self) -> Readiness {
            Readiness::MissingSecret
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
    struct Unsupported;
    #[async_trait]
    impl Connector for Unsupported {
        fn name(&self) -> &'static str {
            "unsupported"
        }
        fn manifest(&self) -> Manifest {
            let mut value = Manifest::messaging(self.descriptor());
            value.media = connect_connector_api::media::MediaSupport::LifecycleFixture {
                audio: connect_connector_api::manifest::AudioFormat {
                    codec: "unsupported-video".into(),
                    sample_rate: 16000,
                    channels: 1,
                    frame_ms: 20,
                },
            };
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
    let (tmp, server, client, cid, provider) = fixture().await;
    client.send("before-claim", &cid, "Pending work");
    assert!(Worker::with_drivers(
        server.service.clone(),
        vec![provider.clone(), Arc::new(MissingSecret)]
    )
    .await
    .is_err());
    assert!(Worker::with_drivers(
        server.service.clone(),
        vec![provider, Arc::new(Unsupported)]
    )
    .await
    .is_err());
    let db = rusqlite::Connection::open(tmp.path().join("state/state.sqlite3")).unwrap();
    let manifests: u32 = db
        .query_row("SELECT COUNT(*) FROM connector_manifests", [], |r| r.get(0))
        .unwrap();
    assert_eq!(manifests, 0);
    let claimed: u32 = db
        .query_row(
            "SELECT COUNT(*) FROM provider_jobs WHERE state!='pending'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(claimed, 0);
    drop(client);
    server.shutdown().await.unwrap();
}
#[tokio::test]
async fn independent_prism_accepts_actual_task_recall_projection_through_public_sdk() {
    use connect_client::tasks::*;
    use connect_store::Scope;
    let (tmp, server, client, cid, provider) = fixture().await;
    drop(client);
    let mut config = ClientConfig::load(&tmp.path().join("state/reviews.toml")).unwrap();
    let credential = server
        .store
        .issue(
            &config.identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    config.credential_id = credential.id;
    config.credential = credential.token;
    let peer = ClientConfig::load(&tmp.path().join("state/agent.toml")).unwrap();
    let owner = Caller::open(&server, config);
    let seed = owner.send("task-history-seed", &cid, "Approved task color is violet.");
    let accepted_at = owner
        .history(&cid)
        .into_iter()
        .find(|m| m.id == seed)
        .unwrap()
        .accepted_at
        .expect("recorded message timestamp");
    let TaskOutcome::Record(task) = owner.task(TaskCommand::Create {
        request_id: "prism-task".into(),
        definition: TaskDefinition {
            conversation_id: cid.clone(),
            scope: TaskScope {
                operations: vec![
                    TaskPermission::Send,
                    TaskPermission::History,
                    TaskPermission::Inbox,
                ],
                recipients: vec![peer.identity_id],
                sms_enrollments: vec![],
            },
            expires_at: chrono::Utc::now().timestamp() + 600,
            initiating_event_id: None,
        },
    }) else {
        panic!("task created");
    };
    let question = TaskCommand::Invoke {
        request_id: "prism-task-question".into(),
        task_id: task.id.clone(),
        step_id: "ask".into(),
        operation: Box::new(Operation::Send {
            request_id: "prism-task-question".into(),
            conversation_id: cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all("What was approved?"),
        }),
        reply_to: None,
        wait_for_reply: true,
    };
    owner.task(question.clone());
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let TaskOutcome::Inbox { events, .. } = owner.task(TaskCommand::Inbox {
                task_id: task.id.clone(),
                after: None,
                limit: 100,
                wait_ms: 0,
            }) else {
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
    let event = owner
        .inbox()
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
    assert_eq!(owner.task(question.clone()), owner.task(question));
    worker.shutdown().await.unwrap();
    drop(owner);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn normalized_cancelled_task_reconciliation_retains_unassigned_reply_and_sources_once() {
    use connect_client::tasks::*;
    use connect_connector_api::lifecycle::Apply;
    use connect_store::Scope;
    let (tmp, server, client, cid, provider) = fixture().await;
    drop(client);
    let state = tmp.path().join("state");
    let mut config = ClientConfig::load(&state.join("reviews.toml")).unwrap();
    let key = server
        .store
        .issue(
            &config.identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap();
    config.credential_id = key.id;
    config.credential = key.token;
    let peer = ClientConfig::load(&state.join("agent.toml")).unwrap();
    let owner = Caller::open(&server, config);
    let TaskOutcome::Record(task) = owner.task(TaskCommand::Create {
        request_id: "late-task".into(),
        definition: TaskDefinition {
            conversation_id: cid.clone(),
            scope: TaskScope {
                operations: vec![
                    TaskPermission::Send,
                    TaskPermission::History,
                    TaskPermission::Inbox,
                ],
                recipients: vec![peer.identity_id],
                sms_enrollments: vec![],
            },
            expires_at: chrono::Utc::now().timestamp() + 600,
            initiating_event_id: None,
        },
    }) else {
        panic!("created task");
    };
    provider.inject(Injection::UncertainMessage);
    owner.task(TaskCommand::Invoke {
        request_id: "late-question".into(),
        task_id: task.id.clone(),
        step_id: "ask".into(),
        operation: Box::new(Operation::Send {
            request_id: "late-question".into(),
            conversation_id: cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all(
                "The approved task color is amber.",
            ),
        }),
        reply_to: None,
        wait_for_reply: true,
    });
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    let job = delivery(&owner, &cid, "uncertain").await;
    assert_eq!(provider.effects(&job), 1);
    owner.task(TaskCommand::Cancel {
        request_id: "cancel-uncertain-task".into(),
        task_id: task.id.clone(),
        reason: None,
    });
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
    let TaskOutcome::Replies { items, .. } = owner.task(TaskCommand::Replies {
        conversation_id: cid.clone(),
        after: None,
        limit: 100,
    }) else {
        panic!("ordinary replies");
    };
    assert_eq!(items.len(), 1);
    assert!(items[0].task_id.is_none() && items[0].reply_to.is_some());
    let TaskOutcome::Record(current) = owner.task(TaskCommand::Get {
        task_id: task.id.clone(),
    }) else {
        panic!("retained task");
    };
    assert_eq!(current.state, TaskState::Cancelled);
    let TaskOutcome::Inbox { events, .. } = owner.task(TaskCommand::Inbox {
        task_id: task.id,
        after: None,
        limit: 100,
        wait_ms: 0,
    }) else {
        panic!("task inbox");
    };
    assert!(events
        .iter()
        .all(|event| !matches!(event.data, TaskEventData::Reply(_))));
    // The journal holds the one submission of this task, however often its
    // outcome was asked for.
    let db = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
    let effects: u32 = db
        .query_row(
            "SELECT COUNT(DISTINCT original_seq) FROM durable_journal_facts WHERE subject_kind=?1",
            [32], // SUBJECT_TASK_EFFECT in connect-durable
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(effects, 1);
    let history = owner.history(&cid);
    assert_eq!(
        history
            .iter()
            .filter(|m| m.body.contains("Historical context:") && m.body.contains("amber"))
            .count(),
        1
    );
    let operator = ClientConfig::load(&state.join("operator.toml")).unwrap();
    let authority = server.store.authenticate(&operator.credential).unwrap();
    server
        .store
        .revoke(&authority, &peer.credential_id)
        .unwrap();
    assert!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &job)
            .await
            .is_err()
    );
    assert!(server
        .store
        .apply_connector_receipt(provider.name(), &receipt)
        .is_err());
    assert_eq!(provider.effects(&job), 1);
    worker.shutdown().await.unwrap();
    drop(owner);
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
#[tokio::test]
async fn requested_status_passes_run_one_at_a_time_and_never_send_again() {
    let (_tmp, server, client, cid, prism) = fixture().await;
    prism.inject(Injection::UncertainMessage);
    let provider = Arc::new(HeldStatus {
        prism: prism.clone(),
        reads: Default::default(),
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let reads = || provider.reads.load(std::sync::atomic::Ordering::SeqCst);
    let worker = Worker::with_drivers(server.service.clone(), vec![provider.clone()])
        .await
        .unwrap();
    client
        .request(Operation::Send {
            request_id: "status-pass".into(),
            conversation_id: cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all("Unclear provider answer"),
        })
        .unwrap();
    let id = delivery(&client, &cid, "uncertain").await;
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
    assert_eq!(delivery(&client, &cid, "uncertain").await, id);
    provider.release.add_permits(1);
    assert_eq!(delivery(&client, &cid, "delivered").await, id);
    // A settled send is not read again.
    worker.request_reconciliation().unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(reads(), 2);
    assert_eq!(prism.effects(&id), 1);
    worker.shutdown().await.unwrap();
    drop(client);
    server.shutdown().await.unwrap();
}
#[tokio::test]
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
    let (_tmp, server, client, _cid, _provider) = fixture().await;
    let worker = Worker::with_drivers(server.service.clone(), vec![Arc::new(SendOnly)])
        .await
        .unwrap();
    assert_eq!(
        worker.request_reconciliation().unwrap_err().code,
        "unsupported-connector-operation"
    );
    worker.shutdown().await.unwrap();
    drop(client);
    server.shutdown().await.unwrap();
}
