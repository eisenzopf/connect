//! Trusted fixture host. Exact provider receipts are controlled; native source,
//! current source custody, public HTTP observation reads and handoffs are real.
use super::*;
use connect_client::application::{ApplicationClient, ApplicationOperation};
use connect_protocol::{events::*, tasks::*, Outcome};
use connect_store::{
    AssistantProviderApplied, AssistantProviderContext, AssistantProviderCreated, Store,
};
use std::sync::Arc;
#[derive(Default)]
struct SourceChanges(tokio::sync::Notify);

impl connect_store::StoreChangeSignal for SourceChanges {
    fn changed(&self, change: &connect_store::StoreChange) {
        use connect_store::StoreChange::*;
        if matches!(
            change,
            PeerAuthority | SessionAuthority | SessionLifecycle | RecoverSessions
        ) || matches!(change, SessionInput(id) if id == "native-session")
        {
            self.0.notify_one();
        }
    }
}

// A hint only permits a new authorized read. A coalesced notification
// cannot move the original deadline or count as a successful publication.
async fn with_source_changes<T>(
    f: &Fixture,
    context: &str,
    transient: &[&str],
    mut attempt: impl FnMut() -> connect_protocol::Result<T>,
) -> T {
    let changes = Arc::new(SourceChanges::default());
    let signal: Arc<dyn connect_store::StoreChangeSignal> = changes.clone();
    f.server.store.register_store_changes(&signal).unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut last = false;
    loop {
        match attempt() {
            Ok(value) => return value,
            Err(e) if !last && transient.contains(&e.code.as_str()) => {
                last = tokio::time::Instant::now() >= until
                    || tokio::time::timeout_at(until, changes.0.notified())
                        .await
                        .is_err();
            }
            Err(e) => panic!("{context}: {}", e.code),
        }
    }
}

pub(super) struct Host {
    pub work: ObservationWork,
    publisher: String,
    captures: Vec<(
        AssistantProviderContext,
        Arc<AssistantProviderApplied>,
        Arc<AssistantProviderCreated>,
        connect_service::ProviderObservationSource,
    )>,
}

// Match assistant_vapi's receipt admission. Only a refused lock or BEGIN
// carries a release to wait for. Keep the exact provider receipt throughout.
// An uncertain write or provider call must never be resubmitted.
async fn receipt_admission<R: Send + Sync + 'static, T: Send + 'static>(
    store: &Arc<Store>,
    receipt: Arc<R>,
    attempt: fn(&Store, &R) -> connect_protocol::Result<T>,
) -> T {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let store = store.clone();
        let original = receipt.clone();
        let (result, mut wake) = tokio::task::spawn_blocking(move || {
            Store::assistant_attempt(|| attempt(&store, &original))
        })
        .await
        .unwrap();
        match result {
            Ok(value) => return value,
            Err(error) if error.code == "authority-busy" && wake.blocked() => {
                assert!(
                    tokio::time::timeout_at(until, wake.released())
                        .await
                        .is_ok()
                        && tokio::time::Instant::now() < until,
                    "provider receipt admission timed out: {error:?}"
                );
            }
            Err(error) => panic!("provider receipt refused: {error:?}"),
        }
    }
}

async fn task(api: &mut ApplicationClient, command: TaskCommand) -> TaskOutcome {
    let op = ApplicationOperation::try_from(connect_protocol::Operation::Task {
        request: Box::new(TaskRequest::new(command)),
    })
    .unwrap();
    let Outcome::Task(outcome) = api.execute(op).await.unwrap() else {
        panic!("task result")
    };
    *outcome
}
pub(super) async fn prepare(f: &Fixture, identity: &str, cid: &str, source: &str) -> Host {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
            "task_create",
            "task_invoke",
            "task_get",
            "task_effect_get",
            "session.observation.publish",
        ]
        .map(str::to_owned),
    );
    let publisher = f
        .server
        .store
        .issue(identity, scope, chrono::Utc::now().timestamp() + 600)
        .unwrap();
    let mut cfg = canonical_http_config(f);
    cfg.credential = publisher.token;
    let mut api = ApplicationClient::open(cfg).await.unwrap();
    let alias = f.server.store.identity(identity).unwrap().alias;
    api.negotiate_tasks(&format!("connect:{alias}@local"), Some(cid))
        .await
        .unwrap();
    let recipients = f
        .server
        .store
        .membership_snapshot(&publisher.id, cid)
        .unwrap()
        .participants
        .into_iter()
        .filter(|p| p.active)
        .map(|p| p.identity_id)
        .collect();
    let TaskOutcome::Record(record) = task(
        &mut api,
        TaskCommand::Create {
            request_id: "worker-task".into(),
            definition: TaskDefinition {
                conversation_id: cid.into(),
                scope: TaskScope {
                    sms_enrollments: vec![],
                    operations: vec![TaskPermission::Send, TaskPermission::History],
                    recipients,
                },
                expires_at: chrono::Utc::now().timestamp() + 500,
                initiating_event_id: None,
            },
        },
    )
    .await
    else {
        panic!("task")
    };
    let TaskOutcome::Tool(TaskToolResult::Pending {
        effect_id: Some(effect),
        ..
    }) = task(
        &mut api,
        TaskCommand::Invoke {
            request_id: "worker-question".into(),
            task_id: record.id.clone(),
            step_id: "question".into(),
            operation: Box::new(connect_protocol::Operation::Send {
                request_id: "worker-question".into(),
                conversation_id: cid.into(),
                message: connect_protocol::messages::MessageDraft::text_all(
                    "Please consider the application's independently approved handoff decision",
                ),
            }),
            reply_to: None,
            wait_for_reply: true,
        },
    )
    .await
    else {
        panic!("pending question")
    };
    let binding = f
        .server
        .store
        .prepare_task_observation_binding(&publisher.id, &record.id, &effect)
        .unwrap();
    let work = binding.descriptor().clone();
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: "worker-provider-endpoint".into(),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: "worker-provider".into(),
                    kind: "service".into(),
                    platform: "controlled-fixture".into(),
                },
                transport: EndpointTransport::VapiVoice,
                address: "worker-provider-fixture".into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("worker_fixture_secret".into()),
            },
        )
        .unwrap()
    else {
        panic!("endpoint")
    };
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "worker-verify-provider".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "controlled-fixture".into(),
            },
        )
        .unwrap();
    // Read the AI's own visible promoted connection. A historical preparation
    // cannot supply the generation for the current assistant source.
    let snapshot = unless_busy(|| {
        f.server.store.conversation_snapshot(
            &publisher.id,
            cid,
            serde_json::from_value(json!({})).unwrap(),
        )
    })
    .unwrap();
    let generation = snapshot
        .items
        .into_iter()
        .find_map(|item| match item {
            SnapshotItem::Connection(connection)
                if connection.session_id == "native-session"
                    && connection.connection_id == source =>
            {
                Some(connection.generation)
            }
            _ => None,
        })
        .expect("promoted AI connection missing from current authorized snapshot");
    let mut captures = vec![];
    for index in 0..2 {
        let selected = with_source_changes(
            f,
            "actual AI source",
            &["authority-busy", "not-ready", "storage-unavailable"],
            || {
                f.server.service.try_assistant_context_read(
                    &publisher.id,
                    source,
                    generation,
                    &endpoint_id,
                )
            },
        )
        .await;
        let context = f
            .server
            .service
            .prepare_assistant_provider(&format!("worker-provider-{index}"), selected)
            .unwrap();
        let read = f
            .server
            .service
            .try_assistant_provider_read(&context)
            .unwrap();
        let (attempt, read) = f
            .server
            .service
            .begin_assistant_provider(context.clone(), read)
            .unwrap();
        drop(read);
        let created = Arc::new(
            attempt
                .created(format!("worker-provider-reference-{index}"))
                .unwrap(),
        );
        receipt_admission(
            &f.server.store,
            created.clone(),
            Store::record_native_assistant_provider_created,
        )
        .await;
        let read = f
            .server
            .service
            .try_assistant_provider_read(&context)
            .unwrap();
        let json = read.context_json().unwrap().to_owned();
        let view: connect_protocol::ContextView = serde_json::from_str(&json).unwrap();
        assert!(view
            .items
            .iter()
            .any(|item| item.kind == "message" && item.source_id == work.question_id));
        let (export, read) = f
            .server
            .service
            .begin_assistant_export(context.clone(), read)
            .unwrap();
        drop(read);
        let applied = Arc::new(export.acknowledged(&json).unwrap());
        receipt_admission(
            &f.server.store,
            applied.clone(),
            Store::record_native_assistant_delivered,
        )
        .await;
        let captured = f
            .server
            .service
            .bind_assistant_observation_source_with_work(
                &publisher.id,
                &context,
                applied.clone(),
                ObservationCapabilities {
                    transcript: true,
                    actions: vec!["handoff".into()],
                    ..Default::default()
                },
                Some(binding.clone()),
            )
            .unwrap();
        captures.push((context, applied, created, captured));
    }
    Host {
        work,
        publisher: publisher.id,
        captures,
    }
}
impl Host {
    pub async fn publish(&self, f: &Fixture) {
        for (index, (context, applied, _, source)) in self.captures.iter().enumerate() {
            let request = AgentObservationContent::Action {
                name: Some("handoff".into()),
                call_id: Some("same-tool-call".into()),
                phase: AgentActionPhase::Requested,
                arguments: Some(
                    json!({"task_id":"model-forged-task","effect_id":"model-forged-effect","operation_id":"model-forged-operation","target":"model-forged-target"}),
                ),
                result: None,
                completeness: AgentCompleteness::Final,
            };
            for (sequence, content) in [
                AgentObservationContent::Transcript {
                    text: Some("partial suggestion".into()),
                    speaker_role: Some(AgentSpeakerRole::User),
                    completeness: AgentCompleteness::Partial,
                },
                request.clone(),
                request,
                AgentObservationContent::Action {
                    name: Some("handoff".into()),
                    call_id: Some("same-tool-call".into()),
                    phase: AgentActionPhase::ResultObserved,
                    arguments: None,
                    result: Some(json!({"completed":true})),
                    completeness: AgentCompleteness::Final,
                },
            ]
            .into_iter()
            .enumerate()
            {
                let draft = ObservationDraft::Agent {
                    observation: AgentObservation {
                        local_sequence: sequence as u64 + 1,
                        capture_complete: false,
                        missing_before: None,
                        provider_session_id: Some(format!("worker-provider-reference-{index}")),
                        provider_event_id: Some("same-provider-event".into()),
                        captured_at: chrono::Utc::now().timestamp(),
                        content,
                    },
                };
                let operation = format!("worker-{index}-{sequence}");
                with_source_changes(
                    f,
                    "publish controlled provider data",
                    &["authority-busy", "storage-unavailable"],
                    || {
                        f.server
                            .service
                            .try_assistant_memory_read(context, applied)
                            .and_then(|read| {
                                f.server.service.publish_assistant_observation(
                                    source,
                                    &read,
                                    &operation,
                                    draft.clone(),
                                )
                            })
                    },
                )
                .await;
            }
        }
    }
    pub async fn page(&self, f: &Fixture, cid: &str) -> Vec<SessionObservation> {
        let identity = f
            .server
            .store
            .revalidate(&self.publisher)
            .unwrap()
            .identity_id;
        self.page_as(f, cid, &identity)
            .await
            .observations
            .into_iter()
            .filter(|v| v.work.as_ref() == Some(&self.work))
            .collect()
    }
    pub async fn page_as(&self, f: &Fixture, cid: &str, identity: &str) -> ObservationPage {
        let key = f
            .server
            .store
            .issue(
                &identity,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut cfg = canonical_http_config(f);
        cfg.credential = key.token;
        let mut api = ApplicationClient::open(cfg).await.unwrap();
        let op = ApplicationOperation::try_from(connect_protocol::Operation::SessionObservations {
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            query: ObservationQuery::default(),
        })
        .unwrap();
        let Outcome::SessionObservations(page) = api.execute(op).await.unwrap() else {
            panic!("observation page")
        };
        page
    }
    // The real Session end joins registered hosts before committing success.
    // Keep both providers live until that callback owns their exact releases.
    pub(super) fn release_on_end(
        self,
        f: &Fixture,
        cid: &str,
    ) -> tokio::sync::oneshot::Receiver<()> {
        assert_eq!(self.captures.len(), 2);
        assert_eq!(
            f.server
                .store
                .require_session_provider_releases(cid, "native-session")
                .unwrap_err()
                .code,
            "reconciliation-required"
        );
        let (done, released) = tokio::sync::oneshot::channel();
        let host = SessionRelease {
            conversation: cid.into(),
            store: f.server.store.clone(),
            pending: std::sync::Mutex::new(Some((self, done))),
        };
        f.server
            .service
            .install_session_initializer("chain-providers", Arc::new(host))
            .unwrap();
        released
    }

    pub async fn close(self, store: &Arc<Store>) {
        for (_, _, created, source) in self.captures {
            source.close();
            let end = receipt_admission(store, created, Store::begin_native_assistant_end).await;
            receipt_admission(
                store,
                Arc::new(end.closed()),
                Store::record_native_assistant_closed,
            )
            .await;
        }
    }
}

struct SessionRelease {
    conversation: String,
    store: Arc<Store>,
    pending: std::sync::Mutex<Option<(Host, tokio::sync::oneshot::Sender<()>)>>,
}

#[async_trait::async_trait]
impl connect_service::SessionInitializer for SessionRelease {
    async fn initialize(
        &self,
        _: connect_service::SessionInitialization,
    ) -> connect_protocol::Result<()> {
        Ok(())
    }

    async fn release_session(&self, cid: &str, sid: &str) -> connect_protocol::Result<()> {
        if cid != self.conversation || sid != "native-session" {
            return Ok(());
        }
        assert!(!self.store.session_hosts_open(cid, sid)?);
        let (host, done) = self
            .pending
            .lock()
            .unwrap()
            .take()
            .expect("duplicate provider release");
        host.close(&self.store).await;
        self.store.require_session_provider_releases(cid, sid)?;
        done.send(()).expect("Session end lost its fixture owner");
        Ok(())
    }

    fn cancel(&self) {}

    async fn drain(&self) -> connect_protocol::Result<()> {
        assert!(self.pending.lock().unwrap().is_none());
        Ok(())
    }
}
