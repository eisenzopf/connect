#![recursion_limit = "256"]
//! An independent context adapter and real storage failure on today's server.
//!
//! The installation is made by the installed `connect init` and names the
//! adapter in its `server.toml`. The server is started with the adapter by the
//! start function `connect serve` uses; requests go through the public HTTP
//! interface.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/contributed_host.rs"]
mod support;
use async_trait::async_trait;
use connect_connector_api::{Completion, Connector, DeliveryRequest, Descriptor, Failure};
use connect_protocol::{Outcome, ReadinessState};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use support::Installation;

const CONNECTOR: &str = "research-assistant";

struct ResearchAssistant {
    calls: Arc<AtomicUsize>,
    /// The installation's state file. When set, the journal refuses every
    /// new fact from the moment the adapter has been called, so the answer
    /// cannot be saved.
    saves_fail_in: Option<std::path::PathBuf>,
    /// Told each time the adapter is about to give its answer to the host.
    answered: Arc<tokio::sync::Notify>,
}
const FAIL_SAVES: &str = "CREATE TRIGGER fail_result BEFORE INSERT ON durable_journal_facts BEGIN SELECT RAISE(FAIL, 'fixture commit failure'); END;";
#[async_trait]
impl Connector for ResearchAssistant {
    fn name(&self) -> &'static str {
        "research-assistant"
    }
    fn descriptor(&self) -> Descriptor {
        Descriptor {
            conversational: true,
            ..Descriptor::one_way(self.name())
        }
    }
    async fn deliver(
        &self,
        request: &DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<Completion, Failure> {
        permit.admit_effect()?;
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(state) = &self.saves_fail_in {
            rusqlite::Connection::open(state)
                .unwrap()
                .execute_batch(FAIL_SAVES)
                .unwrap();
        }
        assert!(request
            .context
            .as_deref()
            .unwrap()
            .contains("reference fact"));
        self.answered.notify_one();
        Ok(Completion {
            provider_id: "fixture-completion".into(),
            reply: Some("I retained the reference fact".into()),
        })
    }
}

async fn fixture() -> (Installation, Arc<ResearchAssistant>) {
    let installation = Installation::new(CONNECTOR).await;
    let adapter = Arc::new(ResearchAssistant {
        calls: Arc::new(AtomicUsize::new(0)),
        saves_fail_in: None,
        answered: Default::default(),
    });
    (installation, adapter)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_context_adapter_uses_composition_only_and_survives_restart() {
    let (f, adapter) = fixture().await;
    let server = f.start(vec![adapter.clone()]).await.unwrap();
    let receipt = f.say("one-logical-send", "reference fact: violet").await;
    f.delivery(CONNECTOR, "delivered").await;
    assert_eq!(
        f.say("one-logical-send", "reference fact: violet").await,
        receipt
    );
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    server.shutdown().await.unwrap();
    let server = f.start(vec![adapter.clone()]).await.unwrap();
    assert_eq!(
        f.say("one-logical-send", "reference fact: violet").await,
        receipt
    );
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_result_commit_updates_health_and_preserves_uncertain_work_without_resend() {
    let f = Installation::new(CONNECTOR).await;
    let db = rusqlite::Connection::open(f.state.join("state.sqlite3")).unwrap();
    let adapter = Arc::new(ResearchAssistant {
        calls: Arc::new(AtomicUsize::new(0)),
        saves_fail_in: Some(f.state.join("state.sqlite3")),
        answered: Default::default(),
    });
    let server = f.start(vec![adapter.clone()]).await.unwrap();
    let receipt = f.say("uncertain-send", "reference fact: violet").await;
    // The adapter has been called once and the journal refuses its answer.
    tokio::time::timeout(Duration::from_secs(20), adapter.answered.notified())
        .await
        .unwrap();
    // One refused result does not end the delivery worker: the job stays
    // admitted and is never sent again. The stop waits for the worker, which
    // by then has met the refusal, and is a clean stop.
    server.shutdown().await.unwrap();
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    db.execute_batch("DROP TRIGGER fail_result").unwrap();
    // The next start settles the admitted job as uncertain. The answer was
    // never saved and the provider is not asked a second time.
    let server = f.start(vec![adapter.clone()]).await.unwrap();
    f.delivery(CONNECTOR, "uncertain").await;
    let states: Vec<String> = f
        .deliveries(CONNECTOR)
        .await
        .into_iter()
        .map(|(_, state)| state)
        .collect();
    assert_eq!(states, ["uncertain"]);
    assert_eq!(
        f.say("uncertain-send", "reference fact: violet").await,
        receipt
    );
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    let Outcome::Health {
        readiness: Some(health),
        ..
    } = f.application().await.health().await.unwrap()
    else {
        panic!("health")
    };
    eprintln!("HEALTH {:?} {:?}", health.state, health.components);
    assert_eq!(health.state, ReadinessState::Ready);
    server.shutdown().await.unwrap();
}

/// The same adapter, but taking messages in from outside. Without a declared
/// secret nothing would stand for where they come from, so it is refused.
struct ReceivingWithoutSecret;
#[async_trait]
impl Connector for ReceivingWithoutSecret {
    fn name(&self) -> &'static str {
        CONNECTOR
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        let mut manifest = connect_connector_api::manifest::Manifest::messaging(self.descriptor());
        manifest
            .operations
            .insert(connect_connector_api::manifest::ConnectorOperation::MessageReceive);
        manifest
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adapter_without_a_secret_that_receives_from_outside_is_refused_at_start() {
    let f = Installation::new(CONNECTOR).await;
    match f.start(vec![Arc::new(ReceivingWithoutSecret)]).await {
        Ok(server) => {
            server.shutdown().await.unwrap();
            panic!("the server started")
        }
        Err(error) => assert!(
            format!("{error:#}").contains("Endpoint route differs from selected account reference"),
            "{error:#}"
        ),
    }
    let db = rusqlite::Connection::open(f.state.join("state.sqlite3")).unwrap();
    let manifests: u32 = db
        .query_row("SELECT COUNT(*) FROM connector_manifests", [], |r| r.get(0))
        .unwrap();
    assert_eq!(manifests, 0);
    // The adapter that is only called starts on the same installation.
    let (_, adapter) = fixture().await;
    f.start(vec![adapter])
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
}
