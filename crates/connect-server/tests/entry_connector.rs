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
}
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
        assert!(request
            .context
            .as_deref()
            .unwrap()
            .contains("reference fact"));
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
    let (f, adapter) = fixture().await;
    let db = rusqlite::Connection::open(f.state.join("state.sqlite3")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_result BEFORE UPDATE OF provider_id ON provider_jobs BEGIN SELECT RAISE(FAIL, 'fixture commit failure'); END;").unwrap();
    let server = f.start(vec![adapter.clone()]).await.unwrap();
    let receipt = f.say("uncertain-send", "reference fact: violet").await;
    tokio::time::timeout(Duration::from_secs(20), server.service.readiness.failed())
        .await
        .unwrap();
    let Outcome::Health {
        readiness: Some(health),
        ..
    } = f.application().await.health().await.unwrap()
    else {
        panic!("health")
    };
    assert_eq!(health.state, ReadinessState::Unavailable);
    assert!(health
        .components
        .iter()
        .any(|c| c.component == "provider-delivery" && c.reason == "worker-exited"));
    assert_eq!(f.say("uncertain-send", "reference fact: violet").await, receipt);
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    db.execute_batch("DROP TRIGGER fail_result").unwrap();
    assert_eq!(server.store.recover_provider_jobs().unwrap(), 1);
    let state: String = db
        .query_row("SELECT state FROM provider_jobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(state, "uncertain");
    // The server whose delivery worker ended does not report a clean stop.
    assert!(server.shutdown().await.is_err());
    let server = f.start(vec![adapter.clone()]).await.unwrap();
    assert_eq!(f.say("uncertain-send", "reference fact: violet").await, receipt);
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    server.shutdown().await.unwrap();
}
