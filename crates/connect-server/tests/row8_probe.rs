#![recursion_limit = "256"]
//! Probe, not for delivery: which connectors today's host refuses to compose.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/contributed_host.rs"]
mod support;
use connect_connector_api::{Completion, Connector, DeliveryRequest, Descriptor, Failure};
use std::sync::Arc;

struct ReceiveOnly;
#[async_trait::async_trait]
impl Connector for ReceiveOnly {
    fn name(&self) -> &'static str {
        "receive-only"
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        let mut manifest = connect_connector_api::manifest::Manifest::messaging(self.descriptor());
        manifest.operations =
            [connect_connector_api::manifest::ConnectorOperation::MessageReceive].into();
        manifest
    }
    async fn deliver(
        &self,
        _: &DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<Completion, Failure> {
        permit.admit_effect()?;
        panic!("never")
    }
}
struct ResearchAssistant;
#[async_trait::async_trait]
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
        _: &DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<Completion, Failure> {
        permit.admit_effect()?;
        Ok(Completion {
            provider_id: "fixture-completion".into(),
            reply: Some("I retained the reference fact".into()),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_receive_only() {
    let installation = support::Installation::new("receive-only").await;
    match installation.start(vec![Arc::new(ReceiveOnly)]).await {
        Ok(server) => {
            println!("PROBE receive-only: STARTED");
            server.shutdown().await.unwrap();
        }
        Err(error) => println!("PROBE receive-only: REFUSED: {error:#}"),
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_no_secret_field() {
    let installation = support::Installation::new("research-assistant").await;
    match installation.start(vec![Arc::new(ResearchAssistant)]).await {
        Ok(server) => {
            println!("PROBE research-assistant: STARTED");
            server.shutdown().await.unwrap();
        }
        Err(error) => println!("PROBE research-assistant: REFUSED: {error:#}"),
    }
}
