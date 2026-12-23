//! The common harness must reject an adapter that trusts unauthenticated
//! callbacks, and one that reads a voice status without naming the call it read.
use async_trait::async_trait;
use connect_connector_api::{
    conformance::{self, Fixture, Injection},
    lifecycle::*,
    manifest::*,
    Failure,
};
use connect_connector_template::LocalProvider;
#[derive(PartialEq)]
enum Fault {
    TrustsCallbacks,
    UnnamedVoice,
}
struct Broken(LocalProvider, Fault);
#[async_trait]
impl MessageExtension for Broken {
    async fn message_status(
        &self,
        id: &str,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<MessageReceipt, Failure> {
        self.0.message_status(id, permit).await
    }
    async fn send(
        &self,
        r: &MessageRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<MessageReceipt, Failure> {
        self.0.send(r, permit).await
    }
}
#[async_trait]
impl MediaExtension for Broken {
    async fn open(&self, r: &VoiceRequest) -> Result<Observation, Failure> {
        self.0.open(r).await
    }
    async fn reconcile(&self, id: &str) -> Result<Observation, Failure> {
        let mut seen = self.0.reconcile(id).await?;
        if self.1 == Fault::UnnamedVoice {
            seen.external_id = None;
        }
        Ok(seen)
    }
    async fn close(&self, id: &str) -> Result<Observation, Failure> {
        self.0.close(id).await
    }
    async fn exchange(&self, id: &str, pcm: &[i16]) -> Result<Vec<i16>, Failure> {
        self.0.exchange(id, pcm).await
    }
}
#[async_trait]
impl Fixture for Broken {
    fn manifest(&self) -> Manifest {
        Fixture::manifest(&self.0)
    }
    fn configuration(&self) -> std::collections::BTreeMap<String, String> {
        Fixture::configuration(&self.0)
    }
    fn readiness(&self) -> Readiness {
        Fixture::readiness(&self.0)
    }
    fn inject(&self, mode: Injection) {
        self.0.inject(mode);
    }
    fn restart(&mut self) -> Result<(), Failure> {
        self.0.restart()
    }
    fn effects(&self, id: &str) -> usize {
        self.0.effects(id)
    }
    fn independent_message(&self, id: &str, body: &str) -> Result<IncomingMessage, Failure> {
        self.0.independent_message(id, body)
    }
    fn authenticate_callback(&self, body: &[u8], auth: &[u8]) -> Result<Observation, Failure> {
        if self.1 != Fault::TrustsCallbacks {
            return self.0.authenticate_callback(body, auth);
        }
        serde_json::from_slice(body).map_err(|_| Failure::Rejected)
    }
    fn signed_callback(&self, event: &Observation) -> (Vec<u8>, Vec<u8>) {
        self.0.signed_callback(event)
    }
}
async fn failed_checks(fault: Fault) -> Vec<String> {
    let tmp = tempfile::tempdir().unwrap();
    let provider = LocalProvider::open_fixture(tmp.path().join("provider.json")).unwrap();
    let report = conformance::run(&mut Broken(provider, fault)).await;
    assert!(!report.passed());
    let failed = report.checks.into_iter().filter(|c| !c.passed);
    failed.map(|c| c.name).collect()
}
#[tokio::test]
async fn unauthenticated_adapter_fails_expected_mandatory_checks() {
    assert_eq!(
        failed_checks(Fault::TrustsCallbacks).await,
        ["invalid-callback-auth", "tampered-callback"]
    );
}
#[tokio::test]
async fn a_voice_status_without_the_provider_reference_fails_reconciliation() {
    assert_eq!(
        failed_checks(Fault::UnnamedVoice).await,
        ["unknown-voice-reconcile"]
    );
}
