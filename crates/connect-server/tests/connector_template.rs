#![recursion_limit = "256"]
//! The contribution template on today's server.
//!
//! The installation is made by the installed `connect init`, the connector is
//! named in its `server.toml`, and the server is started with the connector by
//! the start function `connect serve` uses. Conversations and messages go
//! through the public HTTP interface. Where a test looks at saved receipts it
//! says so.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/contributed_host.rs"]
mod support;
use connect_connector_api::{
    conformance::{Fixture, Injection},
    Connector,
};
use connect_connector_template::LocalProvider;
use connect_server::{canonical::RunningCanonicalServer, providers::Worker};
use std::sync::Arc;
use support::{Installation, ROUTE};

const CONNECTOR: &str = "local-contributor";

fn open(installation: &Installation) -> Arc<LocalProvider> {
    Arc::new(LocalProvider::open_fixture(installation.fixture.clone()).unwrap())
}
/// An installation with the template named in it, the template's provider and
/// today's server running both.
async fn fixture() -> (Installation, RunningCanonicalServer, Arc<LocalProvider>) {
    let installation = Installation::new(CONNECTOR).await;
    let provider = open(&installation);
    let server = installation.start(vec![provider.clone()]).await.unwrap();
    (installation, server, provider)
}
fn database(installation: &Installation) -> rusqlite::Connection {
    rusqlite::Connection::open(installation.state.join("state.sqlite3")).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn template_context_and_independent_contact_survive_host_and_adapter_restart() {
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
        .any(|body| body.contains("Historical sources:") && body.contains("violet")));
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
    f.wait_for_body(&["amber", "Current request:"]).await;
    let next = f
        .delivery_where(CONNECTOR, |job, state| job != id && state == "delivered")
        .await;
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

/// What a refused start may leave behind: no connector contract. (No message
/// can be waiting for a connector that no server has carried yet, so there is
/// no work a refused start could take.)
fn no_contract_saved(f: &Installation) {
    let db = database(f);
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
async fn duplicate_composition_is_rejected_before_worker_claims() {
    let f = Installation::new(CONNECTOR).await;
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
        manifest::{ConfigField, Manifest, Readiness},
        Completion, DeliveryRequest, Failure,
    };
    /// A connector under `name` whose settings are in order, so that only the
    /// fault each test names can refuse it.
    fn settings(name: &'static str) -> (Manifest, std::collections::BTreeMap<String, String>) {
        let mut manifest = Manifest::messaging(connect_connector_api::Descriptor::one_way(name));
        manifest.configuration = vec![ConfigField {
            name: "account-key".into(),
            required: true,
            secret: true,
        }];
        (
            manifest,
            [("account-key".into(), format!("secret:{}", support::SECRET))].into(),
        )
    }
    struct MissingSecret;
    #[async_trait]
    impl Connector for MissingSecret {
        fn name(&self) -> &'static str {
            "missing-secret"
        }
        fn manifest(&self) -> Manifest {
            settings(self.name()).0
        }
        fn configuration(&self) -> std::collections::BTreeMap<String, String> {
            settings(self.name()).1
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
            let mut value = settings(self.name()).0;
            // A messaging-only connector cannot claim live media without its
            // explicit media contract in the current manifest format.
            if self.claims_media {
                value
                    .operations
                    .insert(connect_connector_api::manifest::ConnectorOperation::LiveMedia);
            }
            value
        }
        fn configuration(&self) -> std::collections::BTreeMap<String, String> {
            settings(self.name()).1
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
    // One installation per faulty connector, each naming that connector as an
    // operator would, so the account and Endpoint settings are in order and
    // only the connector's own fault can refuse the start.
    let f = Installation::new("missing-secret").await;
    let told = refused(&f, vec![Arc::new(MissingSecret)]).await;
    assert!(told.contains("Connector is not ready"), "{told}");
    no_contract_saved(&f);

    let f = Installation::new("unsupported").await;
    refused(&f, vec![Arc::new(Unsupported { claims_media: true })]).await;
    no_contract_saved(&f);
    // The same connector without the claim starts on the same installation.
    f.start(vec![Arc::new(Unsupported {
        claims_media: false,
    })])
    .await
    .expect("the claim was the only fault")
    .shutdown()
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn normalized_host_receipts_preserve_sources_terminal_order_and_current_authority() {
    use connect_connector_api::lifecycle::*;
    let (f, server, provider) = fixture().await;
    f.say("source-check", "Source color is violet.").await;
    let id = f.delivery(CONNECTOR, "delivered").await;
    let receipt = server
        .store
        .connector_receipt(&id, provider.name())
        .unwrap();
    assert!(!receipt.reply_sources.is_empty());
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &receipt)
            .unwrap(),
        Apply::Duplicate
    );
    let before = f.messages().await.len();
    let mut forged = receipt.clone();
    forged.observation.event_id = "forged-source".into();
    forged.reply_sources = vec!["foreign-conversation-source".into()];
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &forged)
            .unwrap_err()
            .code,
        "invalid-request"
    );
    assert_eq!(f.messages().await.len(), before);
    let mut older = receipt.clone();
    older.reply = None;
    older.reply_sources.clear();
    older.observation.event_id = "late-acceptance".into();
    older.observation.state = State::Message(MessageState::Accepted);
    older.observation.verification = Verification::VerifiedCallback;
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &older)
            .unwrap(),
        Apply::Older
    );
    assert_eq!(
        server
            .store
            .connector_receipt(&id, provider.name())
            .unwrap(),
        receipt
    );
    let mut contradictory = older;
    contradictory.observation.event_id = "conflicting-terminal".into();
    contradictory.observation.state = State::Message(MessageState::Failed);
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &contradictory)
            .unwrap_err()
            .code,
        "conflict"
    );
    let contact = provider
        .independent_message("contact-auth", "An independent incoming contact.")
        .unwrap();
    Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &contact).unwrap();
    let authority = server.store.authenticate(&f.operator.credential).unwrap();
    server
        .store
        .revoke(&authority, &f.assistant_credential)
        .unwrap();
    // The outcome of a request that already left is recorded whatever became
    // of the authority it was sent on, so the replay of the retained receipt
    // is still answered as a duplicate. Its reply is withheld; nothing new
    // comes in on the revoked route.
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &receipt)
            .unwrap(),
        Apply::Duplicate
    );
    assert!(Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &contact).is_err());
    assert!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &id)
            .await
            .is_err()
    );
    server.shutdown().await.unwrap();
}

/// The template, with the provider's final callback arriving at the host
/// before the answer to the attempt that caused it.
struct CallbackFirst {
    provider: Arc<LocalProvider>,
    service: std::sync::OnceLock<Arc<connect_service::Service>>,
    /// What the host answered to the callback and then to the attempt's answer.
    applied: std::sync::Mutex<Vec<connect_connector_api::lifecycle::Apply>>,
    answers: std::sync::Mutex<Vec<connect_connector_api::lifecycle::MessageReceipt>>,
    /// Told once the first attempt has given its answer to the server.
    answered: tokio::sync::Notify,
    /// Only the first attempt is overtaken by its callback.
    overtaken: std::sync::atomic::AtomicBool,
}
#[async_trait::async_trait]
impl Connector for CallbackFirst {
    fn name(&self) -> &'static str {
        self.provider.name()
    }
    fn descriptor(&self) -> connect_connector_api::Descriptor {
        self.provider.descriptor()
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        Connector::manifest(self.provider.as_ref())
    }
    fn configuration(&self) -> std::collections::BTreeMap<String, String> {
        Connector::configuration(self.provider.as_ref())
    }
    fn message_extension(&self) -> Option<&dyn connect_connector_api::lifecycle::MessageExtension> {
        self.provider.message_extension()
    }
    async fn deliver(
        &self,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::Completion, connect_connector_api::Failure> {
        self.provider.deliver(request, permit).await
    }
    async fn deliver_observed(
        &self,
        mutation_id: &str,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        use connect_connector_api::lifecycle::*;
        let mut response = self
            .provider
            .deliver_observed(mutation_id, request, permit)
            .await?;
        if self
            .overtaken
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return Ok(response);
        }
        let mut final_receipt = response.clone();
        final_receipt.reply = None;
        final_receipt.reply_sources.clear();
        final_receipt.observation.event_id = "final-first".into();
        final_receipt.observation.verification = Verification::VerifiedCallback;
        let (body, signature) = self.provider.signed_callback(&final_receipt.observation);
        final_receipt.observation = self
            .provider
            .authenticate_callback(&body, &signature)
            .unwrap();
        let service = self.service.get().expect("the server is running").clone();
        let provider = self.provider.clone();
        response.observation.state = State::Message(MessageState::Accepted);
        let answer = response.clone();
        let applied = tokio::task::spawn_blocking(move || {
            let callback =
                Worker::observe(service.as_ref(), provider.as_ref(), &final_receipt).unwrap();
            let attempt = service
                .store
                .apply_connector_receipt(provider.name(), &answer)
                .unwrap();
            [callback, attempt]
        })
        .await
        .unwrap();
        self.applied.lock().unwrap().extend(applied);
        self.answers.lock().unwrap().push(response.clone());
        self.answered.notify_one();
        // The server's own worker saves this answer once more.
        Ok(response)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn final_callback_before_attempt_response_retains_answer_once() {
    use connect_connector_api::lifecycle::*;
    let f = Installation::new(CONNECTOR).await;
    let provider = open(&f);
    let driver = Arc::new(CallbackFirst {
        provider: provider.clone(),
        service: Default::default(),
        applied: Default::default(),
        answers: Default::default(),
        answered: Default::default(),
        overtaken: Default::default(),
    });
    let server = f.start(vec![driver.clone()]).await.unwrap();
    driver.service.set(server.service.clone()).ok().unwrap();
    f.say("callback-before-response", "Approved color is violet.")
        .await;
    let job = f.delivery(CONNECTOR, "delivered").await;
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        driver.answered.notified(),
    )
    .await
    .expect("the attempt gave its answer");
    // The callback is applied; the attempt's own answer, arriving after it,
    // is the older fact; the same answer again changes nothing.
    assert_eq!(
        *driver.applied.lock().unwrap(),
        [Apply::Applied, Apply::Older]
    );
    let response = driver.answers.lock().unwrap()[0].clone();
    assert_eq!(
        server
            .store
            .apply_connector_receipt(provider.name(), &response)
            .unwrap(),
        Apply::Duplicate
    );
    assert_eq!(
        f.bodies()
            .await
            .iter()
            .filter(|body| body.contains("Historical sources:"))
            .count(),
        1
    );
    assert_eq!(provider.effects(&job), 1);
    assert!(!server
        .store
        .connector_receipt(&job, provider.name())
        .unwrap()
        .reply_sources
        .is_empty());
    assert_eq!(f.delivery(CONNECTOR, "delivered").await, job);
    // The server's worker saved the overtaken answer and goes on working: the
    // next message is delivered by the same server, which then stops cleanly.
    f.say("after-the-overtaken-answer", "Is the worker still there?")
        .await;
    let next = f
        .delivery_where(CONNECTOR, |found, state| {
            found != job && state == "delivered"
        })
        .await;
    assert_eq!(provider.effects(&next), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_incoming_replay_checks_current_expiry_and_external_binding() {
    // The route's credential lives for a few seconds, so the test meets its
    // real end. Saved credentials cannot be edited from outside the server.
    let life = std::time::Duration::from_secs(4);
    let f = Installation::with_route_credential_life(CONNECTOR, life).await;
    let issued = std::time::Instant::now();
    let provider = open(&f);
    let server = f.start(vec![provider.clone()]).await.unwrap();
    let contact = provider
        .independent_message("expiry-contact", "Independent incoming message.")
        .unwrap();
    let id = Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &contact).unwrap();
    let mut reused = contact.clone();
    reused.mutation_id = "another-logical-id".into();
    assert!(Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &reused).is_err());
    tokio::time::sleep((life + std::time::Duration::from_secs(2)).saturating_sub(issued.elapsed()))
        .await;
    assert!(Worker::receive(server.service.as_ref(), provider.as_ref(), ROUTE, &contact).is_err());
    // Today's server keeps an incoming message as the message itself in the
    // conversation's journal, bound to its route and the peer's ID. It is
    // there once, whatever was refused after it.
    assert_eq!(
        f.messages()
            .await
            .iter()
            .filter(|m| m.id == id && m.body == "Independent incoming message.")
            .count(),
        1
    );
    assert_eq!(
        f.bodies()
            .await
            .iter()
            .filter(|body| body.contains("Independent incoming message."))
            .count(),
        1
    );
    server.shutdown().await.unwrap();
}

/// A connector that brings messages in and cannot send. What it receives
/// comes from outside, so it declares the key it checks its callbacks with.
struct ReceiveOnly;
/// Calls of the connector's sending entry, which must stay at none.
static RECEIVE_ONLY_SENDS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
#[async_trait::async_trait]
impl Connector for ReceiveOnly {
    fn name(&self) -> &'static str {
        "receive-only"
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        let mut manifest = connect_connector_api::manifest::Manifest::messaging(self.descriptor());
        manifest.operations =
            [connect_connector_api::manifest::ConnectorOperation::MessageReceive].into();
        manifest.configuration = vec![connect_connector_api::manifest::ConfigField {
            name: "callback-key".into(),
            required: true,
            secret: true,
        }];
        manifest
    }
    fn configuration(&self) -> std::collections::BTreeMap<String, String> {
        [("callback-key".into(), format!("secret:{}", support::SECRET))].into()
    }
    async fn deliver(
        &self,
        _: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::Completion, connect_connector_api::Failure> {
        RECEIVE_ONLY_SENDS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        permit.admit_effect()?;
        Err(connect_connector_api::Failure::Rejected)
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receive_only_manifest_retains_ingress_but_fails_outbound_before_claim_or_provider_call() {
    use connect_client::application::ApplicationOperation;
    use connect_connector_api::{
        lifecycle::{IncomingMessage, Verification},
        manifest::ConnectorOperation,
    };
    use connect_protocol::{Operation, Outcome};
    // On an ordinary account a connector that cannot send is refused, and so
    // is a connector that can send on an account marked receive-only.
    let ordinary = Installation::new("receive-only").await;
    let told = refused(&ordinary, vec![Arc::new(ReceiveOnly)]).await;
    assert!(
        told.contains("Canonical message routes require sending capability"),
        "{told}"
    );
    no_contract_saved(&ordinary);
    let marked = Installation::receive_only(CONNECTOR).await;
    let told = refused(&marked, vec![open(&marked)]).await;
    assert!(
        told.contains(
            "A receive-only message account requires a connector that receives and cannot send"
        ),
        "{told}"
    );
    no_contract_saved(&marked);

    let f = Installation::receive_only("receive-only").await;
    let driver = Arc::new(ReceiveOnly);
    let server = f.start(vec![driver.clone()]).await.unwrap();
    let connection = database(&f);
    assert_eq!(
        server
            .store
            .require_connector_operation(driver.name(), ConnectorOperation::MessageSend)
            .unwrap_err()
            .code,
        "unsupported-connector-operation"
    );
    let incoming = IncomingMessage {
        mutation_id: "independent-incoming".into(),
        external_id: "external-contact".into(),
        body: "Independent incoming contact".into(),
        verification: Verification::VerifiedCallback,
    };
    let id = Worker::receive(server.service.as_ref(), driver.as_ref(), ROUTE, &incoming).unwrap();
    assert_eq!(
        Worker::receive(server.service.as_ref(), driver.as_ref(), ROUTE, &incoming).unwrap(),
        id
    );
    let response = f
        .say("native-response", "Ordinary communication remains visible")
        .await;
    let mut app = f.application().await;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let status = Operation::ProviderStatus {
                conversation_id: f.conversation.clone(),
            };
            let Outcome::ProviderStatus { deliveries } = app
                .execute(ApplicationOperation::try_from(status).unwrap())
                .await
                .unwrap()
            else {
                panic!()
            };
            if deliveries.iter().any(|delivery| delivery.state == "failed") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the outbound message is told failed");
    assert_eq!(
        f.say("native-response", "Ordinary communication remains visible")
            .await,
        response
    );
    assert_eq!(connection.query_row::<u64,_,_>("SELECT COUNT(*) FROM provider_jobs WHERE state='sending' OR provider_id IS NOT NULL", [], |row| row.get(0)).unwrap(), 0);
    assert_eq!(
        connection
            .query_row::<u64, _, _>("SELECT COUNT(*) FROM context_deliveries", [], |row| row
                .get(0))
            .unwrap(),
        0
    );
    // Today's server: the connector was never asked to send, and no context
    // was selected for it.
    assert_eq!(
        RECEIVE_ONLY_SENDS.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(f.deliveries("receive-only").await.is_empty());
    drop(app);
    server.shutdown().await.unwrap();
    let server = f.start(vec![driver.clone()]).await.unwrap();
    assert!(server.store.claim_provider_job().unwrap().is_none());
    assert_eq!(
        RECEIVE_ONLY_SENDS.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    server.shutdown().await.unwrap();
}

/// Deliberately return a valid receipt for a different, already completed job.
/// The host must bind a response to the attempt it dispatched before Store admission.
struct WrongAttemptReceipt {
    provider: Arc<LocalProvider>,
    old: connect_connector_api::lifecycle::MessageReceipt,
}
#[async_trait::async_trait]
impl Connector for WrongAttemptReceipt {
    fn name(&self) -> &'static str {
        self.provider.name()
    }
    fn descriptor(&self) -> connect_connector_api::Descriptor {
        self.provider.descriptor()
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        Connector::manifest(self.provider.as_ref())
    }
    fn configuration(&self) -> std::collections::BTreeMap<String, String> {
        Connector::configuration(self.provider.as_ref())
    }
    fn message_extension(&self) -> Option<&dyn connect_connector_api::lifecycle::MessageExtension> {
        self.provider.message_extension()
    }
    async fn deliver(
        &self,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::Completion, connect_connector_api::Failure> {
        permit.admit_effect()?;
        self.provider.deliver(request, permit).await
    }
    async fn deliver_observed(
        &self,
        mutation_id: &str,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        let _actual = self
            .provider
            .deliver_observed(mutation_id, request, permit)
            .await?;
        let mut wrong = self.old.clone();
        wrong.observation.event_id = "wrong-attempt-binding".into();
        wrong.reply = None;
        wrong.reply_sources.clear();
        Ok(wrong)
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_attempt_receipt_preserves_original_uncertainty_and_exact_id_reconciliation() {
    use connect_connector_api::lifecycle::{Apply, MessageState, State, Verification};
    let (f, server, provider) = fixture().await;
    f.say("first-attempt", "First answer").await;
    let first = f.delivery(CONNECTOR, "delivered").await;
    let old = server
        .store
        .connector_receipt(&first, provider.name())
        .unwrap();
    server.shutdown().await.unwrap();
    let server = f
        .start(vec![Arc::new(WrongAttemptReceipt {
            provider: provider.clone(),
            old: old.clone(),
        })])
        .await
        .unwrap();
    let sent = f.say("second-attempt", "Second answer").await;
    let second = f.delivery(CONNECTOR, "uncertain").await;
    assert_ne!(first, second);
    assert_eq!(provider.effects(&first), 1);
    assert_eq!(provider.effects(&second), 1);
    assert_eq!(
        server
            .store
            .connector_receipt(&first, provider.name())
            .unwrap(),
        old
    );
    let uncertain = server
        .store
        .connector_receipt(&second, provider.name())
        .unwrap();
    assert_eq!(uncertain.observation.mutation_id, second);
    assert_eq!(
        uncertain.observation.state,
        State::Message(MessageState::Uncertain)
    );
    assert_eq!(
        uncertain.observation.verification,
        Verification::LocalAttempt
    );
    assert!(uncertain.reply.is_none());
    // Replaying the business request and restarting the server cannot send again.
    assert_eq!(f.say("second-attempt", "Second answer").await, sent);
    server.shutdown().await.unwrap();
    let server = f.start(vec![provider.clone()]).await.unwrap();
    assert_eq!(f.delivery(CONNECTOR, "uncertain").await, second);
    assert_eq!(
        Worker::reconcile(server.service.as_ref(), provider.as_ref(), &second)
            .await
            .unwrap(),
        Apply::Applied
    );
    assert_eq!(
        server
            .store
            .connector_receipt(&second, provider.name())
            .unwrap()
            .observation
            .state,
        State::Message(MessageState::Delivered)
    );
    assert_eq!(provider.effects(&second), 1);
    assert_eq!(
        server
            .store
            .connector_receipt(&first, provider.name())
            .unwrap(),
        old
    );
    server.shutdown().await.unwrap();
}
