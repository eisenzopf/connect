//! Owned public voice-provider context and optional fresh native audio transport.
//! A context receipt alone does not establish audio readiness.
use crate::private_vapi::{
    creation_response, socket_with_limit, terminate, PrivateVapiProfile, ProviderSecrets,
};
use connect_client::canonical::PublicNativeAudio;
use connect_protocol::{Error, Result};
use connect_service::{AssistantContextRead, Service};
pub use connect_store::AssistantProviderTiming;
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde_json::{json, Value};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
mod coordinator;
pub use coordinator::{PublicVapiCoordinator, PublicVapiTarget};
/// Host-selected application/model profile. No credentials, endpoint choices or
/// prompts are accepted from participant/model commands.
#[derive(Clone)]
pub struct AssistantVapiProfile {
    pub api_base: Url,
    pub websocket_origin: Url,
    pub loopback_fixture: bool,
    pub model: String,
    pub application_prompt: String,
    pub context_timing: AssistantProviderTiming,
    pub observations: Option<crate::agent_observations::AgentObservationConfig>,
}
impl AssistantVapiProfile {
    pub(crate) fn validate(&self) -> Result<()> {
        self.transport().validate()
    }
    fn transport(&self) -> PrivateVapiProfile {
        PrivateVapiProfile {
            api_base: self.api_base.clone(),
            websocket_origin: self.websocket_origin.clone(),
            loopback_fixture: self.loopback_fixture,
            model: self.model.clone(),
            application_prompt: self.application_prompt.clone(),
            observations: self.observations.clone(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AssistantVapiStatus {
    Preparing,
    ContextReady,
    Updating { delivery_id: String },
    Stopped { problem: Option<String> },
}
/// Retain and drain this owned job on shutdown. Drop requests cancellation; the
/// job retains captured observations through bounded cleanup. It never adopts
/// an existing provider reference or another native adapter's media route.
struct Cleanup {
    provider: AtomicBool,
    native: AtomicBool,
}
impl Cleanup {
    fn confirmed(&self) -> bool {
        self.provider.load(Ordering::Acquire) && self.native.load(Ordering::Acquire)
    }
}
pub struct AssistantVapiContextSession {
    delivery: String,
    cleanup: Arc<Cleanup>,
    stop: CancellationToken,
    task: Option<JoinHandle<Result<()>>>,
    status: watch::Receiver<AssistantVapiStatus>,
    updates: mpsc::Sender<UpdateRequest>,
}
struct UpdateRequest {
    operation_id: String,
    reply: oneshot::Sender<Result<String>>,
}
// Hand only a pinned pointer to Tokio's generic spawn boundary. The owned
// context/media task can be large; letting spawn receive that future by value
// adds another large construction/copy frame before Tokio boxes it itself.
type OwnedContextWork = std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>>;
fn owned_context_work(work: impl Future<Output = Result<()>> + Send + 'static) -> OwnedContextWork {
    Box::pin(work)
}
#[cfg(test)]
mod owned_work_tests;
impl AssistantVapiContextSession {
    pub async fn start(
        service: Arc<Service>,
        operation_id: String,
        selection: AssistantContextRead,
        profile: AssistantVapiProfile,
        secrets: ProviderSecrets,
    ) -> Result<Self> {
        Self::start_owned(service, operation_id, selection, profile, secrets, None).await
    }
    /// Consume the physical peer that negotiated this exact public Connection.
    /// A context read for another Connection, Session or generation is refused
    /// before provider creation. The job closes/drains its peer on every exit.
    pub async fn start_with_audio(
        service: Arc<Service>,
        operation_id: String,
        selection: AssistantContextRead,
        profile: AssistantVapiProfile,
        secrets: ProviderSecrets,
        audio: PublicNativeAudio,
    ) -> Result<Self> {
        let target = &selection.target().connection;
        if audio.connection_id() != target.connection_id
            || audio.generation() != target.generation
            || audio.conversation_id() != Some(target.conversation_id.as_str())
            || audio.session_id() != Some(target.session_id.as_str())
        {
            drop(selection); // Release the context reader before owned native cleanup.
            audio.close();
            if audio.shutdown().await.is_err() {
                return Err(problem_error("public-native-drain-unconfirmed"));
            }
            return Err(Error::forbidden());
        }
        Self::start_owned(
            service,
            operation_id,
            selection,
            profile,
            secrets,
            Some(audio),
        )
        .await
    }
    fn start_owned(
        service: Arc<Service>,
        operation_id: String,
        selection: AssistantContextRead,
        profile: AssistantVapiProfile,
        secrets: ProviderSecrets,
        audio: Option<PublicNativeAudio>,
    ) -> std::pin::Pin<Box<impl Future<Output = Result<Self>> + Send>> {
        // Keep the large setup state out of every caller's async state machine.
        Box::pin(owner::session(
            service,
            operation_id,
            selection,
            profile,
            secrets,
            audio,
        ))
    }
    pub fn delivery_id(&self) -> &str {
        &self.delivery
    }
    pub fn status(&self) -> AssistantVapiStatus {
        self.status.borrow().clone()
    }
    pub fn cancel(&self) {
        self.stop.cancel();
    }
    /// Update this job's captured instance, never an ID supplied by a model.
    /// Retain the same operation ID across uncertainty. A successful replay
    /// returns its original receipt without exporting again.
    pub async fn update_context(&self, operation_id: &str) -> Result<String> {
        if operation_id.is_empty()
            || operation_id.len() > 128
            || !operation_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
        {
            return Err(Error::new(
                "invalid-request",
                "Invalid assistant update operation ID",
            ));
        }
        let (reply, result) = oneshot::channel();
        self.updates
            .send(UpdateRequest {
                operation_id: operation_id.into(),
                reply,
            })
            .await
            .map_err(|_| problem_error("provider-context-stopped"))?;
        result
            .await
            .map_err(|_| problem_error("provider-context-stopped"))?
    }
    pub async fn context_ready(&mut self) -> Result<()> {
        loop {
            match self.status() {
                AssistantVapiStatus::ContextReady => return Ok(()),
                AssistantVapiStatus::Stopped { problem } => {
                    return Err(problem_error(
                        problem.as_deref().unwrap_or("provider-context-stopped"),
                    ))
                }
                _ => {}
            }
            self.status
                .changed()
                .await
                .map_err(|_| Error::forbidden())?;
        }
    }
    async fn finish(mut self) -> (Result<()>, bool) {
        self.stop.cancel();
        let result = match self.task.take() {
            Some(task) => match task.await {
                Ok(result) => result,
                Err(_) => return (Err(Error::storage()), false),
            },
            None => Ok(()),
        };
        (result, self.cleanup.confirmed())
    }
    pub async fn shutdown(self) -> Result<()> {
        self.finish().await.0
    }
}
impl Drop for AssistantVapiContextSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
fn problem_error(code: &str) -> Error {
    Error::new(code, "Assistant provider context stopped")
}
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| Error::storage())?
}
mod initialization;
mod owner;
