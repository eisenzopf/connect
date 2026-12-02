//! Conversation and Message operations for fixtures exercising named file APIs.
use connect_client::{
    application::ApplicationClientConfig,
    canonical::CanonicalHttpClient,
    conversations::{Conversation, CreateRequest},
    ClientConfig,
};
use connect_server::runtime::RunningServer;

pub async fn control(server: &RunningServer, credentials: &ClientConfig) -> CanonicalHttpClient {
    CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: server.http_address.unwrap(),
        credential: credentials.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: credentials.timeout_ms,
    })
    .await
    .unwrap()
}

pub async fn create(
    client: &mut CanonicalHttpClient,
    id: &str,
    participants: Vec<String>,
) -> Conversation {
    let mut request = CreateRequest::persistent(participants);
    request.tenant_id = Some("tnt_default".to_owned());
    client.create_conversation(id, request).await.unwrap()
}
