//! Packaged provider-free rehearsal uses public clients; persistence includes restart.
//! Messages use the signed client. Files and pairing are application operations.
use crate::canonical::{CanonicalServerConfig, RunningCanonicalServer};
use anyhow::{Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig},
    conversations::CreateRequest,
    MessageDraft,
};
use connect_protocol::{contacts::OwnershipState, messages::MessageAudience, Operation, Outcome};
use rvoip_uctp::v2::payloads::MessageHistory;
use sha2::{Digest, Sha256};
use std::path::Path;

const FILE: &[u8] = b"Connect first-run file\n";
const MESSAGES: [&str; 2] = ["Hello from the local human", "Reply from the local agent"];

pub async fn verify(directory: &Path) -> Result<()> {
    let directory = directory.canonicalize()?;
    let state = super::inspect(&directory)?;
    let config = CanonicalServerConfig::load(&directory.join(&state.server_config))?;
    anyhow::ensure!(
        config.mcp.is_none()
            && config.telephone.is_none()
            && config.public_vapi.is_none()
            && config.provider_voice.is_none()
            && config.provider_messages.is_none(),
        "Local setup demo requires its provider-free profile"
    );
    let server = Box::pin(RunningCanonicalServer::start(config.clone()))
        .await
        .context("Start first-run native server")?;
    let result = Box::pin(exchange(&directory)).await;
    server.shutdown().await?;
    let (conversation, artifacts) = result?;
    let server = Box::pin(RunningCanonicalServer::start(config))
        .await
        .context("Restart first-run native server")?;
    let result = Box::pin(read_again(&directory, &conversation, &artifacts)).await;
    server.shutdown().await?;
    result?;
    println!(
        "{}",
        serde_json::json!({"profile":"connect-first-run-proof/1","transports":["native-uctp-quic","http-application-api"],"messages_each_direction":true,"files_each_direction":true,"restart_history":true,"native_pairing":true,"provider_requests":0,"model_used":false,"tasks_required":false,"conversation_id":conversation})
    );
    Ok(())
}

struct Person {
    name: &'static str,
    identity_id: String,
    signed: CanonicalClient,
    application: ApplicationClient,
}
impl Person {
    async fn open(directory: &Path, name: &'static str) -> Result<Self> {
        let config = CanonicalClientConfig::load(&directory.join(format!("{name}.toml")))?;
        let application =
            ApplicationClientConfig::load(&directory.join(format!("{name}.application.toml")))?;
        Ok(Self {
            name,
            identity_id: config.identity_id.clone(),
            signed: CanonicalClient::open(config).await?,
            application: ApplicationClient::open(application).await?,
        })
    }
    async fn execute(&mut self, operation: Operation) -> Result<Outcome> {
        Ok(self.application.execute(operation.try_into()?).await?)
    }
    /// Repeats of the demo keep the same request IDs, so they create nothing new.
    async fn say(&mut self, conversation: &str, body: &str) -> Result<()> {
        let id = format!("first-run-{}-message", self.name);
        self.signed
            .send_message(&id, conversation, &id, MessageDraft::text_all(body))
            .await?;
        Ok(())
    }
    async fn upload(&mut self, conversation: &str) -> Result<String> {
        let request = |step: &str| format!("first-run-{}-{step}", self.name);
        let (begin, append, finish) = (request("file"), request("append"), request("finish"));
        let begin = Operation::ArtifactBegin {
            to: MessageAudience::all(),
            request_id: begin,
            conversation_id: conversation.into(),
            name: format!("{}.txt", self.name),
            media_type: "text/plain".into(),
            size: FILE.len() as u64,
            sha256: hex::encode(Sha256::digest(FILE)),
            expires_at: None,
        };
        let Outcome::Artifact(artifact) = self.execute(begin).await? else {
            anyhow::bail!("Unexpected file response")
        };
        self.execute(Operation::ArtifactAppend {
            request_id: append,
            conversation_id: conversation.into(),
            artifact_id: artifact.id.clone(),
            offset: 0,
            data: STANDARD.encode(FILE),
        })
        .await?;
        self.execute(Operation::ArtifactFinish {
            request_id: finish,
            conversation_id: conversation.into(),
            artifact_id: artifact.id.clone(),
        })
        .await?;
        Ok(artifact.id)
    }
}

async fn exchange(directory: &Path) -> Result<(String, Vec<String>)> {
    let [human, agent] = super::PEOPLE;
    let mut human = Person::open(directory, human).await?;
    let mut agent = Person::open(directory, agent).await?;
    let mut request = CreateRequest::persistent(vec![agent.identity_id.clone()]);
    request.tenant_id = Some("tnt_default".into());
    let conversation = human
        .signed
        .create_conversation("first-run-conversation", request)
        .await?
        .id;
    human.say(&conversation, MESSAGES[0]).await?;
    agent.say(&conversation, MESSAGES[1]).await?;
    let artifacts = vec![
        human.upload(&conversation).await?,
        agent.upload(&conversation).await?,
    ];
    // Save/reuse exact start intent; a fresh run receives a new ten-minute challenge.
    let logical = uuid::Uuid::new_v4().simple().to_string();
    let start = Operation::ContactPairingStart {
        request_id: format!("pair-{logical}"),
        peer_identity_id: agent.identity_id.clone(),
        expires_at: chrono::Utc::now().timestamp() + 600,
    };
    let Outcome::ContactPairing(pairing) = human.execute(start).await? else {
        anyhow::bail!("Unexpected pairing response")
    };
    let complete = Operation::ContactPairingComplete {
        request_id: format!("complete-{logical}"),
        pairing_id: pairing.id,
        challenge: pairing.challenge.context("Missing protected challenge")?,
    };
    let Outcome::ContactPairing(done) = agent.execute(complete).await? else {
        anyhow::bail!("Unexpected pairing result")
    };
    anyhow::ensure!(
        done.state == OwnershipState::VerifiedNative,
        "Pairing did not verify native ownership"
    );
    human.signed.shutdown().await?;
    agent.signed.shutdown().await?;
    Ok((conversation, artifacts))
}

async fn read_again(directory: &Path, conversation: &str, artifacts: &[String]) -> Result<()> {
    for name in super::PEOPLE {
        let mut person = Person::open(directory, name).await?;
        let page = person
            .signed
            .history(
                conversation,
                MessageHistory {
                    since: None,
                    until: None,
                    since_msg_id: None,
                    cursor: None,
                    limit: Some(100),
                    include_attachments: None,
                },
            )
            .await?;
        for expected in MESSAGES {
            anyhow::ensure!(
                page.messages.iter().filter(|m| m.body == expected).count() == 1,
                "Two-way history did not survive restart"
            );
        }
        for artifact in artifacts {
            let read = Operation::ArtifactGet {
                conversation_id: conversation.into(),
                artifact_id: artifact.clone(),
                offset: 0,
                limit: 1024,
            };
            let Outcome::ArtifactChunk(chunk) = person.execute(read).await? else {
                anyhow::bail!("Unexpected file response")
            };
            anyhow::ensure!(
                chunk.data == STANDARD.encode(FILE),
                "File did not survive restart"
            );
        }
        person.signed.shutdown().await?;
    }
    Ok(())
}
