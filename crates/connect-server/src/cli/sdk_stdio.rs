//! Framing/process adapter for the public Rust SDK helper, fixed configuration.
use connect_client::sdk::{
    self, helper, AdministrativeClient, Client, ClientConfig, RequestOptions,
};
use futures_util::{stream::FuturesUnordered, StreamExt};
use serde::Deserialize;
use std::collections::{HashSet, VecDeque};
use std::{path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    id: String,
    profile: String,
    request: serde_json::Value,
}
enum Backend {
    Participant(sdk::Result<helper::ManagedClient>),
    Administrative(sdk::Result<AdministrativeClient>),
}
enum Job {
    Participant(helper::Request),
    Administrative(helper::administrative::Request),
}

impl Job {
    /// The bound of this request's answer line. One record of up to 16 MiB
    /// travels as base64 in the answer of `record_download` and of no other
    /// request; every other answer keeps 2 MiB.
    fn reply_bound(&self) -> usize {
        match self {
            Self::Participant(helper::Request {
                action: helper::Action::RecordDownload { .. },
                ..
            }) => 24 * 1024 * 1024,
            _ => 2 * 1024 * 1024,
        }
    }
    /// Classify only after strict deserialization. A raw request and every
    /// durable mutation always stay on the single ordered command lane.
    fn reader(&self) -> bool {
        matches!(
            self,
            Self::Participant(helper::Request {
                action: helper::Action::EventsWait { .. }
                    | helper::Action::EventsClose { .. }
                    | helper::Action::EventsCancel { .. }
                    | helper::Action::IncomingWait { .. }
                    | helper::Action::IncomingClose { .. }
                    | helper::Action::IncomingCancel { .. }
                    | helper::Action::Operation {
                        action: helper::OperationAction::Wait
                            | helper::OperationAction::WaitUntilReady,
                        ..
                    },
                ..
            })
        )
    }
}

enum Execution {
    Startup(sdk::Error),
    Request(sdk::Result<serde_json::Value>),
}
impl Execution {
    fn phase(&self) -> &'static str {
        match self {
            Self::Startup(_) => "startup",
            Self::Request(_) => "request",
        }
    }
    fn result(self) -> sdk::Result<serde_json::Value> {
        match self {
            Self::Startup(error) => Err(error),
            Self::Request(result) => result,
        }
    }
}
impl Backend {
    fn profile(&self) -> &'static str {
        match self {
            Self::Participant(_) => helper::PROFILE,
            Self::Administrative(_) => helper::administrative::PROFILE,
        }
    }
    fn maximum_line(&self) -> usize {
        match self {
            Self::Participant(_) => 2 * 1024 * 1024,
            Self::Administrative(_) => 128 * 1024,
        }
    }
    fn decode(&self, value: serde_json::Value, bytes: usize) -> anyhow::Result<Job> {
        match self {
            Self::Participant(_) => {
                let request: helper::Request = serde_json::from_value(value)
                    .map_err(|_| anyhow::anyhow!("Invalid SDK request"))?;
                anyhow::ensure!(
                    bytes <= 65536
                        || match &request.action {
                            // One file piece of at most 1 MiB travels as
                            // base64: on the byte routes, and inside the two
                            // operations that append to a file. The server
                            // decides what a piece may hold; no bound of the
                            // helper's own lies below the server's.
                            helper::Action::RawRequest { .. }
                            | helper::Action::ApplicationBytes { .. } => true,
                            helper::Action::Application { operation } => matches!(
                                operation.get("op").and_then(serde_json::Value::as_str),
                                Some("artifact_append" | "artifact_link_append")
                            ),
                            _ => false,
                        },
                    "Typed SDK request exceeds 64 KiB"
                );
                Ok(Job::Participant(request))
            }
            Self::Administrative(_) => serde_json::from_value(value)
                .map(Job::Administrative)
                .map_err(|_| anyhow::anyhow!("Invalid administrative SDK request")),
        }
    }

    async fn run(&self, request: Job) -> Execution {
        match (self, request) {
            (Self::Participant(client), Job::Participant(request)) => match client {
                Ok(client) => Execution::Request(client.execute(request).await),
                Err(error) => Execution::Startup(error.clone()),
            },
            (Self::Administrative(client), Job::Administrative(request)) => match client {
                Ok(client) => {
                    Execution::Request(helper::administrative::execute(client, request).await)
                }
                Err(error) => Execution::Startup(error.clone()),
            },
            _ => unreachable!("request decoded by this backend"),
        }
    }

    #[cfg(test)]
    async fn execute(&self, value: serde_json::Value, bytes: usize) -> anyhow::Result<Execution> {
        Ok(self.run(self.decode(value, bytes)?).await)
    }

    async fn close(self) -> sdk::Result<()> {
        let options = RequestOptions::new(Duration::from_secs(5))?;
        match self {
            Self::Participant(Ok(client)) => client.close(options).await,
            Self::Administrative(Ok(client)) => client.close(options).await,
            _ => Ok(()),
        }
    }
}
pub async fn serve(path: &Path) -> anyhow::Result<()> {
    let mut shutdown = super::serve::Shutdown::install()?;
    let client = tokio::select! { biased;
        signal = shutdown.signal() => { signal?; return Ok(()); },
        client = async { match ClientConfig::load(path) {
            Ok(config) => Client::connect_configured(config).await,
            Err(error) => Err(error),
        }} => client,
    };
    serve_backend(
        Backend::Participant(client.map(helper::ManagedClient::new)),
        shutdown,
    )
    .await
}
pub async fn serve_administrative(path: &Path) -> anyhow::Result<()> {
    let mut shutdown = super::serve::Shutdown::install()?;
    let client = tokio::select! { biased;
        signal = shutdown.signal() => { signal?; return Ok(()); },
        client = async { match ClientConfig::load(path) {
            Ok(config) => AdministrativeClient::connect_configured(config).await,
            Err(error) => Err(error),
        }} => client,
    };
    serve_backend(Backend::Administrative(client), shutdown).await
}
async fn serve_backend(
    backend: Backend,
    mut shutdown: super::serve::Shutdown,
) -> anyhow::Result<()> {
    // Dropping an active bridge abandons only its caller wait. The same owned
    // SDK must still cancel and join its HTTP/native work before this PID exits.
    let result = tokio::select! { biased;
        signal = shutdown.signal() => signal,
        result = bridge(&backend) => result,
    };
    let closed = backend.close().await;
    result?;
    closed?;
    Ok(())
}
async fn bridge(backend: &Backend) -> anyhow::Result<()> {
    let input = tokio::io::BufReader::new(tokio::io::stdin());
    serve_stream(backend, input, tokio::io::stdout()).await
}

async fn exchange(backend: &Backend, id: String, job: Job) -> (String, bool, usize, Execution) {
    let (reader, bound) = (job.reader(), job.reply_bound());
    (id, reader, bound, backend.run(job).await)
}

// Keep partial input outside select so a reader wake cannot truncate a frame.
async fn read_frame(
    input: &mut (impl tokio::io::AsyncRead + Unpin),
    line: &mut Vec<u8>,
    maximum: usize,
) -> anyhow::Result<Option<Input>> {
    loop {
        match input.read_u8().await {
            Ok(b'\n') => break,
            Ok(byte) => {
                anyhow::ensure!(line.len() < maximum, "SDK request exceeds configured bound");
                line.push(byte);
            }
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                anyhow::ensure!(line.is_empty(), "Incomplete SDK request");
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        }
    }
    serde_json::from_slice(line)
        .map(Some)
        .map_err(|_| anyhow::anyhow!("Invalid SDK request"))
}

async fn serve_stream(
    backend: &Backend,
    mut input: impl tokio::io::AsyncRead + Unpin,
    mut output: impl tokio::io::AsyncWrite + Unpin,
) -> anyhow::Result<()> {
    const MAX_IN_FLIGHT: usize = 16;
    let mut line = Vec::new();
    let mut ids = HashSet::<String>::new();
    let mut running = FuturesUnordered::new();
    let mut commands = VecDeque::<(String, Job)>::new();
    let mut active = false;
    let mut eof = false;
    while !eof || !running.is_empty() {
        // Poll admitted readers before reading another line. An immediately
        // following close can then wake even a completely quiet subscription.
        tokio::select! { biased;
            Some(done) = running.next(), if !running.is_empty() => {
                let (id, reader, bound, execution): (String, bool, usize, Execution) = done;
                ids.remove(&id);
                let phase = execution.phase();
                let result = execution.result().map_err(|error| helper::error_json(&error));
                let mut bytes = serde_json::to_vec(
                    &serde_json::json!({"profile":backend.profile(),"id":id,"phase":phase,"result":result}),
                )?;
                anyhow::ensure!(bytes.len() <= bound, "SDK reply exceeds its bound");
                bytes.push(b'\n');
                output.write_all(&bytes).await?;
                output.flush().await?;
                if !reader {
                    if let Some((id, job)) = commands.pop_front() {
                        running.push(exchange(backend, id, job));
                    } else {
                        active = false;
                    }
                }
            }
            frame = read_frame(&mut input, &mut line, backend.maximum_line()),
                if !eof && ids.len() < MAX_IN_FLIGHT => {
                let Some(value) = frame? else {
                    eof = true;
                    continue;
                };
                anyhow::ensure!(value.profile == backend.profile(), "Invalid SDK helper profile");
                anyhow::ensure!(
                    rvoip_uctp::v2::Identifier::try_from(value.id.clone()).is_ok()
                        && ids.insert(value.id.clone()),
                    "Invalid or duplicate SDK exchange ID"
                );
                let job = backend.decode(value.request, line.len())?;
                line.clear();
                if !job.reader() && active {
                    commands.push_back((value.id, job));
                } else {
                    active |= !job.reader();
                    running.push(exchange(backend, value.id, job));
                }
            }
        }
    }
    Ok(())
}

/// One bounded local frozen-schema check; configuration and endpoints are absent.
pub async fn validate_envelope() -> anyhow::Result<()> {
    let mut bytes = Vec::new();
    let mut input = tokio::io::stdin().take(1_048_577);
    input.read_to_end(&mut bytes).await?;
    let result = helper::validation_descriptor_bytes(&bytes);
    let mut output = tokio::io::stdout();
    output.write_all(&serde_json::to_vec(&result)?).await?;
    output.write_all(b"\n").await?;
    output.flush().await?;
    Ok(())
}

/// One enrollment claim for a package that has no client yet: one JSON
/// object in, one out, one request. The answer holds a credential and goes
/// to standard output only.
pub async fn enrollment_claim() -> anyhow::Result<()> {
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take(65_537)
        .read_to_end(&mut bytes)
        .await?;
    let result = helper::enrollment_claim_bytes(&bytes).await;
    let mut output = tokio::io::stdout();
    output.write_all(&serde_json::to_vec(&result)?).await?;
    output.write_all(b"\n").await?;
    output.flush().await?;
    Ok(())
}

/// Local trusted-command/reference validation without credentials or endpoints.
pub async fn validate_provisioning(reference: bool) -> anyhow::Result<()> {
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take(65_537)
        .read_to_end(&mut bytes)
        .await?;
    let result = helper::administrative::validate_bytes(&bytes, reference);
    let mut output = tokio::io::stdout();
    output.write_all(&serde_json::to_vec(&result)?).await?;
    output.write_all(b"\n").await?;
    output.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn failed_initialization() -> sdk::Error {
        sdk::Error {
            kind: sdk::ErrorKind::Authentication,
            certainty: sdk::Certainty::ReadOnly,
            operation: None,
            problem: None,
            observation: None,
        }
    }
    #[test]
    fn only_typed_reader_actions_bypass_the_fifo() {
        let backend = Backend::Participant(Err(failed_initialization()));
        for (action, reader) in [
            (
                serde_json::json!({"type":"events_poll","reader_id":"r","conversation_id":"c","after":null,"ready":false,"acknowledged":null}),
                true,
            ),
            (
                serde_json::json!({"type":"events_close","reader_id":"r","conversation_id":"c"}),
                true,
            ),
            (
                serde_json::json!({"type":"incoming_poll","reader_id":"r","acknowledged":null}),
                true,
            ),
            (
                serde_json::json!({"type":"incoming_close","reader_id":"r","acknowledged":null}),
                true,
            ),
            (
                serde_json::json!({"type":"events_cancel","reader_id":"r","conversation_id":"c"}),
                true,
            ),
            (
                serde_json::json!({"type":"incoming_cancel","reader_id":"r"}),
                true,
            ),
            (
                serde_json::json!({"type":"conversation_refresh","conversation_id":"room"}),
                false,
            ),
            (
                serde_json::json!({"type":"conversation_create","participants":[],"policy":"persistent","mutation":{"operation_id":"original"}}),
                false,
            ),
        ] {
            let job = backend
                .decode(serde_json::json!({"timeout_ms":100,"action":action}), 512)
                .unwrap();
            assert_eq!(job.reader(), reader);
        }
        for (observation, reader) in [
            (serde_json::json!({"type":"wait"}), true),
            (serde_json::json!({"type":"wait_until_ready"}), true),
            (serde_json::json!({"type":"status"}), false),
            (
                serde_json::json!({"type":"cancel","mutation":{"operation_id":"decision"}}),
                false,
            ),
        ] {
            let request = serde_json::json!({"timeout_ms":100,"action":{
                "type":"operation","kind":"message_send","reference":{},"action":observation
            }});
            assert_eq!(backend.decode(request, 512).unwrap().reader(), reader);
        }
        let forged = serde_json::json!({"timeout_ms":100,"action":{
            "type":"incoming_poll","reader_id":"r","acknowledged":null,"mutation":{"operation_id":"forged"}
        }});
        assert!(backend.decode(forged, 512).is_err());
    }

    #[tokio::test]
    async fn coalesced_frames_preserve_their_own_ids_and_control_order() {
        let backend = Backend::Participant(Err(failed_initialization()));
        let mut wire = Vec::new();
        for (id, action) in [
            (
                "first",
                serde_json::json!({"type":"conversation_refresh","conversation_id":"room"}),
            ),
            (
                "reader",
                serde_json::json!({"type":"incoming_poll","reader_id":"r","acknowledged":null}),
            ),
            (
                "second",
                serde_json::json!({"type":"conversation_refresh","conversation_id":"room"}),
            ),
        ] {
            let frame = serde_json::json!({"profile":helper::PROFILE,"id":id,"request":{"timeout_ms":100,"action":action}});
            wire.extend(serde_json::to_vec(&frame).unwrap());
            wire.push(b'\n');
        }
        let mut replies = Vec::new();
        serve_stream(&backend, wire.as_slice(), &mut replies)
            .await
            .unwrap();
        let replies: Vec<serde_json::Value> = replies
            .split(|&v| v == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let ids: Vec<_> = replies.iter().map(|v| v["id"].as_str().unwrap()).collect();
        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&"reader"));
        assert_eq!(
            ids.into_iter()
                .filter(|id| *id != "reader")
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(replies.iter().all(|v| v["phase"] == "startup"));
    }

    #[tokio::test]
    async fn administrative_initialization_failure_is_distinct_from_logical_submission() {
        let backend = Backend::Administrative(Err(failed_initialization()));
        let request = serde_json::json!({"timeout_ms":100,"action":{"type":"administrative_provision","command":{"type":"identity","operation_id":"original","alias":"local","kind":"human"},"mutation":{"operation_id":"original"}}});
        let execution = backend.execute(request, 512).await.unwrap();
        assert_eq!(execution.phase(), "startup");
        let error = execution.result().unwrap_err();
        assert_eq!(error.kind, sdk::ErrorKind::Authentication);
        assert!(
            error.operation.is_none() && error.problem.is_none() && error.observation.is_none()
        );
    }
    #[tokio::test]
    async fn participant_initialization_failure_keeps_explicit_context_for_reads_and_mutations() {
        let backend = Backend::Participant(Err(failed_initialization()));
        for action in [
            serde_json::json!({"type":"conversation_refresh","conversation_id":"room"}),
            serde_json::json!({"type":"conversation_create","participants":[],"policy":"persistent","mutation":{"operation_id":"original"}}),
        ] {
            let execution = backend
                .execute(serde_json::json!({"timeout_ms":100,"action":action}), 512)
                .await
                .unwrap();
            assert_eq!(execution.phase(), "startup");
            assert_eq!(
                execution.result().unwrap_err().kind,
                sdk::ErrorKind::Authentication
            );
        }
    }
    #[tokio::test]
    async fn initialization_failure_cannot_make_cross_role_actions_valid() {
        let participant = Backend::Participant(Err(failed_initialization()));
        let administrative = Backend::Administrative(Err(failed_initialization()));
        assert!(participant.execute(serde_json::json!({"timeout_ms":100,"action":{"type":"administrative_provision","command":{},"mutation":{"operation_id":"original"}}}),512).await.is_err());
        assert!(administrative.execute(serde_json::json!({"timeout_ms":100,"action":{"type":"conversation_refresh","conversation_id":"room"}}),512).await.is_err());
    }
}
