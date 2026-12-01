//! An independent public-crate consumer driven by isolated production fixtures.
use connect_client::sdk::{self, Client, ClientConfig, MutationOptions, RequestOptions};
use connect_client::transitions::TransitionCommand;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{path::PathBuf, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
mod fixture_standby;
mod media;
mod replacement_peer;
mod transition;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Journey {
    ReplacementPeer {
        config_path: PathBuf,
        command: TransitionCommand,
        root: connect_client::canonical::payloads::OperationUpdated,
        offer: connect_client::canonical::payloads::ConnectionOffer,
        media: replacement_peer::Source,
        output: PathBuf,
    },
    Media {
        publisher: ClientConfig,
        subscriber: ClientConfig,
        output: PathBuf,
    },
    Transition {
        config: ClientConfig,
        command: TransitionCommand,
        consultation: Option<Value>,
    },
    Recover {
        config: ClientConfig,
        command: TransitionCommand,
        reference: Value,
    },
}
fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(35)).expect("fixed bounded timeout")
}
fn mutation(id: &str) -> sdk::Result<MutationOptions> {
    Ok(MutationOptions {
        operation_id: id.parse()?,
        request: options(),
        extensions: None,
    })
}
async fn emit(value: Value) -> Result<()> {
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    let mut out = tokio::io::stdout();
    out.write_all(&line).await?;
    out.flush().await?;
    Ok(())
}
async fn proceed() -> Result<()> {
    let mut line = String::new();
    tokio::io::BufReader::new(tokio::io::stdin())
        .read_line(&mut line)
        .await?;
    if line.trim() != "continue" {
        return Err("missing fixture continuation".into());
    }
    Ok(())
}
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("external public SDK journey failed: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
async fn run() -> Result<()> {
    let setup_started = std::env::var_os("CONNECT_G6_TARGET_SETUP_TRACE")
        .is_some_and(|value| value == "1")
        .then(std::time::Instant::now);
    replacement_peer::trace_setup(setup_started, "process-entry");
    let path = std::env::args_os()
        .nth(1)
        .ok_or("expected private input file")?;
    if path == "--fixture-startup-probe" && std::env::args_os().nth(2).is_none() {
        emit(json!({"format":"connect/physical-peer-startup/1"})).await?;
        return Ok(());
    }
    let path = if path == "--fixture-wait-for-input" {
        let bootstrap = std::env::args_os()
            .nth(2)
            .ok_or("expected private bootstrap")?;
        if std::env::args_os().nth(3).is_some() {
            return Err("unexpected fixture argument".into());
        }
        let Some(input) = fixture_standby::wait(bootstrap.into()).await? else {
            return Ok(());
        };
        replacement_peer::trace_setup(setup_started, "fixture-activated");
        input
    } else {
        PathBuf::from(path)
    };
    // Load the complete, durably saved original case before any network IO.
    let input: Journey = serde_json::from_slice(&std::fs::read(path)?)?;
    match input {
        Journey::ReplacementPeer {
            config_path,
            command,
            root,
            offer,
            media,
            output,
        } => {
            replacement_peer::run(
                config_path,
                command,
                root,
                offer,
                media,
                output,
                setup_started,
            )
            .await
        }
        Journey::Media {
            publisher,
            subscriber,
            output,
        } => media::run(publisher, subscriber, output).await,
        Journey::Transition {
            config,
            command,
            consultation,
        } => transition::run(config, command, consultation).await,
        Journey::Recover {
            config,
            command,
            reference,
        } => transition::recover(config, command, reference).await,
    }
}
