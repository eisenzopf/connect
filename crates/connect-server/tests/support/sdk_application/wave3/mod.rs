//! Shared ground of the wave 3 groups (administration, records, directory,
//! enrollment and task access): a real server on its own listeners, an
//! administrator and people without that right, each with a signed connection
//! and an application credential.
#![allow(dead_code)]
pub(crate) use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
pub(crate) use base64::Engine;
pub(crate) use connect_client::{
    application::ApplicationClientConfig,
    canonical::{CanonicalClient, CanonicalClientConfig},
    sdk::{self, AdministrativeClient, MutationOptions, RequestOptions},
    ClientConfig,
};
pub(crate) use connect_protocol::provisioning::*;
pub(crate) use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
pub(crate) use connect_store::Scope;
pub(crate) use serde_json::{json, Value};
pub(crate) use std::{path::Path, time::Duration};

#[path = "../../canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;

pub mod administration;
pub mod directory;
pub mod enrollment;
mod incoming_contacts;
pub mod records;
pub mod task_access;

fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(10)).unwrap()
}
fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
/// The application part for a signed configuration: the same credential on
/// the server's local HTTP listener.
fn application(f: &Fixture, control: &CanonicalClientConfig) -> ApplicationClientConfig {
    ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: control.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 10_000,
    }
}
/// Another device of `identity` with its own credential of `scope`, enrolled
/// as the product enrolls one: endpoint, verification, signing key.
fn party(f: &Fixture, identity: &str, index: usize, scope: Scope) -> CanonicalClientConfig {
    let store = &f.server.store;
    let admin = store.authenticate(&f.admin).unwrap().credential_id;
    let credential = store
        .issue(identity, scope, chrono::Utc::now().timestamp() + 900)
        .unwrap();
    let mut config = f.client.clone();
    config.identity_id = identity.into();
    config.credential = credential.token;
    config.device_id = format!("wave3-device-{index}");
    config.signing_key_id = format!("wave3-key-{index}");
    config.signing_private_key = f.temp.path().join(format!("wave3-{index}.der"));
    let public = signing(&config.signing_private_key, &config.signing_algorithm);
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("wave3-endpoint-{index}"),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: config.device_id.clone(),
                    kind: config.device_kind.clone(),
                    platform: config.device_platform.clone(),
                },
                transport: EndpointTransport::Quic,
                address: format!("quic://localhost:{}/wave3-{index}", f.server.address.port()),
                capabilities: vec!["data".into()],
                secret_ref: None,
            },
        )
        .unwrap()
    else {
        panic!("endpoint")
    };
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("wave3-verify-{index}"),
                endpoint_id,
                expected_revision: 0,
                evidence_ref: "local-designated-native-test".into(),
            },
        )
        .unwrap();
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("wave3-enroll-{index}"),
                identity_id: identity.into(),
                credential_id: credential.id,
                device_id: config.device_id.clone(),
                key_id: config.signing_key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(public),
                not_before: chrono::Utc::now().timestamp() - 1,
                expires_at: chrono::Utc::now().timestamp() + 900,
                expected_revision: None,
            },
        )
        .unwrap();
    config
}
async fn administrative(f: &Fixture, control: CanonicalClientConfig) -> AdministrativeClient {
    let application = application(f, &control);
    AdministrativeClient::connect(control, "tnt_default".parse().unwrap(), application)
        .await
        .unwrap()
}
/// A refusal by the server: the public code, its reason, and what the SDK
/// says about the request's fate.
#[track_caller]
fn assert_refused<T>(
    result: sdk::Result<T>,
    code: u64,
    reason: &str,
    kind: sdk::ErrorKind,
    command: Option<(&str, &str)>,
) {
    let Err(error) = result else {
        panic!("the call was answered, expected {code} {reason}")
    };
    let problem = error
        .problem
        .as_ref()
        .unwrap_or_else(|| panic!("no public problem: {error:?}"));
    assert_eq!(
        (problem.code, problem.reason.as_str()),
        (code, reason),
        "{error:?}"
    );
    assert_eq!(error.kind, kind, "{error:?}");
    match command {
        Some((command, id)) => {
            let key = error
                .operation
                .as_ref()
                .expect("a change names its operation");
            assert_eq!(
                (key.command.as_str(), key.operation_id.as_str()),
                (command, id)
            );
            assert_eq!(error.certainty, sdk::Certainty::Refused, "{error:?}");
        }
        None => {
            assert!(error.operation.is_none(), "{error:?}");
            assert_eq!(error.certainty, sdk::Certainty::ReadOnly, "{error:?}");
        }
    }
}
/// Refused before anything was sent.
#[track_caller]
fn assert_not_sent<T>(result: sdk::Result<T>, kind: sdk::ErrorKind) {
    let Err(error) = result else {
        panic!("the call was answered, expected a local {kind:?}")
    };
    assert_eq!(error.kind, kind, "{error:?}");
    assert!(
        matches!(
            error.certainty,
            sdk::Certainty::NotSubmitted | sdk::Certainty::ReadOnly | sdk::Certainty::Refused
        ),
        "{error:?}"
    );
}

/// One line of the ordinary helper, as Node and Python send it.
async fn line(client: &sdk::Client, action: Value) -> sdk::Result<Value> {
    let request = serde_json::from_value(json!({"timeout_ms":10_000,"action":action}))
        .expect("a well-formed helper line");
    sdk::helper::execute(client, request).await
}
/// One line of the administrative helper.
async fn admin_line(client: &AdministrativeClient, action: Value) -> sdk::Result<Value> {
    let request = serde_json::from_value(json!({"timeout_ms":10_000,"action":action}))
        .expect("a well-formed administrative helper line");
    sdk::helper::administrative::execute(client, request).await
}
/// The helper answers the JSON form of what the function answers.
#[track_caller]
fn same<T: serde::Serialize>(line: sdk::Result<Value>, answer: &T) {
    let line = line.unwrap_or_else(|e| panic!("the helper line was refused: {e:?}"));
    assert!(
        line == serde_json::to_value(answer).unwrap(),
        "the helper's answer is not the function's"
    );
}
/// A wrong value on a helper line: refused before sending, no operation named.
#[track_caller]
fn line_refused(result: sdk::Result<Value>) {
    let Err(error) = result else {
        panic!("the line was answered")
    };
    assert_eq!(error.kind, sdk::ErrorKind::Validation, "{error:?}");
    assert_eq!(error.certainty, sdk::Certainty::NotSubmitted, "{error:?}");
    assert!(
        error.operation.is_none() && error.problem.is_none(),
        "{error:?}"
    );
}
