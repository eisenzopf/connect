//! The wave 3 HTTP functions of the language packages: task access,
//! transport discovery, the administration routes, recording fetch and
//! record download, and the one-shot enrollment claim.
//!
//! Each line calls one SDK function once and answers with the JSON form of
//! its result. The helper decodes nothing of HTTP itself, and it repeats,
//! stores and completes nothing, with one exception it cannot avoid: a
//! record reference has no JSON form, so the helper keeps it in its own
//! memory under a handle until the process ends.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::sync::Mutex;

/// Record references this helper process holds, at most this many.
const REFERENCES: usize = 64;
/// The largest record the server gives (the bound of the record read
/// itself); as base64 it fits the 24 MiB answer line of this one verb.
const RECORD_BYTES: usize = 16 * 1024 * 1024;

// A wrong request is the caller's mistake, not a broken helper line: it is
// refused before anything is sent and the helper lives on.
fn refused<T>(_: T) -> Error {
    Error::local(ErrorKind::Validation)
}
fn encoded<T: serde::Serialize>(value: T) -> Result<Value> {
    serde_json::to_value(value).map_err(|_| Error::local(ErrorKind::Protocol))
}
fn input<T: serde::de::DeserializeOwned>(body: Option<Value>) -> Result<T> {
    serde_json::from_value(body.ok_or_else(|| refused(()))?).map_err(refused)
}
fn absent<T>(value: &Option<T>) -> Result<()> {
    value.is_none().then_some(()).ok_or_else(|| refused(()))
}
fn text(value: Option<Value>) -> Result<String> {
    match value {
        Some(Value::String(value)) if !value.is_empty() && value.len() <= 256 => Ok(value),
        _ => Err(refused(())),
    }
}
/// A change carries the helper's usual `mutation`; a read carries none.
fn change(mutation: Option<Value>, options: &RequestOptions) -> Result<MutationOptions> {
    let mutation: Mutation = input(mutation)?;
    Ok(mutation.options(options.clone()))
}

/// `application_route`: the functions of `Client` on a route of their own.
pub(super) async fn application_route(
    client: &Client,
    route: Value,
    body: Option<Value>,
    mutation: Option<Value>,
    options: RequestOptions,
) -> Result<Value> {
    match route.as_str().ok_or_else(|| refused(()))? {
        "task-access.issue" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.issue_task_access(body, mutation).await?)
        }
        "task-access.revoke" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.revoke_task_access(body, mutation).await?)
        }
        "discovery" => {
            absent(&body)?;
            absent(&mutation)?;
            encoded(client.discover_transports(options).await?)
        }
        _ => Err(refused(())),
    }
}

/// `administration_http`: the administration routes of `AdministrativeClient`.
pub(super) async fn administration_http(
    client: &AdministrativeClient,
    route: Value,
    id: Option<Value>,
    body: Option<Value>,
    mutation: Option<Value>,
    options: RequestOptions,
) -> Result<Value> {
    let route = route.as_str().ok_or_else(|| refused(()))?;
    // `id` names the path's record or enrollment on exactly three routes.
    let id = match route {
        "enrollment.revoke" | "record.redact" | "record.delete" => Some(text(id)?),
        _ => {
            absent(&id)?;
            None
        }
    };
    let id = id.as_deref().unwrap_or_default();
    match route {
        "credential.issue" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.issue_scoped_credential(body, mutation).await?)
        }
        "enrollment.approve" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.approve_enrollment(body, mutation).await?)
        }
        "enrollment.revoke" => {
            absent(&body)?;
            let mutation = change(mutation, &options)?;
            encoded(client.revoke_enrollment(id, mutation).await?)
        }
        "incoming-contact.list" => {
            absent(&mutation)?;
            encoded(client.list_incoming_contacts(input(body)?, options).await?)
        }
        "incoming-contact.get" => {
            absent(&mutation)?;
            encoded(client.incoming_contact(input(body)?, options).await?)
        }
        "incoming-contact.resolve" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.resolve_incoming_contact(body, mutation).await?)
        }
        "incoming-contact.reject" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.reject_incoming_contact(body, mutation).await?)
        }
        "delegation.issue" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.issue_user_delegation(body, mutation).await?)
        }
        "record.redact" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.redact_record(id, body, mutation).await?)
        }
        "record.delete" => {
            let (body, mutation) = (input(body)?, change(mutation, &options)?);
            encoded(client.delete_record(id, body, mutation).await?)
        }
        _ => Err(refused(())),
    }
}

// The references this process was answered with. A handle is a random name
// that means nothing outside this process; expired references are dropped.
static HELD: Mutex<Vec<(String, RecordingReference)>> = Mutex::new(Vec::new());

fn hold(reference: RecordingReference) -> Result<String> {
    let handle = format!("ref_{}", uuid::Uuid::new_v4().simple());
    let mut held = HELD.lock().map_err(|_| Error::local(ErrorKind::Protocol))?;
    let now = chrono::Utc::now();
    held.retain(|(_, reference)| reference.expires_at() > now);
    if held.len() >= REFERENCES {
        held.remove(0);
    }
    held.push((handle.clone(), reference));
    Ok(handle)
}
fn held(handle: &str) -> Result<RecordingReference> {
    HELD.lock()
        .map_err(|_| Error::local(ErrorKind::Protocol))?
        .iter()
        .find(|(name, _)| name == handle)
        .map(|(_, reference)| reference.clone())
        .ok_or_else(|| refused(()))
}

/// `recording_fetch`: one signed `recording.vcon-fetch` of a Session.
pub(super) async fn recording_fetch(
    client: &Client,
    conversation_id: Value,
    session_id: Value,
    selector: Value,
    options: RequestOptions,
) -> Result<Value> {
    let conversation: ConversationId = serde_json::from_value(conversation_id).map_err(refused)?;
    let session: SessionId = serde_json::from_value(session_id).map_err(refused)?;
    let selector: CanonicalRecordSelector = serde_json::from_value(selector).map_err(refused)?;
    let session = client
        .conversation_by_id(conversation)
        .session_by_id(session);
    match session.fetch_recording(selector, options).await? {
        RecordingDelivery::Inline(record) => Ok(json!({"delivery":"inline","record":record})),
        RecordingDelivery::Url(reference) => {
            Ok(json!({"delivery":"url","reference":hold(reference)?}))
        }
    }
}

/// `record_download`: one read of a record this helper holds a reference to.
pub(super) async fn record_download(
    client: &Client,
    reference: Value,
    options: RequestOptions,
) -> Result<Value> {
    let reference = held(reference.as_str().ok_or_else(|| refused(()))?)?;
    let record = client.download_record(&reference, options).await?;
    // The answer line of the helper is bounded; a larger record does not fit.
    if record.data.len() > RECORD_BYTES {
        return Err(Error::request(ErrorKind::Protocol, None, false));
    }
    Ok(json!({"media_type":record.media_type,"data":STANDARD.encode(&record.data)}))
}

pub const ENROLLMENT_CLAIM_PROFILE: &str = "connect-sdk-enrollment-claim/1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EnrollmentClaimLine {
    /// The origin of the enrollment contact, for example `https://host:8443`.
    endpoint: String,
    /// The path of a PEM root certificate, or null for the platform's trust.
    trust: Option<std::path::PathBuf>,
    enrollment_id: String,
    body: Value,
    timeout_ms: u64,
}

/// `connect sdk-enrollment-claim`: one `POST /v2/enrollments/{id}/claim`
/// with the claim as the caller signed it. No sign-in and no second try.
/// The answer holds a credential; nothing here prints or logs it.
pub async fn enrollment_claim_bytes(bytes: &[u8]) -> Value {
    match enrollment_claim(bytes).await {
        Ok(result) => json!({"profile":ENROLLMENT_CLAIM_PROFILE,"result":result}),
        Err(error) => json!({"profile":ENROLLMENT_CLAIM_PROFILE,"error":error_json(&error)}),
    }
}
async fn enrollment_claim(bytes: &[u8]) -> Result<Value> {
    use crate::enrollment::{EnrollmentClaim, EnrollmentClient, EnrollmentClientConfig};
    if bytes.len() > 65_536 {
        return Err(refused(()));
    }
    let line: EnrollmentClaimLine = serde_json::from_slice(bytes).map_err(refused)?;
    let claim: EnrollmentClaim = serde_json::from_value(line.body).map_err(refused)?;
    if claim.enrollment_id != line.enrollment_id {
        return Err(refused(()));
    }
    let client = EnrollmentClient::open(EnrollmentClientConfig {
        origin: line.endpoint,
        trust_certificate: line.trust,
        timeout_ms: line.timeout_ms,
    })
    .await
    .map_err(|_| Error::local(ErrorKind::Configuration))?;
    // A claim is a change: its error names the claim's own operation ID.
    let key = OperationKey {
        operation_id: claim.operation_id.parse().map_err(refused)?,
        command: "enrollment.claim".into(),
        scope: OperationScope::default(),
    };
    let credential = client
        .claim_signed_with_cancel(&claim, CancellationToken::new())
        .await
        .map_err(|error| super::super::administration::application_error(error, Some(&key)))?;
    encoded(credential)
}
