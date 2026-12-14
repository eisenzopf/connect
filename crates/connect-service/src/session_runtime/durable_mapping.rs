//! One mapping for replacement outcomes, durable rows and client journal
//! entries. Transaction ownership remains in the live binding.
use super::{
    AcceptedRef, DurableError, DurableRecord, DurableState, Finish, JournalNote, OperationKey,
    RuntimeJournalEntry,
};
use crate::session_runtime::replace_finish;
use connect_durable as durable;

/// The owner's durable key pair, as the credential binding carried it.
pub(super) fn owner_key(key: &OperationKey) -> durable::PrincipalKey {
    durable::PrincipalKey::new(durable::TenantKey::new(key.keys.tenant), key.keys.principal)
}

/// The digest as stored: a hex SHA-256 is decoded; anything else is hashed.
pub(crate) fn digest_bytes(digest: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    match hex::decode(digest) {
        Ok(bytes) if bytes.len() == 32 => out.copy_from_slice(&bytes),
        _ => {
            use sha2::Digest;
            out.copy_from_slice(&sha2::Sha256::digest(digest.as_bytes()));
        }
    }
    out
}

pub(super) fn command_of(command_type: &str) -> Option<durable::Command> {
    match command_type {
        "connection.replace" => Some(durable::Command::ConnectionReplace),
        _ => None,
    }
}

pub(super) fn provider_of(provider: &str) -> Option<durable::Provider> {
    match provider {
        "device-takeover" | "telephone-cut" => Some(durable::Provider::DeviceSignal),
        "sip-invite" => Some(durable::Provider::SipReplace),
        _ => None,
    }
}

pub(super) fn error(error: durable::Error) -> DurableError {
    match error {
        // The worker reports Storage when a statement or the commit failed;
        // a failed COMMIT may still have reached the file.
        durable::Error::Storage => DurableError::Unknown,
        durable::Error::NotFound => DurableError::NotOpen,
        durable::Error::Conflict(_) => DurableError::NotOpen,
        durable::Error::Invalid(_)
        | durable::Error::Forbidden(_)
        | durable::Error::Stale { .. }
        | durable::Error::Busy
        | durable::Error::Closed => DurableError::Refused,
    }
}

pub(super) fn record_of(
    record: &durable::OperationRecord,
    key: &OperationKey,
    record_id: &str,
) -> durable::Result<DurableRecord> {
    use durable::Status as S;
    if record.command != durable::Command::ConnectionReplace
        || record.owner != owner_key(key)
        || record.operation_id != key.operation.as_bytes()
    {
        return Err(durable::Error::Invalid("replacement operation key"));
    }
    let status = record.status()?;
    if record.outcome.is_some() && !matches!(status, S::Succeeded | S::Failed(_)) {
        return Err(durable::Error::Invalid("unexpected replacement payload"));
    }
    let (state, outcome) = match status {
        S::Accepted => (DurableState::Accepted, None),
        S::Committing => (DurableState::Committing, None),
        S::Succeeded => {
            // A committed replacement always carries its result object.
            // Never manufacture a successful response from a damaged row.
            let payload = record
                .outcome
                .as_deref()
                .and_then(|p| std::str::from_utf8(p).ok())
                .ok_or(durable::Error::Invalid("missing replacement result"))?;
            if !matches!(
                serde_json::from_str(payload),
                Ok(serde_json::Value::Object(_))
            ) {
                return Err(durable::Error::Invalid("invalid replacement result"));
            }
            (
                DurableState::Completed,
                Some(Finish::Completed {
                    result_json: payload.to_owned(),
                }),
            )
        }
        S::Cancelled => (DurableState::Cancelled, Some(Finish::Cancelled)),
        S::Interrupted => (DurableState::Failed, Some(Finish::Interrupted)),
        S::Failed(_) | S::Expired => {
            let problem = replace_finish::problem(record)
                .ok_or(durable::Error::Invalid("invalid replacement failure"))?;
            (DurableState::Failed, Some(Finish::Failed { problem }))
        }
        S::Unknown => (DurableState::Unknown, Some(Finish::Unknown)),
    };
    Ok(DurableRecord {
        accepted: AcceptedRef {
            key: key.clone(),
            record_id: record_id.to_owned(),
            created_at: record.accepted_at / 1000,
            accepted_revision: record.accepted_revision,
        },
        conversation_id: record.source.as_ref().map(|s| s.conversation_id.clone()),
        session_id: record.source.as_ref().map(|s| s.session_id.clone()),
        connection_id: record.source.as_ref().and_then(|s| s.connection_id.clone()),
        expected_revision: record.source.as_ref().and_then(|s| s.expected_revision),
        authority: record.source.as_ref().and_then(|s| s.authority.clone()),
        created_at: record.accepted_at / 1000,
        updated_at: record.updated_at / 1000,
        expires_at: record.expires_at.map(|ms| ms / 1000),
        digest: hex::encode(record.digest),
        state,
        outcome,
        attempts: Vec::new(),
    })
}

/// Normalize once for both the write and a retry after an uncertain
/// acknowledgement. A sent attempt can have applied despite a deadline or
/// interruption. Only a proven teardown can make its expiry definitive.
pub(super) fn terminal(outcome: &Finish, begun: bool) -> &Finish {
    use connect_media::replace::FinishProblem::{Expired, Uncertain};
    match (outcome, begun) {
        (Finish::Failed { problem: Expired } | Finish::Interrupted, true) => &Finish::Unknown,
        (Finish::Unknown, false) => &Finish::Failed { problem: Uncertain },
        (Finish::ExpiredAfterTeardown, _) => &Finish::Failed { problem: Expired },
        _ => outcome,
    }
}

/// Finish an open attempt with `outcome`, keeping the handle, through
/// G5b's one mapping ([`replace_finish::StoredFinish`]). A live
/// deadline is a finish with durable `Expired`, from Accepted or
/// Committing. An unknown result after an attempt is the close-out
/// `Unknown`, conditional on the handle's revision (no read first).
pub(super) fn finish_in(
    tx: &mut durable::Tx<'_>,
    handle: &durable::Accepted,
    begun: bool,
    outcome: &Finish,
) -> durable::Result<durable::OperationRecord> {
    use connect_media::replace::FinishOutcome;
    use durable::{Close, OperationState as S};
    let media = match terminal(outcome, begun) {
        Finish::Completed { result_json } => FinishOutcome::Committed {
            result_json: result_json.clone(),
        },
        Finish::Failed { problem } => FinishOutcome::Failed {
            stage: String::new(),
            problem: *problem,
        },
        Finish::ExpiredAfterTeardown => return Err(durable::Error::Invalid("unnormalized expiry")),
        Finish::Cancelled => FinishOutcome::Cancelled,
        Finish::Unknown => FinishOutcome::Unknown,
        Finish::Interrupted => {
            return tx.close_operation(
                handle.op(),
                S::Accepted,
                handle.revision(),
                Close::Interrupted,
            )
        }
    };
    match replace_finish::StoredFinish::of(&media) {
        Ok(stored) => tx.finish_kept(handle, stored.outcome()),
        Err(replace_finish::CloseOut::Unknown) => tx.close_operation(
            handle.op(),
            S::Committing,
            handle.revision(),
            Close::Unknown,
        ),
        Err(replace_finish::CloseOut::Interrupted) => Err(durable::Error::Invalid(
            "interrupted is written only by close-out",
        )),
    }
}

/// The client state a finished record reports.
fn client_state(record: &DurableRecord) -> &'static str {
    match record.state {
        DurableState::Accepted => "accepted",
        DurableState::Committing => "committing",
        DurableState::Completed => "completed",
        DurableState::Failed => "failed",
        DurableState::Cancelled => "cancelled",
        DurableState::Unknown => "unknown",
    }
}

/// Immutable authority subjects for the journal reader. They remain in
/// the stored body and are never part of the public operation payload.
fn subjects(record: &durable::OperationRecord) -> Option<[&str; 2]> {
    let scope = record.source.as_ref()?.authority.as_ref()?;
    Some([&scope.initiator_identity, &scope.retained_identity])
}

/// The entry a restart close-out owes the operation's owner, from the row
/// alone: same shape and ID scheme as a live finish's entry.
pub(crate) fn closeout_entry(
    record: &durable::OperationRecord,
    record_id: &str,
    recipient: &str,
    conversation: &str,
) -> RuntimeJournalEntry {
    let (state, code) = match (record.state, record.code) {
        (durable::OperationState::Unknown, _) => ("unknown", None),
        (_, Some(durable::FailureCode::Expired)) => ("failed", Some("expired")),
        (_, Some(durable::FailureCode::Interrupted)) => ("failed", Some("interrupted")),
        _ => ("failed", None),
    };
    RuntimeJournalEntry {
        id: format!("rt-{record_id}-{}-0", record.revision),
        recipient: recipient.to_owned(),
        conversation_id: conversation.to_owned(),
        kind: "operation_updated".into(),
        data_json: serde_json::json!({
            "operation_id": String::from_utf8_lossy(&record.operation_id),
            "record_id": record_id,
            "session_id": record.source.as_ref().map(|s| &s.session_id),
            "connection_id": record.source.as_ref().and_then(|s| s.connection_id.as_deref()),
            "command_type": "connection.replace",
            "replacement_subjects": subjects(record),
            "state": state,
            "code": code,
            "outcome": serde_json::Value::Null,
        })
        .to_string(),
        resource_revision: record.revision,
        membership: record
            .source
            .as_ref()
            .and_then(|s| s.authority.as_ref())
            .map(durable::ReplacementAuthority::membership),
    }
}

/// The finish's journal entries, with IDs stable across retries.
pub(super) fn entries_of(
    record: &durable::OperationRecord,
    view: &DurableRecord,
    conversation: &str,
    journal: &[JournalNote],
) -> durable::Result<Vec<RuntimeJournalEntry>> {
    let code = view.outcome.as_ref().and_then(Finish::code);
    journal
        .iter()
        .enumerate()
        .map(|(n, note)| {
            let outcome: serde_json::Value = serde_json::from_str(&note.body_json)
                .map_err(|_| durable::Error::Invalid("invalid journal outcome"))?;
            let captured = view
                .authority
                .as_ref()
                .map(durable::ReplacementAuthority::membership);
            if let (Some(expected), Some(actual)) = (&captured, &note.membership) {
                if expected != actual {
                    return Err(durable::Error::Invalid("journal membership changed"));
                }
            }
            Ok(RuntimeJournalEntry {
                id: format!("rt-{}-{}-{n}", view.accepted.record_id, record.revision),
                recipient: note.recipient.clone(),
                conversation_id: conversation.to_owned(),
                kind: note.kind.to_owned(),
                data_json: serde_json::json!({
                        "operation_id": view.accepted.key.operation,
                        "record_id": view.accepted.record_id,
                        "session_id": view.session_id,
                        "connection_id": view.connection_id,
                        "command_type": "connection.replace",
                "replacement_subjects": subjects(record),
                        "state": client_state(view),
                        "code": code,
                        "outcome": outcome,
                    })
                .to_string(),
                resource_revision: record.revision,
                membership: captured.or_else(|| note.membership.clone()),
            })
        })
        .collect()
}
