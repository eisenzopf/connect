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
) -> DurableRecord {
    use durable::OperationState as S;
    let (state, outcome) = match record.state {
        S::Accepted => (DurableState::Accepted, None),
        S::Committing => (DurableState::Committing, None),
        S::Succeeded => (
            DurableState::Completed,
            Some(Finish::Completed {
                result_json: record
                    .outcome
                    .as_deref()
                    .and_then(|p| std::str::from_utf8(p).ok())
                    .unwrap_or("{}")
                    .to_owned(),
            }),
        ),
        S::Cancelled => (DurableState::Cancelled, Some(Finish::Cancelled)),
        S::Failed => match replace_finish::problem(record) {
            Some(problem) => (DurableState::Failed, Some(Finish::Failed { problem })),
            // Interrupted: restart close-out, never a live finish. A
            // payload that disagrees with its stored code reads as refused.
            None if record.code == Some(durable::FailureCode::Interrupted) => {
                (DurableState::Failed, Some(Finish::Interrupted))
            }
            None => (
                DurableState::Failed,
                Some(Finish::Failed {
                    problem: connect_media::replace::FinishProblem::Refused,
                }),
            ),
        },
        S::Unknown => (DurableState::Unknown, Some(Finish::Unknown)),
    };
    DurableRecord {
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
    let media = match outcome {
        Finish::Completed { result_json } => FinishOutcome::Committed {
            result_json: result_json.clone(),
        },
        // Committing + deadline: once the INVITE or cut was sent, the far
        // side may have applied it even though the deadline passed, so the
        // honest record is Unknown (reconciled later; never claims nothing
        // happened). Only when C4 proved by its teardown that nothing took
        // effect does the path finish ExpiredAfterTeardown, stored
        // Failed/expired. Before any attempt (Accepted) nothing was sent,
        // so a deadline is plainly Failed/expired.
        Finish::Failed {
            problem: connect_media::replace::FinishProblem::Expired,
        } if begun => FinishOutcome::Unknown,
        Finish::Failed { problem } => FinishOutcome::Failed {
            stage: String::new(),
            problem: *problem,
        },
        Finish::ExpiredAfterTeardown => FinishOutcome::Failed {
            stage: String::new(),
            problem: connect_media::replace::FinishProblem::Expired,
        },
        Finish::Cancelled => FinishOutcome::Cancelled,
        Finish::Unknown => FinishOutcome::Unknown,
        // The close-out start-up recovery writes: Interrupted from Accepted
        // leaves the operation ID retryable. Once an attempt was sent its
        // effect is uncertain, so it closes Unknown.
        Finish::Interrupted if begun => FinishOutcome::Unknown,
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
        Err(replace_finish::CloseOut::Unknown) if begun => tx.close_operation(
            handle.op(),
            S::Committing,
            handle.revision(),
            Close::Unknown,
        ),
        // Nothing was sent, so nothing can have applied: a definite failure
        // whose cause is uncertain.
        Err(replace_finish::CloseOut::Unknown) => {
            let failed = replace_finish::StoredFinish::of(&FinishOutcome::Failed {
                stage: String::new(),
                problem: connect_media::replace::FinishProblem::Uncertain,
            })
            .map_err(|_| durable::Error::Invalid("uncertain finish"))?;
            tx.finish_kept(handle, failed.outcome())
        }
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
