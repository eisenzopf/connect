//! One mapping for replacement outcomes and durable rows. Transaction
//! ownership remains in the live binding.
use super::{AcceptedRef, DurableError, DurableRecord, DurableState, Finish, OperationKey};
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
        // Nothing ran. The owner retries the same write, as for Storage.
        durable::Error::Contended => DurableError::Unknown,
        durable::Error::Gone => DurableError::Gone,
        durable::Error::NotFound => DurableError::NotOpen,
        durable::Error::Conflict(_) => DurableError::NotOpen,
        durable::Error::Invalid(_)
        | durable::Error::Forbidden(_)
        | durable::Error::Stale { .. }
        | durable::Error::Capacity
        | durable::Error::Busy
        | durable::Error::Closed => DurableError::Refused,
    }
}

/// Never substitute today's audience for the original participant epoch.
/// The durable row reader validates every field of a present scope.
pub(crate) fn replacement_source(
    record: &durable::OperationRecord,
) -> durable::Result<(&durable::OperationSource, &durable::ReplacementAuthority)> {
    record
        .source
        .as_deref()
        .and_then(|source| source.replacement().map(|scope| (source, scope)))
        .ok_or(durable::Error::Invalid(
            "missing original replacement authority",
        ))
}

pub(super) fn record_of(
    record: &durable::OperationRecord,
    key: &OperationKey,
    record_id: &str,
    ids: &durable::IdCodec,
) -> durable::Result<DurableRecord> {
    use durable::Status as S;
    if record.command != durable::Command::ConnectionReplace
        || record.owner != owner_key(key)
        || record.operation_id != key.operation.as_bytes()
    {
        return Err(durable::Error::Invalid("replacement operation key"));
    }
    let (source, authority) = replacement_source(record)?;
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
        conversation_id: Some(source.conversation_id.clone()),
        session_id: Some(source.session_id.clone()),
        connection_id: source.connection_id.clone(),
        expected_revision: source.expected_revision,
        authority: Some(authority.clone()),
        created_at: record.accepted_at / 1000,
        updated_at: record.updated_at / 1000,
        expires_at: record.expires_at.map(|ms| ms / 1000),
        digest: hex::encode(record.digest),
        state,
        outcome,
        attempts: Vec::new(),
        effects: crate::session_runtime::effect_entry::entries(ids, record_id, record)?,
    })
}

/// Normalize once for both the write and a retry after an uncertain
/// acknowledgement. A sent attempt can have applied despite a deadline or
/// interruption. Only a proven teardown can make its expiry definitive.
/// Return a replacement only when the attempt changes the requested state.
pub(super) fn terminal_override(outcome: &Finish, begun: bool) -> Option<Finish> {
    use connect_media::replace::FinishProblem::{Expired, Uncertain};
    match (outcome, begun) {
        (Finish::Failed { problem: Expired } | Finish::Interrupted, true) => Some(Finish::Unknown),
        (Finish::Unknown, false) => Some(Finish::Failed { problem: Uncertain }),
        (Finish::CancelledAfterNonpublication, _) => outcome.resolved_cancel(begun),
        (Finish::ExpiredAfterTeardown, _) => Some(Finish::Failed { problem: Expired }),
        _ => None,
    }
}

/// Finish an open attempt with `outcome`, keeping the handle, through
/// G5b's one mapping ([`replace_finish::StoredFinish`]). The update is
/// conditional on the handle's revision and needs no preceding read.
pub(super) fn finish_in(
    tx: &mut durable::Tx<'_>,
    handle: &durable::Accepted,
    begun: bool,
    outcome: Finish,
) -> durable::Result<durable::OperationRecord> {
    use connect_media::replace::FinishOutcome;
    use durable::{Close, OperationState as S};
    let media = match terminal_override(&outcome, begun).unwrap_or(outcome) {
        Finish::Completed { result_json } => FinishOutcome::Committed { result_json },
        Finish::Failed { problem } => FinishOutcome::Failed {
            stage: String::new(),
            problem,
        },
        Finish::ExpiredAfterTeardown => return Err(durable::Error::Invalid("unnormalized expiry")),
        Finish::CancelledAfterNonpublication => {
            return Err(durable::Error::Invalid("unnormalized cancellation"))
        }
        Finish::Cancelled => FinishOutcome::Cancelled,
        Finish::Unknown => FinishOutcome::Unknown,
        Finish::UnknownAfterCut => return tx.close_withdrawn_telephone_cut(handle),
        Finish::Interrupted => {
            return tx.close_operation(
                handle.op(),
                S::Accepted,
                handle.revision(),
                Close::Interrupted,
            )
        }
    };
    match replace_finish::StoredFinish::of(media) {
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
