//! Fixed column order for operation reads and conditional RETURNING.
//! A live writer already holds its admission metadata. Restart readers
//! always retrieve that metadata from the same original row.
use super::*;

// Terminal writes already know the state, code and time. Return only
// the values the caller does not have, including the immutable subjects.
pub(super) const CORE: &str = "tenant_k,command,digest,session_k,terminal_reserve,expires_at,journal_conversation_k,conversation_id,session_id,connection_id,expected_revision,accepted_revision,actor_participant_id,actor_epoch,initiator_identity,retained_identity,retained_connection_id,candidate_connection_id,media_reservation,replacement_transport";
pub(super) const ADMISSION: &str = "owner_epoch,accepted_at";
pub(super) const KEY: &str = "owner_k,operation_id";
pub(super) const STATUS: &str = "state,code,finished_at";
fn record(
    r: &Row<'_>,
    key: (i64, Vec<u8>),
    at: (OpKey, u64),
    admission: (u64, i64),
    state: OperationState,
    code: Option<FailureCode>,
    finished_at: Option<i64>,
    committing_at: Option<i64>,
) -> rusqlite::Result<OperationRecord> {
    let (owner_epoch, accepted_at) = admission;
    let command = r.get(1)?;
    let (op, revision) = at;
    let accepted_revision: u64 = r.get(11)?;
    if !(1..=revision).contains(&accepted_revision) || Status::from_stored(state, code).is_err() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let updated_at = finished_at
        .or(committing_at)
        .unwrap_or(accepted_at)
        .max(accepted_at);
    let source = OperationSource::from_row(r, command)?;
    if source
        .as_ref()
        .and_then(OperationSource::subscription)
        .is_some_and(|parent| parent >= op)
        || (command == Command::SessionEnd && r.get::<_, Option<i64>>(4)?.is_some())
        || (matches!(command, Command::StreamReconcile | Command::SessionEnd)
            && (r.get::<_, Option<i64>>(6)?.is_none_or(|key| key <= 0)
                || r.get::<_, Option<i64>>(5)?.is_none_or(|at| at <= 0)))
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(OperationRecord {
        op,
        owner: PrincipalKey {
            key: key.0,
            tenant: r.get(0)?,
        },
        operation_id: key.1,
        command,
        digest: r.get(2)?,
        session: r.get::<_, Option<i64>>(3)?.map(SessionKey),
        revision,
        owner_epoch,
        terminal_reserve: r.get(4)?,
        expires_at: r.get(5)?,
        accepted_at,
        journal: r.get(6)?,
        source: source.map(std::sync::Arc::new),
        accepted_revision,
        state,
        code,
        finished_at,
        updated_at,
        outcome: None,
        attempts: Vec::new(),
    })
}

pub(super) fn next_revision(prior: u64) -> Result<i64> {
    check::to_i64(prior, "revision")?
        .checked_add(1)
        .ok_or(Error::Invalid("operation revision exhausted"))
}

pub(super) fn terminal_record(
    row: &Row<'_>,
    accepted: Option<&Accepted>,
    op: OpKey,
    prior: u64,
    state: OperationState,
    code: Option<FailureCode>,
    finished_at: i64,
) -> rusqlite::Result<OperationRecord> {
    // The conditional update pins both the operation and its previous
    // revision. Return neither redundant column in the terminal write.
    if prior >= i64::MAX as u64 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let key = (row.get(20)?, row.get::<_, Vec<u8>>(21)?);
    // A terminal handle owns the immutable acceptance time and writer
    // epoch. Compare its original public key as well as the SQL revision
    // before using those values. Recovery has no handle, so fetch both.
    let admission = match accepted {
        Some(a) if a.operation_id == key.1 => (a.epoch as u64, a.accepted_at),
        Some(_) => return Err(rusqlite::Error::InvalidQuery),
        None => (row.get(22)?, row.get(23)?),
    };
    record(
        row,
        key,
        (op, prior + 1),
        admission,
        state,
        code,
        Some(finished_at),
        None,
    )
}

pub(super) fn with_outcome(r: &Row<'_>, key: (i64, Vec<u8>)) -> rusqlite::Result<OperationRecord> {
    let finished_at: Option<i64> = r.get(26)?;
    let (committing_at, outcome) = match finished_at {
        None => (r.get(27)?, None),
        Some(_) => (None, r.get(27)?),
    };
    let mut found = record(
        r,
        key,
        (OpKey(r.get(22)?), r.get(23)?),
        (r.get(20)?, r.get(21)?),
        r.get(24)?,
        r.get(25)?,
        finished_at,
        committing_at,
    )?;
    found.outcome = outcome;
    Ok(found)
}

pub(super) fn keyed_outcome(r: &Row<'_>) -> rusqlite::Result<OperationRecord> {
    with_outcome(r, (r.get(28)?, r.get(29)?))
}
