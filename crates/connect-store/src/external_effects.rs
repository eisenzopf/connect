//! Effects that leave the process: one row per submission to a provider.
//!
//! `begin` inserts the row as `submitting` and commits before the request is
//! sent. `settle` records the provider's answer. A `submitting` row found at
//! restart is reconciled by `reconcile_at_start`: a status answer the caller
//! already holds settles it, otherwise it becomes `unknown`. Nothing here ever
//! submits again; a second `begin` with the same provider key is refused.
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection, ErrorCode, OptionalExtension};

/// The answer a provider gave, or the absence of one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Confirmed,
    Failed,
    Unknown,
}
impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// One submission's identity. `idempotency_key` is unique per provider.
pub(crate) struct Effect<'a> {
    pub id: &'a str,
    pub operation_record_id: &'a str,
    pub provider: &'a str,
    pub idempotency_key: &'a str,
    pub provider_ref: Option<&'a str>,
}

/// A `submitting` row seen by restart reconciliation.
#[derive(Debug)]
pub(crate) struct Pending {
    pub id: String,
    pub provider: String,
    pub idempotency_key: String,
    pub provider_ref: Option<String>,
}

/// What a provider status query said about a pending submission.
pub(crate) struct Answer {
    pub outcome: Outcome,
    pub provider_ref: Option<String>,
    pub observation: Option<String>,
}

/// Observation marker for a row recorded from a status query rather than
/// from a submission of ours. The operation record reports it as such.
pub(crate) const OBSERVED: &str = r#"{"idempotency":"status-query"}"#;

fn refused(error: rusqlite::Error) -> Error {
    match error {
        rusqlite::Error::SqliteFailure(ref failure, _)
            if failure.code == ErrorCode::ConstraintViolation =>
        {
            Error::new("conflict", "External effect was already submitted")
        }
        _ => Error::storage(),
    }
}

/// Reserve the submission before it is sent. Refuses a repeated key.
pub(crate) fn begin(c: &Connection, effect: &Effect<'_>) -> Result<()> {
    let now = crate::now();
    c.execute(
        "INSERT INTO external_effects(id,operation_record_id,provider,idempotency_key,state,provider_ref,created_at,updated_at) VALUES(?1,?2,?3,?4,'submitting',?5,?6,?6)",
        params![effect.id, effect.operation_record_id, effect.provider, effect.idempotency_key, effect.provider_ref, now],
    )
    .map_err(refused)?;
    Ok(())
}

/// Record an effect that is already answered when it becomes known, such as
/// a provider resource found by a status query or a settled local cleanup.
/// Returns false when the same id was already recorded.
pub(crate) fn record(
    c: &Connection,
    effect: &Effect<'_>,
    outcome: Outcome,
    observation: Option<&str>,
) -> Result<bool> {
    let now = crate::now();
    let inserted = c
        .execute(
            "INSERT INTO external_effects(id,operation_record_id,provider,idempotency_key,state,provider_ref,observation_json,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?8) ON CONFLICT(id) DO NOTHING",
            params![effect.id, effect.operation_record_id, effect.provider, effect.idempotency_key, outcome.as_str(), effect.provider_ref, observation, now],
        )
        .map_err(refused)?;
    Ok(inserted == 1)
}

/// Record the provider's answer. This module is the table's only writer, so
/// it enforces the rules here rather than in a trigger: identity columns are
/// never written, a known reference is never replaced, and confirmed or
/// failed evidence is final (only a same-state repeat is accepted). A refused
/// change, or an unknown id, writes nothing and returns `conflict`.
pub(crate) fn settle(
    c: &Connection,
    id: &str,
    outcome: Outcome,
    provider_ref: Option<&str>,
    observation: Option<&str>,
) -> Result<usize> {
    let changed = c
        .execute(
            "UPDATE external_effects SET state=?2,provider_ref=COALESCE(provider_ref,?3),observation_json=COALESCE(?4,observation_json),updated_at=?5 WHERE id=?1 AND (state IN ('submitting','unknown') OR state=?2)",
            params![id, outcome.as_str(), provider_ref, observation, crate::now()],
        )
        .map_err(|_| Error::storage())?;
    if changed == 0 {
        return Err(Error::new("conflict", "External effect evidence is final"));
    }
    Ok(changed)
}

/// `settle` only while the row is still `submitting` or `unknown`.
pub(crate) fn settle_pending(
    c: &Connection,
    id: &str,
    outcome: Outcome,
    provider_ref: Option<&str>,
    observation: Option<&str>,
) -> Result<usize> {
    c.execute(
        "UPDATE external_effects SET state=?2,provider_ref=COALESCE(provider_ref,?3),observation_json=COALESCE(?4,observation_json),updated_at=?5 WHERE id=?1 AND state IN ('submitting','unknown')",
        params![id, outcome.as_str(), provider_ref, observation, crate::now()],
    )
    .map_err(|_| Error::storage())
}

/// A submission whose answer can no longer arrive becomes `unknown`.
pub(crate) fn mark_unknown(c: &Connection, id: &str) -> Result<usize> {
    c.execute(
        "UPDATE external_effects SET state='unknown',updated_at=?2 WHERE id=?1 AND state='submitting'",
        params![id, crate::now()],
    )
    .map_err(|_| Error::storage())
}

/// Reconcile every `submitting` row (of one operation, or of all) left by a
/// previous runtime. `status` is asked for each; a provider that offers a
/// status query and already answered returns that answer, anything else
/// returns None and the row becomes `unknown`. Returns the rows reconciled.
pub(crate) fn reconcile_at_start(
    c: &Connection,
    operation_record_id: Option<&str>,
    mut status: impl FnMut(&Pending) -> Result<Option<Answer>>,
) -> Result<usize> {
    let mut statement = c
        .prepare_cached("SELECT id,provider,idempotency_key,provider_ref FROM external_effects WHERE state='submitting' AND (?1 IS NULL OR operation_record_id=?1) ORDER BY id")
        .map_err(|_| Error::storage())?;
    let pending = statement
        .query_map([operation_record_id], |r| {
            Ok(Pending {
                id: r.get(0)?,
                provider: r.get(1)?,
                idempotency_key: r.get(2)?,
                provider_ref: r.get(3)?,
            })
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    drop(statement);
    for row in &pending {
        match status(row)? {
            Some(answer) => {
                settle(
                    c,
                    &row.id,
                    answer.outcome,
                    answer.provider_ref.as_deref(),
                    answer.observation.as_deref(),
                )?;
            }
            None => {
                mark_unknown(c, &row.id)?;
            }
        }
    }
    Ok(pending.len())
}

/// Whether this id names an external effect (rather than a local one).
pub(crate) fn exists(c: &Connection, id: &str) -> Result<bool> {
    c.query_row("SELECT 1 FROM external_effects WHERE id=?1", [id], |_| {
        Ok(())
    })
    .optional()
    .map(|found| found.is_some())
    .map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests;
