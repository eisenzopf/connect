//! The only writer of `durable_external_effects`: effects that leave the
//! process, such as a provider call or a SIP INVITE.
//!
//! Only attempts that leave the process are recorded here; work inside the process
//! never is. `begin_effect` commits the row as submitting, and marks its
//! operation Committing, before the request is sent. `settle_effect` records
//! the provider's answer once. At restart the service closes a submitting row
//! of a dead process as unknown with [`Tx::close_effect_unknown`]; a status
//! answer may later settle it. Nothing moves a row back to submitting, and a
//! second begin with the same provider key is refused, also after unknown, so
//! an attempt is never resubmitted.
use crate::check::{self, now_ms, storage};
use crate::operations::{self, Accepted};
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};

#[derive(Clone, Copy, Debug)]
pub struct EffectIntent<'a> {
    pub id: &'a str,
    pub provider: &'a str,
    /// Unique per provider; the provider's own idempotency key when it has one.
    pub idempotency_key: &'a str,
    pub provider_ref: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectState {
    Submitting,
    Confirmed,
    Failed,
    Unknown,
}

impl EffectState {
    fn parse(text: &str) -> rusqlite::Result<Self> {
        Ok(match text {
            "submitting" => Self::Submitting,
            "confirmed" => Self::Confirmed,
            "failed" => Self::Failed,
            "unknown" => Self::Unknown,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }
}

/// The provider's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    Confirmed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectRecord {
    pub id: String,
    pub operation_record_id: i64,
    pub provider: String,
    pub idempotency_key: String,
    pub state: EffectState,
    pub owner_epoch: String,
    pub provider_ref: Option<String>,
    pub observation_json: Option<String>,
    pub created_at: i64,
    pub settled_at: Option<i64>,
}

const COLUMNS: &str = "id,operation_record_id,provider,idempotency_key,state,owner_epoch,provider_ref,observation_json,created_at,settled_at";

fn record(r: &Row<'_>) -> rusqlite::Result<EffectRecord> {
    Ok(EffectRecord {
        id: r.get(0)?,
        operation_record_id: r.get(1)?,
        provider: r.get(2)?,
        idempotency_key: r.get(3)?,
        state: EffectState::parse(&r.get::<_, String>(4)?)?,
        owner_epoch: r.get(5)?,
        provider_ref: r.get(6)?,
        observation_json: r.get(7)?,
        created_at: r.get(8)?,
        settled_at: r.get(9)?,
    })
}

fn read(c: &Connection, id: &str) -> Result<Option<EffectRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM durable_external_effects WHERE id=?1"
    ))
    .map_err(storage)?
    .query_row([id], record)
    .optional()
    .map_err(storage)
}

impl Tx<'_> {
    /// Rules E1 to E3: reserve the submission and mark the operation
    /// Committing (two statements). Commit the transaction before sending.
    pub fn begin_effect(&mut self, operation: &Accepted, effect: EffectIntent<'_>) -> Result<()> {
        check::id(effect.id, "effect id")?;
        check::token(effect.provider, "provider")?;
        check::id(effect.idempotency_key, "idempotency_key")?;
        check::optional_id(effect.provider_ref, "provider_ref")?;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_external_effects(id,operation_record_id,provider,idempotency_key,state,owner_epoch,provider_ref,created_at) VALUES(?1,?2,?3,?4,'submitting',?5,?6,?7)")
            .map_err(storage)?
            .execute(params![effect.id, operation.record_id(), effect.provider, effect.idempotency_key, self.epoch, effect.provider_ref, now_ms()]);
        match inserted {
            Ok(1) => match operations::mark_committing(self, operation) {
                Ok(()) => Ok(()),
                Err(error) => self.poison(error),
            },
            Ok(_) => Err(Error::Storage),
            Err(error) if check::is_unique_violation(&error) => {
                Err(Error::Conflict("external effect was already submitted"))
            }
            Err(error) => Err(storage(error)),
        }
    }

    /// Rules E4 to E7: record the answer once, from submitting or unknown. A
    /// known provider reference is never replaced.
    pub fn settle_effect(
        &mut self,
        id: &str,
        settlement: Settlement,
        provider_ref: Option<&str>,
        observation_json: Option<&str>,
    ) -> Result<EffectRecord> {
        check::id(id, "effect id")?;
        check::optional_id(provider_ref, "provider_ref")?;
        check::json(observation_json, check::MAX_DOCUMENT, "observation_json")?;
        let state = match settlement {
            Settlement::Confirmed => "confirmed",
            Settlement::Failed => "failed",
        };
        let settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_external_effects SET state=?2,provider_ref=COALESCE(provider_ref,?3),observation_json=?4,settled_at=?5 WHERE id=?1 AND state IN ('submitting','unknown') RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![id, state, provider_ref, observation_json, now_ms()], record)
            .optional()
            .map_err(storage)?;
        let Some(settled) = settled else {
            return match read(&self.sql, id)? {
                None => Err(Error::NotFound),
                Some(_) => Err(Error::Conflict("external effect is already settled")),
            };
        };
        if provider_ref.is_some() && settled.provider_ref.as_deref() != provider_ref {
            // The row is already written: the transaction must not commit.
            return self.poison(Error::Conflict("provider reference is already known"));
        }
        Ok(settled)
    }
}

impl Tx<'_> {
    /// Rule E8: restart close-out of a submitting attempt whose process died,
    /// conditional on it still being submitting under that owner epoch.
    pub fn close_effect_unknown(&mut self, id: &str, from_epoch: &str) -> Result<EffectRecord> {
        check::id(id, "effect id")?;
        check::id(from_epoch, "owner epoch")?;
        if from_epoch == self.epoch {
            return Err(Error::Invalid("an attempt of this process is not debris"));
        }
        self.sql
            .prepare_cached(&format!("UPDATE durable_external_effects SET state='unknown' WHERE id=?1 AND state='submitting' AND owner_epoch=?2 RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![id, from_epoch], record)
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("external effect changed since it was read"))
    }
}

impl Reads<'_> {
    pub fn effect(&self, id: &str) -> Result<Option<EffectRecord>> {
        check::id(id, "effect id")?;
        read(self.sql, id)
    }

    /// Attempts restart recovery judges: submitting and unknown.
    pub fn unfinished_effects(&self) -> Result<Vec<EffectRecord>> {
        self.sql
            .prepare_cached(&format!("SELECT {COLUMNS} FROM durable_external_effects WHERE state IN ('submitting','unknown') ORDER BY id"))
            .map_err(storage)?
            .query_map([], record)
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)
    }
}
