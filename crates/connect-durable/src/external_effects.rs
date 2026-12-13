//! The only writer of `durable_external_effects`: attempts that leave the
//! process, such as a provider call or a SIP INVITE.
//!
//! [`Tx::begin_effect`] writes the attempt directly as Submitting and marks
//! its operation Committing (two statements); the caller commits before it
//! sends. There is no Prepared state. [`Tx::settle_effect`] records the
//! provider's answer once (one statement). At restart the service closes a
//! submitting row of a dead process as Unknown with
//! [`Tx::close_effect_unknown`]; a status answer may later settle it. Nothing
//! moves a row back to Submitting, and a second begin with the same
//! `(provider, idempotency_key)` is refused, also after Unknown, so an
//! attempt is never resubmitted. Observations go to logs, not columns.
use crate::check::{self, now_ms, storage};
use crate::codes::{EffectState, Provider};
use crate::keys::{EffectKey, Keys, OpKey};
use crate::operations::{self, Accepted};
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};

#[derive(Clone, Copy, Debug)]
pub struct EffectIntent<'a> {
    pub provider: Provider,
    /// Unique per provider; the provider's own idempotency key when it has
    /// one. 1 to 128 bytes.
    pub idempotency_key: &'a [u8],
    pub provider_ref: Option<&'a str>,
}

/// The provider's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    Confirmed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectRecord {
    pub effect: EffectKey,
    pub op: OpKey,
    pub provider: Provider,
    pub idempotency_key: Vec<u8>,
    pub state: EffectState,
    pub owner_epoch: u64,
    pub provider_ref: Option<String>,
    pub created_at: i64,
    pub settled_at: Option<i64>,
}

const COLUMNS: &str =
    "effect_k,op_k,provider,idempotency_key,state,owner_epoch,provider_ref,created_at,settled_at";

fn record(r: &Row<'_>) -> rusqlite::Result<EffectRecord> {
    Ok(EffectRecord {
        effect: EffectKey(r.get(0)?),
        op: OpKey(r.get(1)?),
        provider: r.get(2)?,
        idempotency_key: r.get(3)?,
        state: r.get(4)?,
        owner_epoch: r.get(5)?,
        provider_ref: r.get(6)?,
        created_at: r.get(7)?,
        settled_at: r.get(8)?,
    })
}

fn read(c: &Connection, effect: i64) -> Result<Option<EffectRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM durable_external_effects WHERE effect_k=?1"
    ))
    .map_err(storage)?
    .query_row([effect], record)
    .optional()
    .map_err(storage)
}

pub(crate) fn seed(c: &Connection, keys: &mut Keys) -> Result<()> {
    keys.effect = c
        .query_row(
            "SELECT max(effect_k) FROM durable_external_effects",
            [],
            |r| r.get::<_, Option<i64>>(0),
        )
        .map_err(storage)?
        .unwrap_or(0);
    Ok(())
}

impl Tx<'_> {
    /// Rules E1 to E3: write the attempt as Submitting and mark the
    /// operation Committing (two statements). The handle follows the new
    /// revision. Commit before sending.
    pub fn begin_effect(
        &mut self,
        operation: &mut Accepted,
        effect: EffectIntent<'_>,
    ) -> Result<EffectKey> {
        check::key_bytes(effect.idempotency_key, "idempotency_key")?;
        check::optional_id(effect.provider_ref, "provider_ref")?;
        let key = self.keys.effect + 1;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_external_effects(effect_k,op_k,provider,idempotency_key,state,owner_epoch,provider_ref,created_at) VALUES(?1,?2,?3,?4,1,?5,?6,?7)")
            .map_err(storage)?
            .execute(params![key, operation.op, effect.provider, effect.idempotency_key, self.epoch, effect.provider_ref, now_ms()]);
        match inserted {
            Ok(1) => {}
            Ok(_) => return Err(Error::Storage),
            Err(error) if check::is_unique_violation(&error) => {
                return Err(Error::Conflict("external effect was already submitted"))
            }
            Err(error) => return Err(storage(error)),
        }
        if let Err(error) = operations::mark_committing(self, operation) {
            return self.poison(error);
        }
        self.keys.effect = key;
        self.bytes += 56 + effect.idempotency_key.len() + effect.provider_ref.map_or(0, str::len);
        Ok(EffectKey(key))
    }

    /// Rules E4 to E7: record the answer once, from Submitting or Unknown.
    /// One statement. A known provider reference is never replaced.
    pub fn settle_effect(
        &mut self,
        effect: EffectKey,
        settlement: Settlement,
        provider_ref: Option<&str>,
    ) -> Result<EffectRecord> {
        check::optional_id(provider_ref, "provider_ref")?;
        let state = match settlement {
            Settlement::Confirmed => EffectState::Confirmed,
            Settlement::Failed => EffectState::Failed,
        };
        let settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_external_effects SET state=?2,provider_ref=COALESCE(provider_ref,?3),settled_at=?4 WHERE effect_k=?1 AND state IN (1,4) RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![effect.0, state, provider_ref, now_ms()], record)
            .optional()
            .map_err(storage)?;
        let Some(settled) = settled else {
            return match read(self.sql, effect.0)? {
                None => Err(Error::NotFound),
                Some(_) => Err(Error::Conflict("external effect is already settled")),
            };
        };
        if provider_ref.is_some() && settled.provider_ref.as_deref() != provider_ref {
            // The row is already written: the job must not commit.
            return self.poison(Error::Conflict("provider reference is already known"));
        }
        self.bytes += 24 + provider_ref.map_or(0, str::len);
        Ok(settled)
    }

    /// Rule E8: restart close-out of a submitting attempt whose process
    /// died, conditional on it still being submitting under that epoch.
    pub fn close_effect_unknown(
        &mut self,
        effect: EffectKey,
        from_epoch: u64,
    ) -> Result<EffectRecord> {
        let from = check::to_i64(from_epoch, "owner epoch")?;
        if from == self.epoch {
            return Err(Error::Invalid("an attempt of this process is not debris"));
        }
        let closed = self
            .sql
            .prepare_cached(&format!("UPDATE durable_external_effects SET state=4 WHERE effect_k=?1 AND state=1 AND owner_epoch=?2 RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![effect.0, from], record)
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("external effect changed since it was read"))?;
        self.bytes += 8;
        Ok(closed)
    }
}

impl Reads<'_> {
    pub fn effect(&self, effect: EffectKey) -> Result<Option<EffectRecord>> {
        read(self.sql, effect.0)
    }

    /// Attempts restart recovery judges: Submitting and Unknown, from the
    /// partial index.
    pub fn unfinished_effects(&self) -> Result<Vec<EffectRecord>> {
        self.sql
            .prepare_cached(&format!("SELECT {COLUMNS} FROM durable_external_effects WHERE state IN (1,4) ORDER BY effect_k"))
            .map_err(storage)?
            .query_map([], record)
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)
    }
}
