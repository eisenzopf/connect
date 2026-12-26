//! The only writer of `durable_external_effects`: attempts that leave the
//! process, such as a provider call or a SIP INVITE.
//!
//! [`Tx::begin_effect`] writes the attempt directly as Submitting and marks
//! its operation Committing (two statements); the caller commits before it
//! sends. There is no Prepared state. [`Tx::settle_effect`] records the
//! provider's answer once (one statement). At restart the service closes a
//! submitting row of a dead process as Unknown with
//! [`Tx::close_effect_unknown`]; a status answer may later settle it. Nothing
//! moves a row back to Submitting, so an attempt is never resubmitted.
//! Observations go to logs, not columns.
//!
//! The provider idempotency key is derived, never stored: the installation
//! ID followed by `effect_k` ([`idempotency_key`]). `effect_k` is dense and
//! writer-assigned, so the key is unique per installation by construction,
//! there is no `UNIQUE(provider, idempotency_key)` index, and the INSERT is
//! an append on the primary key.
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
    pub provider_ref: Option<&'a str>,
}

/// Bytes of a derived idempotency key: the 16-byte installation ID and the
/// 8-byte big-endian `effect_k`.
pub const IDEMPOTENCY_KEY_BYTES: usize = 24;

/// The provider idempotency key of an attempt: installation ID, then
/// `effect_k`. Sent with the attempt and re-derived for a status query.
pub fn idempotency_key(installation: &[u8; 16], effect: EffectKey) -> [u8; IDEMPOTENCY_KEY_BYTES] {
    let mut key = [0u8; IDEMPOTENCY_KEY_BYTES];
    key[..16].copy_from_slice(installation);
    key[16..].copy_from_slice(&effect.0.to_be_bytes());
    key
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
    /// Derived: [`idempotency_key`].
    pub idempotency_key: [u8; IDEMPOTENCY_KEY_BYTES],
    pub state: EffectState,
    pub owner_epoch: u64,
    pub provider_ref: Option<String>,
    pub created_at: i64,
    pub settled_at: Option<i64>,
}

const COLUMNS: &str = "effect_k,op_k,provider,state,owner_epoch,provider_ref,created_at,settled_at";

fn record(installation: &[u8; 16]) -> impl Fn(&Row<'_>) -> rusqlite::Result<EffectRecord> + '_ {
    move |r| {
        let effect = EffectKey(r.get(0)?);
        Ok(EffectRecord {
            effect,
            op: OpKey(r.get(1)?),
            provider: r.get(2)?,
            idempotency_key: idempotency_key(installation, effect),
            state: r.get(3)?,
            owner_epoch: r.get(4)?,
            provider_ref: r.get(5)?,
            created_at: r.get(6)?,
            settled_at: r.get(7)?,
        })
    }
}

fn read(c: &Connection, installation: &[u8; 16], effect: i64) -> Result<Option<EffectRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM durable_external_effects WHERE effect_k=?1"
    ))
    .map_err(storage)?
    .query_row([effect], record(installation))
    .optional()
    .map_err(storage)
}

/// An unresolved external effect always pins the issuing original.
pub(crate) const OPEN_OPERATIONS: &str =
    "SELECT op_k FROM durable_external_effects WHERE state IN (1,4)";

pub(crate) fn seed(c: &Connection, keys: &mut Keys) -> Result<()> {
    keys.effect = c
        .query_row(
            "SELECT max(effect_k) FROM durable_external_effects",
            [],
            |r| r.get::<_, Option<i64>>(0),
        )
        .map_err(storage)?
        .unwrap_or(0);
    keys.legacy_effect_high = keys.effect;
    Ok(())
}

impl Tx<'_> {
    /// Issue a begin without changing a handle held outside this
    /// transaction. Only publish the returned handle after the job commits.
    pub fn begin_effect_kept(
        &mut self,
        operation: &Accepted,
        effect: EffectIntent<'_>,
    ) -> Result<(Accepted, EffectKey)> {
        let mut next = Accepted {
            issuance: operation.issuance.clone(),
            device: operation.device.clone(),
            device_signal: operation.device_signal,
            op: operation.op,
            revision: operation.revision,
            epoch: operation.epoch,
            writer: operation.writer,
            operation_id: operation.operation_id.clone(),
            committing: operation.committing,
            accepted_at: operation.accepted_at,
        };
        let key = self.begin_effect(&mut next, effect)?;
        Ok((next, key))
    }

    /// Rules E1 to E3. Only the first effect advances the operation to
    /// Committing. A subsequent begin checks the revision inside its INSERT.
    pub fn begin_effect(
        &mut self,
        operation: &mut Accepted,
        effect: EffectIntent<'_>,
    ) -> Result<EffectKey> {
        check::optional_id(effect.provider_ref, "provider_ref")?;
        self.require_issuance(operation)?;
        if operation.epoch != self.epoch || operation.writer != self.keys.writer {
            return Err(Error::Conflict("operation attempt is no longer open"));
        }
        if operation.committing && operation.control().is_some() {
            return Err(Error::Conflict("control already has a device attempt"));
        }
        if operation
            .control()
            .is_some_and(crate::DeviceAcceptance::requires_publication)
            && effect.provider != Provider::DeviceSignal
        {
            return Err(Error::Invalid("control requires a device signal"));
        }
        if self.live.moves.receipt(operation.op()) {
            return self.begin_receipt(operation, effect);
        }
        if self.live.moves.record(operation.op()).is_some() {
            return self.begin_move(operation, effect);
        }
        let key = self.keys.effect.checked_add(1).ok_or(Error::Storage)?;
        // The first INSERT is fenced by mark_committing in this same
        // transaction. Further attempts use the current revision in the
        // INSERT itself, without a second read or operation update.
        let revision = operation
            .committing
            .then(|| check::to_i64(operation.revision, "revision"))
            .transpose()?;
        let inserted = self.sql.prepare_cached(&format!(
            "INSERT INTO durable_external_effects(effect_k,op_k,provider,state,owner_epoch,provider_ref,created_at) SELECT ?1,?2,?3,1,?4,?5,?6 WHERE ?7 IS NULL OR {}",
            operations::COMMITTING
        )).map_err(storage)?.execute(params![
            key, operation.op, effect.provider, self.epoch, effect.provider_ref, now_ms(), revision,
        ]).map_err(storage)?;
        if inserted != 1 {
            return Err(Error::Conflict("operation attempt is no longer open"));
        }
        if !operation.committing {
            if let Err(error) = operations::mark_committing(self, operation) {
                return self.poison(error);
            }
            operation.issuance = self.issue();
            if let (Provider::DeviceSignal, Some(offer)) = (effect.provider, &operation.device) {
                operation.device_signal = Some(EffectKey(key));
                self.offer_changes
                    .push(crate::offer_dispatch::Change::Begin(
                        operation.op(),
                        EffectKey(key),
                        offer.clone(),
                    ));
            }
        }
        // A retry of an already committing move is a new physical attempt.
        // Never carry a previous device key or a previous job's issuance.
        if operation.device.is_none() {
            operation.issuance = self.issue();
            operation.device_signal =
                (effect.provider == Provider::DeviceSignal).then_some(EffectKey(key));
        }
        self.keys.effect = key;
        self.keys.legacy_effect_high = key;
        self.bytes += 48 + effect.provider_ref.map_or(0, str::len);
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
        if let Some(found) = self.live.moves.effect(effect) {
            if self.live.moves.receipt(found.op) {
                return self.settle_receipt(effect, state, provider_ref, None);
            }
            if provider_ref.is_some() {
                return Err(Error::Invalid("device provider reference"));
            }
            return self.settle_move(effect, state, None);
        }
        let settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_external_effects SET state=?2,provider_ref=COALESCE(provider_ref,?3),settled_at=?4 WHERE effect_k=?1 AND state IN (1,4) RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![effect.0, state, provider_ref, now_ms()], record(self.installation))
            .optional()
            .map_err(storage)?;
        let Some(settled) = settled else {
            return match read(self.sql, self.installation, effect.0)? {
                None => Err(Error::NotFound),
                Some(_) => Err(Error::Conflict("external effect is already settled")),
            };
        };
        if provider_ref.is_some() && settled.provider_ref.as_deref() != provider_ref {
            // The row is already written: the job must not commit.
            return self.poison(Error::Conflict("provider reference is already known"));
        }
        self.bytes += 24 + provider_ref.map_or(0, str::len);
        if settled.provider == Provider::DeviceSignal {
            self.offer_changes.push(crate::offer_dispatch::Change::End(
                settled.op,
                effect,
                state == EffectState::Confirmed,
            ));
        }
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
        self.mark_effect_unknown(effect, from)
    }

    /// The live sender lost this attempt's result. It stays unresolved,
    /// requiring reconciliation with the same idempotency key.
    pub fn lose_effect_outcome(&mut self, effect: EffectKey) -> Result<EffectRecord> {
        self.mark_effect_unknown(effect, self.epoch)
    }

    fn mark_effect_unknown(&mut self, effect: EffectKey, from: i64) -> Result<EffectRecord> {
        if let Some(found) = self.live.moves.effect(effect) {
            if self.live.moves.receipt(found.op) {
                return self.settle_receipt(effect, EffectState::Unknown, None, Some(from));
            }
            return self.settle_move(effect, EffectState::Unknown, Some(from));
        }
        let closed = self
            .sql
            .prepare_cached(&format!("UPDATE durable_external_effects SET state=4 WHERE effect_k=?1 AND state=1 AND owner_epoch=?2 RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![effect.0, from], record(self.installation))
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("external effect changed since it was read"))?;
        self.bytes += 8;
        if closed.provider == Provider::DeviceSignal {
            self.offer_changes
                .push(crate::offer_dispatch::Change::End(closed.op, effect, false));
        }
        Ok(closed)
    }
}

impl Reads<'_> {
    pub fn effect(&self, effect: EffectKey) -> Result<Option<EffectRecord>> {
        if let Some(row) = self.moves.ok_or(Error::Storage)?.effect(effect) {
            return Ok(Some(row.clone()));
        }
        if self
            .keys
            .is_some_and(|keys| effect.0 > keys.legacy_effect_high)
        {
            return Ok(None);
        }
        read(self.sql, self.installation, effect.0)
    }

    /// Every telephone dial that may have rung a phone, answered ones
    /// included. An unfinished move may already have a confirmed dial.
    pub fn telephone_dials(&self) -> Result<Vec<EffectRecord>> {
        let mut rows: Vec<_> = self
            .moves
            .ok_or(Error::Storage)?
            .telephone_dials()
            .collect();
        rows.sort_unstable_by_key(|r| r.effect);
        Ok(rows)
    }

    /// Recover Submitting and Unknown attempts from the ordered owner.
    /// Only a mixed installation can also have non-journal attempts.
    pub fn unfinished_effects(&self) -> Result<Vec<EffectRecord>> {
        let ledger = self.moves.ok_or(Error::Storage)?;
        let mut rows = if self.keys.is_some_and(|keys| keys.legacy_effect_high == 0) {
            Vec::new()
        } else {
            self.sql
            .prepare_cached(&format!("SELECT {COLUMNS} FROM durable_external_effects WHERE state IN (1,4) ORDER BY effect_k"))
            .map_err(storage)?
            .query_map([], record(self.installation))
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)?
        };
        rows.extend(ledger.unfinished_effects());
        rows.sort_unstable_by_key(|r| r.effect);
        Ok(rows)
    }
}

pub(crate) const MOVE_EFFECT_COLLISION:&str="EXISTS (SELECT 1 FROM durable_external_effects e WHERE e.effect_k=coalesce(json_extract(CAST(f.body AS TEXT),'$.change.Issue.effect'),json_extract(CAST(f.body AS TEXT),'$.change.Dial.effect'),json_extract(CAST(f.body AS TEXT),'$.change.Receipt.Issue.effect')))";
