//! Private operation.cancel decisions for runtime-owned offers, controls and
//! replacements, and releases of lost telephone moves (see `custody`). The target remains authoritative for its own physical outcome.
//! Current admission of that exact target is required on every read and retry.
use super::custody;
use super::{DurableKeys, DurableSink, OperationKey, ReplaceCarriers, ReplaceMedia, Replacer};
use crate::session_runtime::{
    durable_binding::DurableBinding,
    replace_submit::{cancel_reply, Caller},
};
use connect_durable::{
    session_journal::{Entry, Fact, Phase},
    Durable, Error as Storage,
};
use connect_protocol::{
    transitions::{id, CallCustody, OperationAction, OperationRecord, OperationState},
    Error, Result,
};
use connect_store::PeerOperationClaim;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

pub(crate) const SUBJECT: i64 = connect_durable::session_journal::SUBJECT_DECISION;
/// How often one request may find its target in use or one step further.
const DECISION_TRIES: usize = 16;
pub(crate) type Fence = Arc<dyn Fn() -> bool + Send + Sync>;
/// A decision observes one exact worker. Check its revision at the same
/// final boundary as authority. Signal it only after publishing the receipt.
pub(crate) struct Signal {
    pub(in crate::session_runtime) valid: Fence,
    /// The last check learned nothing, because a lock was in use.
    in_use: Arc<AtomicBool>,
    apply: Box<dyn FnOnce() + Send>,
}

impl Signal {
    pub(in crate::session_runtime) fn new(
        valid: impl Fn() -> bool + Send + Sync + 'static,
        apply: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            valid: Arc::new(valid),
            in_use: Arc::new(AtomicBool::new(false)),
            apply: Box::new(apply),
        }
    }

    /// `observed` answers `None` when it could not look without waiting.
    pub(in crate::session_runtime) fn watching(
        observed: impl Fn() -> Option<bool> + Send + Sync + 'static,
        apply: impl FnOnce() + Send + 'static,
    ) -> Self {
        let in_use = Arc::new(AtomicBool::new(false));
        let noted = in_use.clone();
        let valid = move || {
            let seen = observed();
            noted.store(seen.is_none(), Ordering::Release);
            seen == Some(true)
        };
        Self {
            in_use,
            ..Self::new(valid, apply)
        }
    }

    pub(in crate::session_runtime) fn settled() -> Self {
        Self::new(|| true, || {})
    }

    pub(in crate::session_runtime) fn publish(self) {
        (self.apply)()
    }
}

// Keep the target reference and observed state. No credential, private reason,
// media payload, result or live owner is captured in a decision.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Evidence {
    version: u8,
    tenant: String,
    owner: String,
    pub(super) operation: String,
    pub(super) target: String,
    pub(super) target_record: String,
    target_k: i64,
    pub(super) conversation: String,
    pub(super) session: String,
    pub(super) state: OperationState,
    requested: bool,
    digest: [u8; 32],
    pub(super) at: i64,
    /// Present when the decision ends custody instead of asking to cancel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    release: Option<Box<custody::Release>>,
}

impl Evidence {
    fn require_target(&self, permitted: &str) -> Result<()> {
        if self.target_record != permitted {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    fn replay(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        permitted: &str,
    ) -> Result<OperationRecord> {
        self.require_target(permitted)?;
        match &claim.action {
            OperationAction::Get { .. } if caller.may_read_operation => {
                if claim.connection_id.is_some()
                    || claim
                        .conversation_id
                        .as_ref()
                        .is_some_and(|v| v != &self.conversation)
                    || claim
                        .session_id
                        .as_ref()
                        .is_some_and(|v| v != &self.session)
                {
                    return Err(Error::forbidden());
                }
            }
            OperationAction::Cancel {
                target_operation_id,
                ..
            } if caller.may_cancel_operation => {
                if target_operation_id != &self.target || digest(claim)? != self.digest {
                    return Err(conflict());
                }
            }
            OperationAction::Reconcile {
                target_operation_id,
                release: Some(_),
                ..
            } if caller.may_release => {
                if target_operation_id != &self.target || digest(claim)? != self.digest {
                    return Err(conflict());
                }
            }
            _ => return Err(Error::forbidden()),
        }
        self.record()
    }

    fn record(&self) -> Result<OperationRecord> {
        if let Some(release) = &self.release {
            return Ok(custody::receipt(self, release));
        }
        crate::session_runtime::replace_submit::decision_record(
            &self.operation,
            &self.target,
            &self.target_record,
            self.state,
            self.requested,
            Some(self.conversation.clone()),
            Some(self.session.clone()),
            self.at,
        )
    }

    fn fact(&self, keys: DurableKeys) -> connect_durable::Result<Fact> {
        Ok(Fact {
            tenant_k: keys.tenant,
            actor_k: keys.principal,
            // Pin the precise target while the decision depends on its
            // original authority, including after independent retention.
            conversation_k: None,
            session_k: None,
            subject_kind: SUBJECT,
            subject_k: self.target_k,
            revision: Some(1),
            occurred_ms: self.at.checked_mul(1000).ok_or(Storage::Storage)?,
            phase: Phase::Immediate {
                mutation_id: self.operation.clone(),
                digest: self.digest,
            },
            body: serde_json::to_vec(self).map_err(|_| Storage::Storage)?,
            deliveries: Vec::new(),
        })
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Snapshot(Arc<HashMap<OperationKey, Arc<Evidence>>>);

impl Snapshot {
    #[cfg(test)]
    pub(super) fn alter(&mut self, change: impl Fn(&mut custody::Release)) {
        for saved in Arc::make_mut(&mut self.0).values_mut() {
            if let Some(release) = Arc::make_mut(saved).release.as_deref_mut() {
                change(release);
            }
        }
    }

    /// Every committed release: target, time in Unix seconds, and evidence.
    pub(super) fn releases(&self) -> impl Iterator<Item = (i64, i64, &custody::Release)> {
        self.0
            .values()
            .filter_map(|saved| Some((saved.target_k, saved.at, saved.release.as_deref()?)))
    }

    pub(crate) fn restore(
        &mut self,
        entry: &Entry,
        read: &connect_durable::Reads<'_>,
        ids: &connect_durable::IdCodec,
    ) -> connect_durable::Result<()> {
        use connect_durable::{Command, Status};
        let invalid = Storage::Invalid("runtime cancellation decision");
        let fact = &entry.fact;
        let saved: Evidence = serde_json::from_slice(&fact.body).map_err(|_| invalid.clone())?;
        let keys = DurableKeys {
            tenant: fact.tenant_k,
            principal: fact.actor_k,
        };
        if entry.seq <= 0
            || saved.version != 1
            || saved.operation == saved.target
            || (saved.requested
                && !matches!(
                    saved.state,
                    OperationState::Accepted
                        | OperationState::Preparing
                        | OperationState::Committing
                ))
            || [
                &saved.tenant,
                &saved.owner,
                &saved.operation,
                &saved.target,
                &saved.target_record,
                &saved.conversation,
                &saved.session,
            ]
            .iter()
            .any(|s| id(s).is_err())
            || saved.record().is_err()
            || saved.fact(keys)? != *fact
        {
            return Err(invalid);
        }
        // Never let public strings in a private payload select their own
        // principal. This lookup happens once, before serving any requests.
        let tenant = read
            .tenant_by_id(&saved.tenant)?
            .filter(|k| k.get() == keys.tenant)
            .ok_or_else(|| invalid.clone())?;
        let actor = read
            .principal_by_id(tenant, &saved.owner)?
            .filter(|k| k.get() == keys.principal)
            .ok_or_else(|| invalid.clone())?;
        let target = read
            .operation(actor, saved.target.as_bytes())?
            .ok_or_else(|| invalid.clone())?;
        let scope = target.source.as_deref().ok_or_else(|| invalid.clone())?;
        // A move names as its initiator whoever started the call. That need not
        // be the person who moves and cancels, so it says nothing about them:
        // the target was read above as an operation of that very person.
        let owned = if target.command == Command::ConnectionReplace {
            scope.replacement().is_some()
        } else {
            crate::session_runtime::offer_journal::source(&target)?
                .1
                .initiator_identity
                == saved.owner
        };
        // A live observation can precede the current target. A terminal
        // observation cannot be reversed. An interrupted attempt can be
        // re-admitted at a higher revision under the same logical ID.
        let consistent = match saved.state {
            OperationState::Completed => target.status()? == Status::Succeeded,
            OperationState::Cancelled => target.status()? == Status::Cancelled,
            OperationState::Failed => {
                target.accepted_revision > 1
                    || matches!(
                        target.status()?,
                        Status::Failed(_) | Status::Expired | Status::Interrupted
                    )
            }
            _ => true,
        };
        // Only a move with no recorded outcome can have been released. The
        // start-up recovery checks the release against the dial itself.
        let released = saved.release.is_none()
            || (saved.state == OperationState::Unknown
                && target.command == Command::ConnectionReplace
                && target.status()? == Status::Unknown);
        if !consistent
            || !released
            || !owned
            || target.op.get() != saved.target_k
            || ids.encode(target.op) != saved.target_record
            || scope.conversation_id != saved.conversation
            || scope.session_id != saved.session
            || target.owner != actor
            || target.operation_id != saved.target.as_bytes()
        {
            return Err(invalid);
        }
        let key = OperationKey {
            tenant: saved.tenant.clone(),
            owner: saved.owner.clone(),
            operation: saved.operation.clone(),
            keys,
        };
        if self.0.contains_key(&key) {
            return Err(invalid);
        }
        Arc::make_mut(&mut self.0).insert(key, Arc::new(saved));
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Index {
    recovered: Snapshot,
    settled: HashMap<OperationKey, Arc<Evidence>>,
    pending: HashMap<OperationKey, String>,
    limit: u64,
    /// Telephone moves an earlier runtime left unknown.
    pub(super) lost: custody::Lost,
    /// Moves with a release being written. An unresolved commit stays here.
    releasing: HashSet<String>,
}

impl Index {
    fn saved(&self, key: &OperationKey) -> Option<&Arc<Evidence>> {
        self.settled.get(key).or_else(|| self.recovered.0.get(key))
    }

    // An intervening admission or settlement can win after the initial
    // lookup. The grant for another record can reveal neither a changed
    // intent nor the fact that the saved cancellation is still in flight.
    fn reserve(
        &mut self,
        key: &OperationKey,
        proposed: &Evidence,
    ) -> Result<Option<OperationRecord>> {
        if let Some(saved) = self.saved(key) {
            saved.require_target(&proposed.target_record)?;
            if saved.digest != proposed.digest {
                return Err(conflict());
            }
            return saved.record().map(Some);
        }
        if let Some(record) = self.pending.get(key) {
            return Err(if record == &proposed.target_record {
                busy()
            } else {
                Error::forbidden()
            });
        }
        if (self.recovered.0.len() + self.settled.len() + self.pending.len()) as u64 >= self.limit {
            return Err(Error::new(
                "capacity-exceeded",
                "Cancellation receipts full",
            ));
        }
        if proposed.release.is_some() {
            let record = &proposed.target_record;
            if self.custody(record) != Some(CallCustody::Held) {
                return Err(custody::already());
            }
            if !self.releasing.insert(record.clone()) {
                return Err(busy());
            }
        }
        self.pending
            .insert(key.clone(), proposed.target_record.clone());
        Ok(None)
    }
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(in crate::session_runtime) fn install_decisions(
        &self,
        recovered: Snapshot,
        limit: u64,
        lost: custody::Lost,
    ) {
        *self.decisions.lock().unwrap_or_else(|e| e.into_inner()) = Index {
            recovered,
            limit,
            lost,
            ..Index::default()
        };
    }
}

pub(super) fn busy() -> Error {
    Error::new("authority-busy", "Cancellation decision in progress")
}

pub(super) fn conflict() -> Error {
    Error::new(
        "conflict",
        "Cancellation intent disagrees with the original",
    )
}

pub(crate) fn digest(claim: &PeerOperationClaim) -> Result<[u8; 32]> {
    let normalized = match &claim.action {
        OperationAction::Cancel {
            target_operation_id,
            reason,
            ..
        } => serde_json::json!({
            "type": "operation.cancel", "cid": claim.conversation_id, "sid": claim.session_id,
            "connid": claim.connection_id, "operation_id": target_operation_id, "reason": reason,
        }),
        OperationAction::Reconcile {
            target_operation_id,
            outcome,
            release: Some(release),
            ..
        } => serde_json::json!({
            "type": "operation.reconcile", "cid": claim.conversation_id, "sid": claim.session_id,
            "connid": claim.connection_id, "operation_id": target_operation_id,
            "outcome": outcome, "release": release,
        }),
        _ => return Err(Error::forbidden()),
    };
    let body = serde_jcs::to_vec(&normalized).map_err(|_| Error::storage())?;
    Ok(Sha256::digest(body).into())
}

impl<M: ReplaceMedia> Replacer<DurableBinding, M> {
    fn decision(&self, key: &OperationKey) -> Result<Option<Arc<Evidence>>> {
        let index = self
            .carriers
            .decisions
            .lock()
            .map_err(|_| Error::storage())?;
        // Before a target is authorized, an uncommitted decision must be
        // indistinguishable from an absent one.
        Ok(index.saved(key).cloned())
    }

    /// A Get of a decision is a read of its original target authority. The
    /// signed command retained by the service remains the original Get.
    pub(crate) fn decision_target(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
    ) -> Result<Option<PeerOperationClaim>> {
        let OperationAction::Get { operation_id } = &claim.action else {
            return Ok(None);
        };
        if !caller.may_read_operation {
            return Err(Error::forbidden());
        }
        let Some(saved) = self.decision(&caller.key(operation_id)?)? else {
            return Ok(None);
        };
        if claim.connection_id.is_some()
            || claim
                .conversation_id
                .as_ref()
                .is_some_and(|v| v != &saved.conversation)
            || claim
                .session_id
                .as_ref()
                .is_some_and(|v| v != &saved.session)
        {
            return Err(Error::forbidden());
        }
        Ok(Some(PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: saved.target.clone(),
            },
            conversation_id: Some(saved.conversation.clone()),
            session_id: Some(saved.session.clone()),
            connection_id: None,
        }))
    }

    /// Only the grant for the same authorized target record can disclose the
    /// earlier decision. Do not consult the target's *new* state on replay.
    pub(crate) fn recorded_decision(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        permitted: &str,
    ) -> Result<Option<OperationRecord>> {
        let operation = match &claim.action {
            OperationAction::Get { operation_id }
            | OperationAction::Cancel { operation_id, .. }
            | OperationAction::Reconcile {
                operation_id,
                release: Some(_),
                ..
            } => operation_id,
            _ => return Ok(None),
        };
        let Some(saved) = self.decision(&caller.key(operation)?)? else {
            return Ok(None);
        };
        saved.replay(caller, claim, permitted).map(Some)
    }

    /// Decide on what the target is now. The final check runs inside the
    /// writer and may not wait there, so a worker that takes a step, or only
    /// holds its lock, at that moment rolls the decision back. Nothing was
    /// saved or asked then. `observe` takes that lock out here, waiting for
    /// its holder, and the decision is tried again on what it finds. Without
    /// a lock to wait for and without a step taken, there is no second try.
    pub(crate) async fn decide_current(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        fence: impl Fn() -> Result<Fence>,
        observe: impl Fn() -> Result<(OperationRecord, Signal)>,
    ) -> Result<OperationRecord> {
        let mut tried = None;
        for _ in 0..DECISION_TRIES {
            let (target, signal) = observe()?;
            let view = (target.state, target.revision, target.cancel_requested);
            if tried == Some(view) {
                break;
            }
            let in_use = signal.in_use.clone();
            let decided = self.attempt(caller, claim, target, fence()?, signal);
            if let Some(record) = decided.await? {
                return Ok(record);
            }
            tried = (!in_use.load(Ordering::Acquire)).then_some(view);
        }
        Err(busy())
    }

    #[cfg(test)]
    pub(crate) async fn decide(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        target: OperationRecord,
        current: Fence,
        signal: Signal,
    ) -> Result<OperationRecord> {
        self.attempt(caller, claim, target, current, signal)
            .await?
            .ok_or_else(busy)
    }

    /// Retain publication independently of the transport. A cancelled client
    /// future cannot suppress a committed signal or create a second one.
    /// `None` when the target moved on, or was in use, at the final check.
    async fn attempt(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        target: OperationRecord,
        current: Fence,
        signal: Signal,
    ) -> Result<Option<OperationRecord>> {
        let OperationAction::Cancel {
            operation_id,
            target_operation_id,
            ..
        } = &claim.action
        else {
            return Err(Error::forbidden());
        };
        if !caller.may_cancel_operation
            || target.operation_id != *target_operation_id
            || target.operation_id == *operation_id
        {
            return Err(Error::forbidden());
        }
        let key = caller.key(operation_id)?;
        let now = chrono::Utc::now().timestamp();
        // Refuse a target that has not registered the request.
        cancel_reply(operation_id, &target, now)?;
        let evidence = Arc::new(self.evidence(&key, claim, target, now, None)?);
        self.commit(key, evidence, current, signal).await
    }

    pub(super) fn evidence(
        &self,
        key: &OperationKey,
        claim: &PeerOperationClaim,
        target: OperationRecord,
        now: i64,
        release: Option<Box<custody::Release>>,
    ) -> Result<Evidence> {
        Ok(Evidence {
            version: 1,
            tenant: key.tenant.clone(),
            owner: key.owner.clone(),
            operation: key.operation.clone(),
            target: target.operation_id,
            target_k: self
                .carriers
                .sink
                .durable()
                .ids()
                .decode::<connect_durable::OpKey>(&target.record_id)
                .map_err(|_| Error::storage())?
                .get(),
            target_record: target.record_id,
            conversation: target.conversation_id.ok_or_else(Error::forbidden)?,
            session: target.session_id.ok_or_else(Error::forbidden)?,
            state: target.state,
            requested: target.cancel_requested,
            digest: digest(claim)?,
            at: now,
            release,
        })
    }

    pub(super) async fn commit(
        &self,
        key: OperationKey,
        evidence: Arc<Evidence>,
        current: Fence,
        signal: Signal,
    ) -> Result<Option<OperationRecord>> {
        let record = evidence.record()?;
        let fact = evidence.fact(key.keys).map_err(|_| Error::storage())?;
        let ledger = self.carriers.decisions.clone();
        {
            let mut index = ledger.lock().map_err(|_| Error::storage())?;
            if let Some(record) = index.reserve(&key, &evidence)? {
                return Ok(Some(record));
            }
        }
        let db = self.carriers.sink.durable().clone();
        tokio::spawn(async move {
            let valid = signal.valid.clone();
            let stale = Arc::new(AtomicBool::new(false));
            let changed = stale.clone();
            let fence: Fence = Arc::new(move || {
                if !current() {
                    return false;
                }
                if !valid() {
                    changed.store(true, Ordering::Release);
                    return false;
                }
                true
            });
            let committed = append(&db, fact, evidence.target.clone(), fence).await;
            let mut index = ledger.lock().map_err(|_| Error::storage())?;
            // Unresolved commits stay fenced until verified restart.
            if !matches!(committed, Err(Storage::Storage | Storage::Closed)) {
                index.pending.remove(&key);
                if evidence.release.is_some() {
                    index.releasing.remove(&evidence.target_record);
                }
            }
            match committed {
                Ok(_) => {
                    if evidence.release.is_some() {
                        index.mark_released(&evidence.target_record);
                    }
                    index.settled.insert(key, evidence);
                    drop(index);
                    signal.publish();
                    Ok(Some(record))
                }
                Err(Storage::Conflict(_)) => Err(conflict()),
                Err(Storage::Forbidden(_)) if stale.load(Ordering::Acquire) => Ok(None),
                Err(Storage::Forbidden(_)) => Err(Error::forbidden()),
                Err(Storage::Busy) => Err(busy()),
                Err(_) => Err(Error::storage()),
            }
        })
        .await
        .map_err(|_| Error::storage())?
    }
}

async fn append(
    db: &Arc<Durable>,
    fact: Fact,
    target: String,
    current: Fence,
) -> connect_durable::Result<connect_durable::Cost> {
    let expected = Arc::new(fact);
    let proposed = expected.clone();
    let done = db
        .write_retained(move |tx| {
            tx.require_operation_target(proposed.tenant_k, proposed.actor_k, target.as_bytes())?;
            tx.append_session_facts(std::slice::from_ref(proposed.as_ref()))?;
            tx.guard_session_commit(move || current())
        })
        .await;
    match done {
        Ok(done) => Ok(done.cost),
        Err(Storage::Storage) => {
            // write_retained keeps the actual commit receipt even if its wake
            // is lost. Without it, only a proven absence permits another try.
            // A name by itself never licenses sending a cancellation.
            let absent = db
                .read(move |read| {
                    let Phase::Immediate { mutation_id, .. } = &expected.phase else {
                        return Err(Storage::Storage);
                    };
                    read.session_mutation_absent(expected.tenant_k, expected.actor_k, mutation_id)
                })
                .await?;
            Err(if absent.value {
                Storage::Busy
            } else {
                Storage::Storage
            })
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests;
