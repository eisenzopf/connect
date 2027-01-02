//! What a telephone move lost in a restart still holds, and its release.
//! Start-up finds these moves in the movement journal. Nothing here sends a
//! SIP message or changes a recorded outcome; `connect-call-settlement` holds
//! the rule and this file supplies the facts the journal recorded.
use super::decisions::{self, Evidence, Fence, Signal, Snapshot};
use super::{ReplaceCarriers, ReplaceMedia, Replacer};
use crate::session_runtime::{
    durable_binding::DurableBinding,
    durable_sink::DurableSink,
    replace_submit::{revision_of, Caller},
};
use connect_call_settlement::{self as settlement, Attestation, Call, Refused, Request};
use connect_durable::{EffectRecord, Error as Storage, IdCodec, OperationRecord as Stored};
use connect_protocol::{
    transitions::{CallCustody, OperationAction, OperationRecord, OperationState},
    Error, Result,
};
use connect_session_runtime::OriginalId;
use connect_store::{lost_call_refusal, PeerOperationClaim};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

const INVALID: Storage = Storage::Invalid("release of a lost telephone move");

/// The part of a decision that ends custody, sealed with the decision. It
/// names the exact dial, so it can never apply to another attempt.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Release {
    credential: String,
    attestation: String,
    /// Names the attestation. The server makes it, never the caller.
    pub(super) evidence: String,
    /// The runtime that took the decision. It is never the call's own.
    runtime: u64,
    expected_revision: u64,
    without_ring_limit: bool,
    dial: Dial,
}

/// One recorded dial. Its Call-ID was committed before the INVITE.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Dial {
    call_id: String,
    /// Wall time in Unix milliseconds.
    sent_at: i64,
    runtime: u64,
}

/// A move whose outcome a restart left unknown after its phone was dialled.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LostMove {
    pub(super) original: OriginalId,
    dial: Dial,
    released: bool,
}

/// Lost moves by public record ID.
pub(crate) type Lost = HashMap<String, LostMove>;

impl Dial {
    /// The movement journal records no ring limit for a dial.
    fn decide(
        &self,
        released: bool,
        runtime: u64,
        at: i64,
        request: Request,
    ) -> std::result::Result<settlement::Release, Refused> {
        // The writer's epoch names one runtime. It starts from the wall clock,
        // which an operator can set back, so its size says nothing about the
        // order. A lost move was read from the journal at the start, under the
        // installation's lock, so another epoch is always an ended runtime.
        if runtime == 0 || runtime == self.runtime {
            return Err(Refused::NotLost);
        }
        settlement::release(
            &Call {
                runtime: &self.runtime.to_string(),
                revision: revision_of(OperationState::Unknown),
                outcome: settlement::Outcome::Unknown,
                sent_at: u64::try_from(self.sent_at / 1000).ok(),
                ring_limit: None,
                retired: false,
                released,
            },
            &runtime.to_string(),
            u64::try_from(at).map_err(|_| Refused::NotLost)?,
            request,
        )
    }
}

impl Release {
    /// `original_may_run` is a fact of the server that decides. A decision
    /// stands in later copies too, so replay passes false.
    fn request(&self, original_may_run: bool) -> std::result::Result<Request, Refused> {
        Ok(Request {
            original_may_run,
            // The commit was fenced on current rights. The sealed journal
            // entry shows on replay that it was.
            authorized: true,
            expected_revision: self.expected_revision,
            without_ring_limit: self.without_ring_limit,
            evidence: Attestation::new(&self.credential, &self.attestation)
                .map_err(|_| Refused::NotLost)?,
        })
    }
}

/// Every telephone dial of an earlier runtime that may have rung a phone, by
/// its move.
pub(in crate::session_runtime) struct Dials(HashMap<i64, Dial>);

impl Dials {
    pub(in crate::session_runtime) fn new(
        effects: Vec<EffectRecord>,
        current: u64,
    ) -> connect_durable::Result<Self> {
        let mut dials = HashMap::with_capacity(effects.len());
        for effect in effects.into_iter().filter(|e| e.owner_epoch != current) {
            let call_id = effect
                .provider_ref
                .filter(|id| !id.is_empty())
                .ok_or(Storage::Invalid("missing dial Call-ID"))?;
            // Effect keys only grow, so the latest attempt stays.
            dials.insert(
                effect.op.get(),
                Dial {
                    call_id,
                    sent_at: effect.created_at,
                    runtime: effect.owner_epoch,
                },
            );
        }
        Ok(Self(dials))
    }

    /// The moves whose custody a person already ended. Each decision must fit
    /// its recorded dial and pass the rule again, once per move.
    pub(in crate::session_runtime) fn released(
        &self,
        decisions: &Snapshot,
    ) -> connect_durable::Result<HashSet<i64>> {
        let mut released = HashSet::new();
        for (target, at, release) in decisions.releases() {
            let request = release.request(false).map_err(|_| INVALID)?;
            let dial = self
                .0
                .get(&target)
                .filter(|dial| **dial == release.dial)
                .ok_or(INVALID)?;
            dial.decide(false, release.runtime, at, request)
                .map_err(|_| INVALID)?;
            if !released.insert(target) {
                return Err(INVALID);
            }
        }
        Ok(released)
    }

    /// Keep the facts of one move that stays unknown after this start.
    pub(in crate::session_runtime) fn lose(
        &self,
        record: &Stored,
        original: &OriginalId,
        released: &HashSet<i64>,
        ids: &IdCodec,
        lost: &mut Lost,
    ) {
        if let Some(dial) = self.0.get(&record.op.get()) {
            lost.insert(
                ids.encode(record.op),
                LostMove {
                    original: original.clone(),
                    dial: dial.clone(),
                    released: released.contains(&record.op.get()),
                },
            );
        }
    }
}

impl decisions::Index {
    pub(super) fn custody(&self, record: &str) -> Option<CallCustody> {
        self.lost.get(record).map(|lost| {
            if lost.released {
                CallCustody::Released
            } else {
                CallCustody::Held
            }
        })
    }

    pub(super) fn mark_released(&mut self, record: &str) {
        if let Some(lost) = self.lost.get_mut(record) {
            lost.released = true;
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    /// What a reader of the move may know. None unless a restart lost it.
    pub(super) fn custody(&self, record: &str) -> Result<Option<CallCustody>> {
        Ok(self
            .decisions
            .lock()
            .map_err(|_| Error::storage())?
            .custody(record))
    }
}

impl<M: ReplaceMedia> Replacer<DurableBinding, M> {
    /// End custody of one lost move. `current` proves rights to this exact
    /// move again when the decision is written. The outcome stays unknown.
    /// In a restored copy that didn't take over, the original may still have
    /// the phone, whatever the epoch says.
    pub(crate) async fn release_lost(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        target: OperationRecord,
        current: Fence,
        original_may_run: bool,
    ) -> Result<OperationRecord> {
        let now = chrono::Utc::now().timestamp();
        self.release_lost_at(caller, claim, target, current, original_may_run, now)
            .await
    }

    async fn release_lost_at(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        target: OperationRecord,
        current: Fence,
        original_may_run: bool,
        now: i64,
    ) -> Result<OperationRecord> {
        let OperationAction::Reconcile {
            operation_id,
            release: Some(asked),
            ..
        } = &claim.action
        else {
            return Err(Error::forbidden());
        };
        if !caller.may_release || !claim.action.well_formed() {
            return Err(Error::forbidden());
        }
        let lost = {
            let index = self
                .carriers
                .decisions
                .lock()
                .map_err(|_| Error::storage())?;
            index.lost.get(&target.record_id).cloned()
        }
        .filter(|_| target.state == OperationState::Unknown)
        .ok_or_else(|| lost_call_refusal(Refused::NotLost))?;
        let release = Release {
            credential: caller.credential.clone(),
            attestation: asked.attestation.clone(),
            evidence: format!("obs_{}", uuid::Uuid::new_v4()),
            runtime: self.carriers.sink.durable().owner_epoch(),
            expected_revision: asked.expected_revision,
            without_ring_limit: asked.without_ring_limit,
            dial: lost.dial.clone(),
        };
        let decided = release
            .request(original_may_run)
            .and_then(|request| {
                lost.dial
                    .decide(lost.released, release.runtime, now, request)
            })
            .map_err(lost_call_refusal)?;
        let carriers = self.carriers.clone();
        let original = lost.original;
        // Memory gives the units back only after the commit. For a moment
        // too much may be held, never too little.
        let signal = Signal::new(
            || true,
            move || {
                carriers.capacity().release_lost(&original, &decided);
            },
        );
        let key = caller.key(operation_id)?;
        let evidence = self.evidence(&key, claim, target, now, Some(Box::new(release)))?;
        self.commit(key, Arc::new(evidence), current, signal)
            .await?
            .ok_or_else(decisions::busy)
    }
}

/// The receipt of a release. A reader learns that custody ended, who may read
/// it is the target's own rule, and nobody is told the attested text.
pub(super) fn receipt(saved: &Evidence, release: &Release) -> OperationRecord {
    crate::session_runtime::replace_submit::decision_receipt(
        "operation.reconcile",
        &saved.operation,
        &saved.target_record,
        Some(saved.conversation.clone()),
        Some(saved.session.clone()),
        saved.at,
        serde_json::json!({
            "target_operation_id": saved.target,
            "state_at_decision": saved.state,
            "disposition": "custody_released",
            "evidence_id": release.evidence,
        }),
    )
}

/// Another decision won between the first look and the reservation.
pub(super) fn already() -> Error {
    lost_call_refusal(Refused::AlreadyReleased)
}

#[cfg(test)]
mod tests;
