//! Historical cleanup once the original candidate's absence is confirmed.
use super::*;
use crate::{
    authority_writer_boundary::phase_ledger::{
        scoped::stopped_candidate::{Compensation, Phase, StoppedCandidate},
        Key, Stage,
    },
    NativeOfferObservation, NativeOfferRuntimeObservation,
};

enum Receipt<'a> {
    Allocation(&'a NativeReplacementAllocated),
    Start(&'a NativeReplacementStartAttempt, Option<&'a str>),
}

struct PhaseBinding<'a> {
    phase: Phase,
    attempt: &'a str,
    effect: &'a str,
    target: &'a str,
    expected: &'a serde_json::Value,
}

impl Receipt<'_> {
    fn allocation(&self) -> &NativeReplacementAllocationAttempt {
        match self {
            Self::Allocation(receipt) => &receipt.attempt,
            Self::Start(attempt, _) => &attempt.allocated.attempt,
        }
    }

    fn binding(&self) -> PhaseBinding<'_> {
        match self {
            Self::Allocation(receipt) => PhaseBinding {
                phase: Phase::Allocation,
                attempt: &receipt.attempt.attempt,
                effect: &receipt.attempt.effect,
                target: &receipt.attempt.target,
                expected: &receipt.attempt.expected,
            },
            Self::Start(attempt, _) => PhaseBinding {
                phase: Phase::Start,
                attempt: &attempt.attempt,
                effect: &attempt.effect,
                target: &attempt.target,
                expected: &attempt.expected,
            },
        }
    }

    fn require_terminal_boundary(&self, c: &Connection) -> Result<()> {
        let allocation = self.allocation();
        let p = &allocation.prepared;
        match self {
            Self::Allocation(receipt) => {
                let exact:bool=c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='allocate' JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=n.operation_record_id AND e.provider='native-replacement-allocate' AND e.state='confirmed' WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.observation_json=?7 AND e.observation_json=?8 AND s.started=1) AND NOT EXISTS(SELECT 1 FROM native_replacement_steps WHERE operation_record_id=?1 AND phase IN ('start','commit') AND started=1)",
                    params![p.record,p.runtime,p.reservation,p.hash,allocation.attempt,allocation.effect,receipt.observation,allocation.target],|r|r.get(0)
                ).map_err(|_|Error::storage())?;
                if !exact {
                    return Err(Error::new(
                        "reconciliation-required",
                        "Replacement candidate may have progressed beyond allocation",
                    ));
                }
            }
            Self::Start(attempt, observation) => {
                let exact:bool=c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='start' JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=n.operation_record_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.observation_json IS ?7 AND e.observation_json=?8 AND s.started=1 AND ((?7 IS NOT NULL AND e.state='confirmed') OR (?7 IS NULL AND e.state='unknown')))",
                    params![p.record,p.runtime,p.reservation,p.hash,attempt.attempt,attempt.effect,observation,attempt.target],|r|r.get(0)
                ).map_err(|_|Error::storage())?;
                if !exact || !commit::not_submitted::permits_candidate_cleanup(c, &p.record)? {
                    return Err(Error::new(
                        "reconciliation-required",
                        "Replacement may have entered movement commit",
                    ));
                }
            }
        }
        Ok(())
    }

    fn compensations(&self, c: &Connection) -> Result<Vec<Compensation>> {
        let allocation = self.allocation();
        let p = &allocation.prepared;
        let mut effects = vec![
            Compensation {
                id: format!("nrc_{}", p.attempt),
                original: p.effect.clone(),
                provider: "native-replacement-prepare".into(),
                mark_unknown: false,
            },
            Compensation {
                id: format!("nrc_{}", allocation.attempt),
                original: allocation.effect.clone(),
                provider: "native-replacement-allocate".into(),
                mark_unknown: false,
            },
        ];
        if let Self::Start(start, _) = self {
            effects.push(Compensation {
                id: format!("nrc_{}", start.attempt),
                original: start.effect.clone(),
                provider: "native-replacement-start".into(),
                mark_unknown: false,
            });
            let mut query = c
                .prepare(
                    "SELECT attempt_id,effect_id,phase FROM native_replacement_media_steps
                 WHERE operation_record_id=?1 AND started=1",
                )
                .map_err(|_| Error::storage())?;
            let steps = query
                .query_map([&p.record], |row| {
                    let attempt: String = row.get(0)?;
                    let phase: String = row.get(2)?;
                    Ok(Compensation {
                        id: format!("nrc_{attempt}"),
                        original: row.get(1)?,
                        provider: format!("native-replacement-{phase}"),
                        mark_unknown: true,
                    })
                })
                .map_err(|_| Error::storage())?;
            for step in steps {
                effects.push(step.map_err(|_| Error::storage())?);
            }
        }
        Ok(effects)
    }
}

impl Store {
    /// Only this exact allocation receipt and observed native absence can
    /// settle a candidate that has never entered Start.
    pub fn record_native_replacement_allocation_stopped(
        &self,
        captured: &NativeReplacementAllocated,
        absent: &dyn NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        self.replacement_candidate_stopped(Receipt::Allocation(captured), absent)
    }

    pub fn record_native_replacement_started_candidate_stopped(
        &self,
        captured: &NativeReplacementStarted,
        absent: &dyn NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        self.replacement_candidate_stopped(
            Receipt::Start(&captured.attempt, Some(&captured.observation)),
            absent,
        )
    }

    /// Only actual absence of this exact owned local native incarnation can
    /// settle uncertain resource preparation. No callback/provider IO is undone.
    pub fn record_native_replacement_uncertain_start_stopped(
        &self,
        uncertain: &NativeReplacementStartUncertain,
        absent: &dyn NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        self.replacement_candidate_stopped(Receipt::Start(&uncertain.attempt, None), absent)
    }

    fn replacement_candidate_stopped(
        &self,
        receipt: Receipt<'_>,
        absent: &dyn NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        let p = &receipt.allocation().prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let expected = absent.observe()?;
        let NativeOfferObservation::Retired {
            runtime_connection_id,
            generation,
        } = &expected
        else {
            return Err(Error::forbidden());
        };
        let binding = receipt.binding();
        if serde_json::json!(runtime_connection_id) != binding.expected["candidate"]
            || serde_json::json!(generation) != binding.expected["generation"]
        {
            return Err(Error::forbidden());
        }
        {
            let (held, mut c) = self.try_replacement_capture_projection(None, |c| {
                let row = rows::by_record(c, &p.record)?;
                let cid = row
                    .record
                    .conversation_id
                    .as_deref()
                    .ok_or_else(Error::forbidden)?;
                let mut scopes = crate::authority_admission::conversation_scopes(
                    c,
                    cid,
                    crate::AuthorityMode::Read,
                )?;
                scopes.extend([
                    AuthorityScope::identity(&row.owner, crate::AuthorityMode::Read)?,
                    AuthorityScope::record(&p.record, crate::AuthorityMode::Write)?,
                ]);
                AuthorityScope::merged(&scopes)
            })?;
            if let Some(result) = self.settle_stopped_candidate(&mut c, &held, &receipt, true)? {
                return Ok(result);
            }
        }
        // Observe physical absence outside SQLite and any authority wait.
        if absent.observe()? != expected {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let row = rows::by_record(&c, &p.record)?;
                let mut scopes = admission::mutation_row_scopes(&row)?;
                scopes.extend(self.native_replacement_bookkeeping_scopes(&c, &p.record)?.2);
                AuthorityScope::merged(&scopes)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        self.settle_stopped_candidate(&mut c, &held, &receipt, false)?
            .ok_or_else(Error::forbidden)
    }

    fn settle_stopped_candidate(
        &self,
        c: &mut Connection,
        held: &Arc<AuthorityGuardSet>,
        receipt: &Receipt<'_>,
        scoped: bool,
    ) -> Result<Option<OperationRecord>> {
        let p = &receipt.allocation().prepared;
        let binding = receipt.binding();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &p.record)?;
        admission::require_row(self, held, &row)?;
        if !scoped {
            let (_, _, scopes) = self.native_replacement_bookkeeping_scopes(&tx, &p.record)?;
            if !self.authority_covers(held, &scopes) {
                return Err(Error::new(
                    "authority-busy",
                    "Replacement cleanup authority changed",
                ));
            }
        }
        receipt.require_terminal_boundary(&tx)?;
        let cleanup = format!("nrc_{}", binding.attempt);
        let already:bool=tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM operation_effects WHERE id=?1 AND operation_record_id=?2 AND compensates_effect_id=?3 AND state='confirmed')",params![cleanup,p.record,binding.effect],|r|r.get(0)
        ).map_err(|_|Error::storage())?;
        if already {
            return Ok(Some(row.record));
        }
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        if scoped {
            // A matching enrollment can depend on this operation even when
            // its subject has no media route.
            let enrolled: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM client_enrollments e
                     JOIN operations o ON o.tenant_id=e.tenant_id
                      AND o.owner_id=e.issuer_identity_id AND o.operation_id=e.complete_operation_id
                     WHERE o.record_id=?1)",
                    [&p.record],
                    |row| row.get(0),
                )
                .map_err(|_| Error::storage())?;
            if enrolled {
                return Ok(None);
            }
        }
        let effects = receipt.compensations(&tx)?;
        let recorded_at = crate::now();
        let permit = if scoped {
            Some(
                self.authority_writer_boundary
                    .native_candidate_stopped_ledger(
                        self,
                        &tx,
                        held,
                        StoppedCandidate {
                            key: Key {
                                record: p.record.clone(),
                                phase: "replacement-candidate-stopped",
                                stage: Stage::Confirm,
                                attempt: binding.attempt.into(),
                                effect: binding.effect.into(),
                                expected: binding.target.into(),
                                reservation: p.reservation.clone(),
                                digest: p.hash.clone(),
                                runtime: p.runtime.clone(),
                            },
                            effects: &effects,
                            recorded_at,
                            phase: binding.phase,
                        },
                    )?,
            )
        } else {
            None
        };
        for effect in effects {
            if effect.mark_unknown {
                tx.execute(
                    "UPDATE operation_effects SET state='unknown' WHERE id=?1 AND state='submitting'",
                    [&effect.original],
                )
                .map_err(|_| Error::storage())?;
            }
            tx.execute(
                "INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation,compensates_effect_id)
                 VALUES(?1,?2,?3,?1,'none','confirmed',1,1,?4)",params![effect.id,p.record,effect.provider,effect.original]
            ).map_err(|_|Error::storage())?;
        }
        let (state, problem) = binding.phase.outcome(row.record.cancel_requested);
        tx.execute(
            "UPDATE operations SET state=?2,problem_json=?3 WHERE record_id=?1",
            params![p.record, state, problem],
        )
        .map_err(|_| Error::storage())?;
        workers::invalidate(&tx, &p.record)?;
        if scoped {
            let sid = row
                .record
                .session_id
                .as_deref()
                .ok_or_else(Error::forbidden)?;
            if !crate::session_participant_lifecycle::reconcile_is_unchanged(&tx, self, sid)? {
                // Roll back tentative journal deltas before admitting the
                // writer for a genuine departure or reconnect mutation.
                return Ok(None);
            }
        }
        native_handoffs::touch_at(&tx, &p.record, self, recorded_at)?;
        let result = rows::by_record(&tx, &p.record)?.record;
        drop(permit);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(Some(result))
    }
}
