//! Reading and settling setup steps held in memory (decision D4).
//!
//! Before the switch-over a replacement's allocation and start live only in
//! the owner's memory. The switch-over writes them once, with their
//! confirmations; from then on, or for a setup this process does not hold,
//! readers use those rows.
use super::*;

/// Whether `phase` was begun with these ids and expectation and not lost,
/// and, when `observation` is given, confirmed with it.
pub(super) fn setup_step(
    store: &Store,
    c: &Connection,
    record: &str,
    phase: &str,
    attempt: &str,
    effect: &str,
    expected: &str,
    observation: Option<&str>,
) -> Result<bool> {
    if store.replacement_setup.holds(record) {
        return Ok(store.replacement_setup.step(record, phase).is_some_and(
            |step| match observation {
                Some(observation) => step.confirmed(attempt, effect, expected, observation),
                None => step.begun(attempt, effect, expected),
            },
        ));
    }
    if let Some(step) = crate::protected_sdp::capture::step(c, record, phase)? {
        return Ok(match observation {
            Some(observation) => step.confirmed(attempt, effect, expected, observation),
            None => step.begun(attempt, effect, expected),
        });
    }
    let expected = crate::protected_sdp::replacement::expected(
        c, record, phase, attempt, effect, expected, false,
    )?;
    crate::authority_facts::one(
        c,
        "SELECT /*rows of operation ?1*/ EXISTS(SELECT 1 FROM native_replacement_steps s JOIN current_native_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=?1 AND s.phase=?2 AND s.attempt_id=?3 AND s.effect_id=?4 AND s.started=1 AND e.provider='native-replacement-'||?2 AND e.correlation_key=e.id AND e.idempotency_mode='none' AND e.attempt=1 AND e.submission_generation=1 AND e.observation_json=?5 AND CASE WHEN ?6 IS NULL THEN e.state IN ('submitting','confirmed') ELSE e.state='confirmed' AND s.observation_json=?6 END)",
        params![record, phase, attempt, effect, expected, observation],
        |r| r.get(0),
    )
}

/// The switch-over writes the allocation, start and commit held in memory,
/// each as one confirmed effect and one observed step, in that order.
pub(crate) fn write_confirmed_setup(
    c: &Connection,
    record: &str,
    steps: &[(&'static str, setup_memory::Step)],
    purpose: crate::protected_sdp::parent::Purpose,
) -> Result<Option<crate::protected_sdp::parent::Pending>> {
    let mut objects = Vec::new();
    let mut captures = Vec::new();
    for (phase, step) in steps {
        let observation = step.observation.as_deref().ok_or_else(Error::forbidden)?;
        let (expected, object) = crate::protected_sdp::replacement::protected(
            c,
            record,
            phase,
            &step.attempt,
            &step.effect,
            &step.expected,
            true,
        )?;
        if let Some((object, lineage)) = object {
            captures.push(crate::protected_sdp::capture::Capture::prepare(
                lineage, phase, step, expected,
            )?);
            objects.push(object);
            continue;
        }
        c.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation,observation_json) VALUES(?1,?2,'native-replacement-'||?3,?1,'none','confirmed',1,1,?4)",params![step.effect,record,phase,expected]).map_err(|_|Error::storage())?;
        c.execute("INSERT INTO native_replacement_steps(operation_record_id,phase,attempt_id,effect_id,started,observation_json) VALUES(?1,?2,?3,?4,1,?5)",params![record,phase,step.attempt,step.effect,observation]).map_err(|_|Error::storage())?;
    }
    crate::protected_sdp::parent::Pending::with_capture(c, record, purpose, objects, captures)
}

/// What the switch-over must write: nothing when the setup is not held here
/// (its rows must already exist), else the confirmed allocation, start and
/// commit.
pub(crate) fn setup_for_switch_over(
    store: &Store,
    record: &str,
) -> Result<Vec<(&'static str, setup_memory::Step)>> {
    if !store.replacement_setup.holds(record) {
        return Ok(Vec::new());
    }
    store
        .replacement_setup
        .confirmed_setup(record)
        .ok_or_else(Error::forbidden)
}

/// Whether a commit was begun for `record`, in memory or in its rows.
pub(crate) fn commit_begun(store: &Store, c: &Connection, record: &str) -> Result<bool> {
    if store.replacement_setup.step(record, "commit").is_some() {
        return Ok(true);
    }
    crate::authority_facts::one(
        c,
        "SELECT /*rows of operation ?1*/ EXISTS(SELECT 1 FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='commit' AND started=1)",
        params![record],
        |r| r.get(0),
    )
}

impl Store {
    /// Confirm a setup step held in memory. A repeated confirmation changes
    /// nothing; a different one, or one for an ended replacement, is refused.
    pub(super) fn confirm_setup_step(
        &self,
        record: &str,
        phase: &'static str,
        attempt: &str,
        effect: &str,
        expected: &str,
        observation: &str,
    ) -> Result<()> {
        if !self.replacement_setup.holds(record) {
            // Written by the switch-over: the same confirmation only.
            let c = self.try_connection()?;
            return if setup_step(
                self,
                &c,
                record,
                phase,
                attempt,
                effect,
                expected,
                Some(observation),
            )? {
                Ok(())
            } else {
                Err(Error::forbidden())
            };
        }
        // The same confirmation again is a replay and changes nothing.
        if self
            .replacement_setup
            .step(record, phase)
            .is_some_and(|step| step.confirmed(attempt, effect, expected, observation))
        {
            return Ok(());
        }
        let c = self.try_connection()?;
        let open: bool = crate::authority_facts::one(
            &c,
            "SELECT /*rows of operation ?1*/ EXISTS(SELECT 1 FROM current_native_operations WHERE record_id=?1 AND state IN ('preparing','unknown') AND cancel_requested=0 AND tombstoned=0)",
            params![record],
            |r| r.get(0),
        )?;
        drop(c);
        if !open {
            return Err(Error::forbidden());
        }
        self.replacement_setup
            .confirm_media(record, phase, attempt, effect, expected, observation)
            .map(drop)
    }

    /// A setup step's result was lost. The replacement becomes unknown, which
    /// is a durable result; the step is never begun again.
    pub(super) fn record_setup_step_lost(
        &self,
        record: &str,
        phase: &'static str,
        attempt: &str,
        effect: &str,
        interval: Option<&Arc<crate::AuthorityGuardSet>>,
    ) -> Result<()> {
        let pending = self
            .replacement_setup
            .step(record, phase)
            .is_some_and(|step| {
                step.attempt == attempt
                    && step.effect == effect
                    && !step.unknown
                    && step.observation.is_none()
            });
        if !pending {
            return Ok(());
        }
        // Authorized once: reuse the interval the caller already holds when it
        // covers the operation, else take a short projection.
        if let Some(held) = interval {
            let mut c = self.try_connection()?;
            let needed = admission::mutation_row_scopes(&rows::unlisted(&c, record)?)?;
            if self.authority_covers(held, &needed) {
                c.bind_available_mutation_authority(self, held)?;
                return self
                    .record_setup_step_lost_in(&mut c, record, phase, attempt, effect, held);
            }
        }
        let (held, mut c) = self.try_replacement_metadata_projection(|c| {
            crate::AuthorityScope::merged(&admission::mutation_row_scopes(&rows::unlisted(
                c, record,
            )?)?)
        })?;
        self.record_setup_step_lost_in(&mut c, record, phase, attempt, effect, &held)
    }
    /// The same on a connection the caller holds, bound to authority covering
    /// the operation's rows.
    pub(crate) fn record_setup_step_lost_in(
        &self,
        c: &mut crate::installation_ownership::ConnectionGuard<'_>,
        record: &str,
        phase: &'static str,
        attempt: &str,
        effect: &str,
        held: &Arc<crate::AuthorityGuardSet>,
    ) -> Result<()> {
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        admission::require_row(self, held, &rows::unlisted(&tx, record)?)?;
        crate::operations::update_operation(
            &tx,
            crate::operations::Prior::state(OperationState::Preparing),
            "UPDATE operations SET state='unknown' WHERE record_id=?1 AND state='preparing'",
            [record],
        )?;
        workers::invalidate(&tx, record)?;
        native_handoffs::touch(&tx, record, self)?;
        tx.commit().map_err(|_| Error::storage())?;
        self.replacement_setup
            .mark_unknown(record, phase, attempt, effect);
        Ok(())
    }
}
