//! A stale physical candidate may be observed after Reserve but before Begin.
//! Only the exact known-unsent effect can be settled from that observation.
use super::*;

impl Store {
    /// Record a definite refusal if this reserved native candidate's physical
    /// generation has retired. A live candidate, a cancelled original, or any
    /// possible physical submission retains its existing recovery path.
    pub fn refuse_retired_native_handoff_candidate(
        &self,
        lease: &NativeHandoffLease,
    ) -> Result<bool> {
        let Some(reservation) = lease.session_owner_reservation() else {
            return Ok(false);
        };
        let origin = &lease.selection.origin;
        if !origin.owner_current(self)? || reservation.was_published() {
            return Ok(false);
        }
        // The Session owner holds the connections it admitted, and no table or
        // view lists them. Ask the exact connection reserved with this
        // original: a later or earlier device proves nothing about it.
        let ended = match lease.selection.reserved_candidate_ended() {
            Some(false) => return Ok(false),
            owned => owned.is_some(),
        };
        let actor = origin.owner_actor.as_ref().ok_or_else(Error::forbidden)?;
        let scopes = admission::scopes(&actor.identity_id, Some(&origin.request.conversation_id))?;
        let held = self.acquire_authority(
            &scopes,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        // Bind the immutable offer, original admission generation and exact
        // attempt in the same transaction as the refusal. No current route or
        // revoked decision permission can turn this custody proof into media IO.
        let exact: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1
             FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id
             JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
             WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.effect_id=?3 AND n.runtime_epoch=?4
               AND n.plan_digest=?5 AND n.original_digest=?6 AND n.credential_id=?7 AND n.started=0 AND n.applied_json IS NULL
               AND (?11=1 OR EXISTS(SELECT 1 FROM current_native_lifetimes l
                 JOIN handoff_connections p ON p.operation_record_id=o.record_id AND p.connection_id=l.connection_id AND p.generation=l.generation
                 WHERE l.operation_record_id=json_extract(o.intent_json,'$.payload_extensions.policy_ref')
                   AND l.connection_id=json_extract(o.intent_json,'$.intent.candidate_connid')
                   AND l.runtime_epoch=n.runtime_epoch AND l.retired=1))
               AND e.provider='native-handoff' AND e.correlation_key=o.record_id AND e.idempotency_mode='none'
               AND e.state='prepared' AND e.attempt=0 AND e.submission_generation=0 AND e.observation_json IS NULL AND e.provider_ref IS NULL
               AND n.operation_state='preparing' AND o.command_type='session.handoff' AND o.ledger_version=1
               AND o.digest=n.original_digest AND n.lease_owner=n.attempt_id AND n.worker_runtime=?8
               AND n.lease_expires_at=?9 AND n.lease_expires_at>?10 AND o.expires_at>?10
               AND o.cancel_requested=0 AND o.tombstoned=0)",
            params![origin.record,lease.attempt,lease.effect,origin.runtime,lease.hash,origin.digest,
                origin.credential,self.transition_runtime,lease.expires_at,crate::now(),ended],
            |r|r.get(0),
        ).map_err(|_|Error::storage())?;
        if !exact {
            return Ok(false);
        }
        let row = rows::by_record(&tx, &origin.record)?;
        row.require_handoff_model()?;
        if row.record.effects.len() != 1 {
            return Err(conflict());
        }
        admission::require_row(self, &held, &row)?;
        if native_control::admission(&tx, &row.record.record_id)?.is_some() {
            let pending = native_control::settle(
                self,
                &tx,
                &row,
                Some(serde_json::json!({"source":"native-handoff","code":"forbidden"})),
                None,
            )?;
            pending.commit(self, tx, || Ok(()))?;
            return Ok(true);
        }
        tx.execute(
            "UPDATE operations SET problem_json=?2 WHERE record_id=?1",
            params![
                origin.record,
                serde_json::json!({"source":"native-handoff","code":"forbidden"}).to_string()
            ],
        )
        .map_err(|_| Error::storage())?;
        apply_recovery(&tx, &row, self, false)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(true)
    }
}
