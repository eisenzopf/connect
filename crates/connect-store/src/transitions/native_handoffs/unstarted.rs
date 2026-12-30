//! An ordinary handoff was reserved, but its only worker returned before Begin.
//! Neither expiry nor the absence of a reply establishes that fact.
use super::*;

impl Store {
    /// The caller must have joined the sole worker with a definite pre-Begin
    /// refusal. A retry reports only this same original. A Session reservation
    /// or a linked consultation has its own disposition and cannot use this path.
    pub fn refuse_unstarted_native_handoff(&self, lease: &NativeHandoffLease) -> Result<bool> {
        let origin = &lease.selection.origin;
        if lease.session_owner.is_some()
            || origin.session_incarnation.is_some()
            || origin
                .request
                .payload_extensions
                .contains_key("consultation_record_id")
            || !origin.owner_current(self)?
            || !origin.movement.current()
            || lease.expires_at <= crate::now()
        {
            return Ok(false);
        }
        // The original fixes its issuer and Conversation. Discover just these
        // writer scopes from the installed ledger. Multi-party moves need not
        // have prepared scene scopes, and settlement grants no scene access.
        let scopes = {
            let c = self.connection()?;
            let Some(row) = native_control::row(&c, &origin.record, false)? else {
                return Ok(false);
            };
            admission::mutation_row_scopes(&row)?
        };
        let held = self.acquire_authority(
            &scopes,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let Some(admitted) = native_control::admission(&tx, &origin.record)? else {
            return Ok(false);
        };
        let Some((binding, false, None)) = attempts::physical(&tx, &origin.record)? else {
            // A submitted attempt, even one without an observation, retains
            // the original reporter and its uncertainty rules.
            return Ok(false);
        };
        if admitted.model.is_some()
            || admitted.runtime != origin.runtime
            || admitted.expires != origin.request.expires_at
            || binding.worker != self.transition_runtime
            || binding.runtime != origin.runtime
            || binding.credential != origin.credential
            || binding.attempt != lease.attempt
            || binding.effect != lease.effect
            || binding.until != lease.expires_at
            || binding.plan != lease.plan
            || binding.selection != lease.selection_json
            || binding.hash != lease.hash
            || binding.attempt != origin.attempt_id(&binding.effect)?
        {
            return Ok(false);
        }
        let row = rows::unlisted(&tx, &origin.record)?;
        row.require_handoff_model()?;
        if !row.native_handoff
            || row.record.state != OperationState::Preparing
            || row.record.cancel_requested
            || row.tombstoned
            || row.generation != 1
            || row.worker.as_ref() != Some(&binding.attempt)
            || row.lease_until != Some(binding.until)
            || row.runtime.as_ref() != Some(&binding.worker)
            || row.tenant != origin.tenant()
            || row.digest != origin.digest
            || rows::request(&row)? != origin.request
        {
            return Ok(false);
        }
        // Like preflight refusal, recording absence needs the caller's current
        // grant and original audience, not permission to execute the lost plan.
        let actor = actor_from_connection(&tx, &origin.credential)?;
        actor.require("session.handoff")?;
        authority::read(&tx, &actor, &row)?;
        if !self.authority_covers(&held, &admission::mutation_row_scopes(&row)?) {
            return Err(admission::authority_changed());
        }
        let cutoff = binding.until.min(admitted.expires).min(actor.expires_at);
        let problem = serde_json::json!({"source":"native-handoff","code":"conflict"});
        native_control::settle(self, &tx, &row, Some(problem), None)?.commit(self, tx, || {
            handoff_control::current(cutoff, None, Some(&origin.movement))
        })?;
        Ok(true)
    }
}
