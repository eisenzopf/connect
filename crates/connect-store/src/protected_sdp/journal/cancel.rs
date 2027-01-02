//! Cancellation records a decision and fences new IO. Once issued, the
//! original physical action stays uncertain until its attributed result.
use super::*;
use connect_protocol::transitions::OperationAction;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    pub(super) original: i64,
    pub(super) operation: String,
    pub(super) record: String,
    pub(super) at: i64,
    before: OperationState,
}

impl Decision {
    pub(super) fn record(&self, s: &Source) -> OperationRecord {
        let b = &s.binding;
        OperationRecord {
            operation_id: self.operation.clone(),
            record_id: self.record.clone(),
            command_type: "operation.cancel".into(),
            conversation_id: Some(b.conversation.clone()),
            session_id: Some(b.session.clone()),
            connection_id: None,
            expected_revision: None,
            subscription_record_id: None,
            state: OperationState::Completed,
            revision: 1,
            expires_at: None,
            created_at: self.at,
            updated_at: self.at,
            cancel_requested: false,
            result: Some(
                json!({"target_operation_id":b.operation,"state_at_decision":self.before.as_str(),
                "disposition":if self.before==OperationState::Accepted {"cancelled_before_commit"} else {"reconciliation_required"},
                "evidence_id":null}),
            ),
            problem: None,
            effects: vec![],
            causal_event_ids: vec![],
            custody: None,
            events_omitted: 0,
        }
    }
    pub(super) fn apply(&self, state: &mut State) -> Result<()> {
        if state.cancelled || state.status.terminal() || state.status != self.before {
            return Err(conflict());
        }
        state.cancelled = true;
        state.revision += 1;
        state.updated = self.at;
        state.status = if state.attempt_seq.is_none() {
            OperationState::Cancelled
        } else {
            OperationState::Unknown
        };
        Ok(())
    }
}

impl Receipt {
    pub(super) fn cancel(
        self: &Arc<Self>,
        store: &Store,
        action: &OperationAction,
        membership: crate::runtime_membership::Generation,
        expires: i64,
    ) -> Result<OperationRecord> {
        let OperationAction::Cancel {
            operation_id,
            target_operation_id,
            reason,
        } = action
        else {
            return Err(conflict());
        };
        let b = &self.source.binding;
        if operation_id == target_operation_id
            || target_operation_id != &b.operation
            || reason
                .as_ref()
                .is_some_and(|s| s.len() > 512 || s.chars().any(char::is_control))
        {
            return Err(Error::forbidden());
        }
        connect_protocol::transitions::id(operation_id)?;
        let vault = store.ice_vault()?;
        let tag = hmac::sign(
            &vault.refs,
            &serde_jcs::to_vec(&("ice-cancel-v1", &b.tenant, &b.owner, self.original, action))
                .map_err(io)?,
        );
        let digest: [u8; 32] = tag.as_ref().try_into().map_err(io)?;
        let key = (b.owner.clone(), operation_id.clone());
        let mut state = self.lock()?;
        if let Some((receipt, decision, hash)) = vault.ice.0.lock().map_err(io)?.decisions.get(&key)
        {
            if *hash != digest || !Arc::ptr_eq(self, receipt) {
                return Err(conflict());
            }
            return Ok(decision.record(&self.source));
        }
        if self.source.runtime != store.runtime_epoch() || state.blocked {
            return Err(conflict());
        }
        let d = Decision {
            original: self.original,
            operation: operation_id.clone(),
            record: format!("opr_{}", uuid::Uuid::new_v4()),
            before: state.status,
            at: crate::now(),
        };
        let mut next = state.clone();
        d.apply(&mut next)?;
        let phase = Phase::Immediate {
            mutation_id: operation_id.clone(),
            digest,
        };
        self.address.append(
            store,
            &vault,
            b,
            next.revision,
            d.at,
            phase,
            &Change::Cancel(d.clone()),
            None,
            move || membership.current() && crate::now() < expires,
        )?;
        let mut maps = vault.ice.0.lock().map_err(io)?;
        if next.status.terminal() {
            maps.finish(self, next.status)?;
        } else {
            self.lifetime.lose_ice(&b.record);
        }
        maps.names.insert(d.operation.clone());
        maps.decisions
            .insert(key, (self.clone(), d.clone(), digest));
        *state = next;
        drop(maps);
        drop(state);
        store.announce_runtime_operation(
            &b.owner,
            &d.operation,
            &d.record,
            OperationState::Completed.as_str(),
            1,
            false,
        );
        Ok(d.record(&self.source))
    }
}
