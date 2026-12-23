//! A cancellation owns one logical name. A dispatched effect can only
//! become uncertain until the original worker attributes an observation.
use super::*;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::transitions) struct Decision {
    pub id: String,
    pub operation: String,
    pub digest: String,
    pub intent: String,
}
impl Decision {
    pub(super) fn apply(&self, cmd: &mut Command, mutation: &Mutation) -> Result<rows::Saved> {
        let wire: Value = serde_json::from_str(&self.intent).map_err(err)?;
        if wire["action"] != "cancel"
            || wire["target_operation_id"] != cmd.base.operation
            || digest(&wire)?.0 != self.digest
            || self.operation == cmd.base.operation
            || self.id == cmd.record.record_id
        {
            return Err(conflict());
        }
        let disposition = if cmd.record.state.terminal() {
            "already_terminal"
        } else {
            cmd.record.cancel_requested = true;
            if let Some(effect) = cmd.record.effects.first_mut() {
                if !matches!(effect.state, EffectState::Submitting | EffectState::Unknown) {
                    return Err(conflict());
                }
                effect.state = EffectState::Unknown;
                cmd.record.state = OperationState::Unknown;
                "reconciliation_required"
            } else {
                cmd.record.state = OperationState::Cancelled;
                if matches!(cmd.base.source, Source::Offer { .. }) {
                    if mutation.media.as_ref().is_none_or(|m| m.state != "retired") {
                        return Err(conflict());
                    }
                    cmd.retired = true;
                }
                "cancelled_before_commit"
            }
        };
        let mut row = cmd.saved(false);
        row.ledger = false;
        row.native = false;
        row.native_stream = false;
        row.native_decision = true;
        row.digest = self.digest.clone();
        row.intent = Some(self.intent.clone());
        row.generation = 0;
        row.worker = None;
        row.runtime = None;
        row.lease_until = None;
        row.record = OperationRecord {
            operation_id: self.operation.clone(),
            record_id: self.id.clone(),
            command_type: "operation.cancel".into(),
            conversation_id: cmd.record.conversation_id.clone(),
            session_id: cmd.record.session_id.clone(),
            connection_id: cmd.record.connection_id.clone(),
            expected_revision: None,
            subscription_record_id: None,
            state: OperationState::Completed,
            revision: 0,
            expires_at: None,
            created_at: mutation.at,
            updated_at: mutation.at,
            cancel_requested: false,
            result: Some(
                serde_json::json!({"target_operation_id":cmd.base.operation,"state_at_decision":cmd.record.state,
                "disposition":disposition,"evidence_id":null}),
            ),
            problem: None,
            effects: vec![],
            causal_event_ids: vec![mutation.event()],
            custody: None,
            events_omitted: 0,
        };
        Ok(row)
    }
}
