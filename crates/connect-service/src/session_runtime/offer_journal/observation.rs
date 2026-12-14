//! Operation reads share the original owner namespace with replacement.
//! This module only projects the exact record the Store just authorized.
use super::{durable, source, Arc};
use crate::session_runtime::durable_sink::OperationKey;
use connect_protocol::{
    transitions::{OperationAction, OperationRecord, OperationState},
    Error, Result,
};
use connect_store::{PeerOperationClaim, RuntimeOffer};

pub(crate) struct Observation {
    pub(crate) scope: RuntimeOffer,
    pub(super) status: Status,
}

pub(super) enum Status {
    Live(Arc<super::live::Active>),
    Stored(Box<OperationRecord>),
}

pub(in crate::session_runtime) fn failure(code: durable::FailureCode) -> &'static str {
    use durable::FailureCode as C;
    match code {
        C::Interrupted => "interrupted",
        C::Expired => "expired",
        C::Forbidden => "forbidden",
        C::Refused => "refused",
        C::Conflict => "conflict",
        C::Invalid => "invalid-request",
        C::Unavailable => "unavailable",
        C::ProviderFailed => "provider-failed",
        C::Timeout => "timeout",
        C::SelectionNotFound => "not-found",
        C::SelectionIncompatible => "incompatible-capabilities",
    }
}

impl Observation {
    pub(crate) fn stored(
        key: &OperationKey,
        record_id: String,
        record: durable::OperationRecord,
    ) -> Result<Self> {
        Self::projected(key, record_id, record, None, None)
    }

    pub(super) fn projected(
        key: &OperationKey,
        record_id: String,
        record: durable::OperationRecord,
        generation: Option<u64>,
        ids: Option<&durable::IdCodec>,
    ) -> Result<Self> {
        use durable::Status as S;
        use OperationState as P;
        let (original, actor) = source(&record).map_err(|_| Error::storage())?;
        if record.owner.tenant().get() != key.keys.tenant
            || record.owner.get() != key.keys.principal
            || actor.initiator_identity != key.owner
            || record.operation_id != key.operation.as_bytes()
            || record_id.is_empty()
            || record.accepted_revision == 0
            || record.revision < record.accepted_revision
            || record.journal.is_none_or(|k| k <= 0)
            || (record.state != durable::OperationState::Succeeded && record.outcome.is_some())
        {
            return Err(Error::forbidden());
        }
        // Recovery uses the same installation codec as the original writer.
        // Never derive the parent from the current selector, which may have changed.
        let subscription_record_id = match (record.command, original.subscription()) {
            (durable::Command::StreamReconcile, Some(parent)) if parent.get() < record.op.get() => {
                Some(ids.ok_or_else(Error::storage)?.encode(parent))
            }
            (durable::Command::StreamReconcile, _) | (_, Some(_)) => return Err(Error::storage()),
            _ => None,
        };
        let mut scope = RuntimeOffer {
            observed_generation: None,
            command: super::control::kind(record.command, record.digest)
                .map_err(|_| Error::forbidden())?,
            tenant: key.tenant.clone(),
            owner: key.owner.clone(),
            durable_keys: (key.keys.tenant, key.keys.principal),
            record: record_id.clone(),
            operation: key.operation.clone(),
            conversation: original.conversation_id.clone(),
            session: original.session_id.clone(),
            source: original.connection_id.clone().ok_or_else(Error::storage)?,
            participant: actor.actor_participant_id.clone(),
            epoch: actor.actor_epoch,
            accepted_revision: record.accepted_revision,
            audience: None,
        };
        let (state, result) = match record.status().map_err(|_| Error::storage())? {
            S::Accepted => (P::Accepted, None),
            S::Committing => (P::Committing, None),
            S::Succeeded => {
                let mut details = super::control::details(&record, original, generation)?;
                if record.command == durable::Command::CapabilityAdvertise {
                    details["advertisement_record_id"] =
                        serde_json::Value::String(record_id.clone());
                }
                if let Some(id) = &subscription_record_id {
                    details["server_reconciliation"] = true.into();
                    details["subscription_record_id"] = id.clone().into();
                }
                (P::Completed, Some(details))
            }
            S::Cancelled => (P::Cancelled, None),
            S::Failed(_) | S::Expired | S::Interrupted => (P::Failed, None),
            S::Unknown => (P::Unknown, None),
        };
        scope.observed_generation = result.as_ref().and_then(|details| {
            details["connection_generation"].as_u64().or_else(|| {
                (record.command == durable::Command::ConnectionUpdate)
                    .then(|| details["codec_bindings"][0]["connection_generation"].as_u64())
                    .flatten()
            })
        });
        let projection = OperationRecord {
            operation_id: key.operation.clone(),
            record_id,
            command_type: scope.command.name().into(),
            conversation_id: Some(scope.conversation.clone()),
            session_id: Some(scope.session.clone()),
            connection_id: Some(scope.source.clone()),
            expected_revision: original.expected_revision,
            subscription_record_id,
            state,
            revision: record.revision,
            created_at: record.accepted_at / 1000,
            updated_at: record.updated_at / 1000,
            expires_at: record.expires_at.map(|ms| ms / 1000),
            cancel_requested: false,
            result,
            problem: record
                .code
                .map(|code| serde_json::json!({"code":failure(code)})),
            effects: Vec::new(),
            causal_event_ids: vec![format!(
                "rt-{}-{}-0",
                scope.record, record.accepted_revision
            )],
            events_omitted: 0,
        };
        Ok(Self {
            scope,
            status: Status::Stored(Box::new(projection)),
        })
    }

    pub(crate) fn respond(&self, claim: &PeerOperationClaim) -> Result<OperationRecord> {
        self.scope.operation(claim)?;
        let Self { status, .. } = self;
        let record = match status {
            Status::Live(original) => original.respond(claim)?,
            Status::Stored(record) => (**record).clone(),
        };
        if let OperationAction::Cancel { operation_id, .. } = &claim.action {
            let control = self.scope.command != connect_store::RuntimeConnectionCommand::Offer;
            let disposition = if record.state.terminal() {
                "already_terminal"
            } else if control && record.state == OperationState::Unknown {
                // The attempted action cannot be cancelled or sent again.
                // Leave the same reconciliation hold and outcome intact.
                "reconciliation_required"
            } else if record.cancel_requested {
                "cancel_requested"
            } else {
                return Err(Error::new(
                    "authority-busy",
                    "Original offer is not available for cancellation",
                ));
            };
            let mut reply = crate::session_runtime::replace_submit::cancel_reply(
                operation_id,
                &record,
                chrono::Utc::now().timestamp(),
            );
            reply.result = Some(if control {
                serde_json::json!({
                    "disposition":disposition,
                    "target_operation_id":record.operation_id,
                    "state_at_decision":record.state,
                })
            } else {
                serde_json::json!({"disposition":disposition})
            });
            return Ok(reply);
        }
        Ok(record)
    }
}
