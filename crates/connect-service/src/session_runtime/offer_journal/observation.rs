//! Operation reads share the original owner namespace with replacement.
//! This module only projects the exact record the Store just authorized.
use super::{durable, source, Arc};
use crate::session_runtime::{durable_sink::OperationKey, replace::decisions::Signal};
use connect_protocol::{
    transitions::{OperationAction, OperationRecord, OperationState},
    Error, Result,
};
use connect_store::{PeerOperationClaim, RuntimeOffer};
use std::sync::Weak;

pub(crate) struct Observation {
    pub(crate) scope: RuntimeOffer,
    pub(super) status: Status,
}

pub(super) enum Status {
    Retired,
    Live(Arc<super::live::Active>),
    Stored(Box<OperationRecord>, Weak<durable::Durable>),
}

/// The caller may have waited for authority after classifying the original.
/// A committed purge vetoes even a retained response. An uncertain commit
/// or a lost installation cannot turn the old observation into authority.
pub(super) fn require_retained(
    scope: &RuntimeOffer,
    writer: &Weak<durable::Durable>,
) -> Result<()> {
    let writer = writer.upgrade().ok_or_else(Error::storage)?;
    let (tenant, principal) = scope.durable_keys;
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal);
    if let Some(original) = writer
        .expired_device(owner, scope.operation.as_bytes())
        .map_err(|_| Error::storage())?
    {
        if writer.ids().encode(original.op) != scope.record {
            return Err(Error::forbidden());
        }
        return Err(Error::new("gone", "The original operation result expired"));
    }
    Ok(())
}

pub(in crate::session_runtime) fn failure(code: durable::FailureCode) -> &'static str {
    durable::device_ledger::failure(code)
}

impl Observation {
    pub(crate) fn retired(
        key: &OperationKey,
        record: String,
        witness: &durable::device_ledger::Expired,
    ) -> Result<Self> {
        let original = &witness.source;
        let actor =
            super::control::issuer(original, witness.command).ok_or_else(Error::forbidden)?;
        if actor.initiator_identity != key.owner
            || witness.accepted_revision == 0
            || record.is_empty()
        {
            return Err(Error::forbidden());
        }
        Ok(Self {
            scope: RuntimeOffer {
                observed_generation: None,
                command: super::control::kind(witness.command, witness.digest)
                    .map_err(|_| Error::forbidden())?,
                tenant: key.tenant.clone(),
                owner: key.owner.clone(),
                durable_keys: (key.keys.tenant, key.keys.principal),
                record,
                operation: key.operation.clone(),
                conversation: original.conversation_id.clone(),
                session: original.session_id.clone(),
                source: original.connection_id.clone().ok_or_else(Error::storage)?,
                participant: actor.actor_participant_id.clone(),
                epoch: actor.actor_epoch,
                accepted_revision: witness.accepted_revision,
                audience: None,
            },
            status: Status::Retired,
        })
    }

    pub(crate) fn is_retired(&self) -> bool {
        matches!(self.status, Status::Retired)
    }

    pub(crate) fn stored(
        key: &OperationKey,
        record_id: String,
        record: durable::OperationRecord,
        writer: &Arc<durable::Durable>,
    ) -> Result<Self> {
        Self::projected(key, record_id, record, None, writer)
    }

    pub(super) fn projected(
        key: &OperationKey,
        record_id: String,
        record: durable::OperationRecord,
        generation: Option<u64>,
        writer: &Arc<durable::Durable>,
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
                Some(writer.ids().encode(parent))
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
        let effects =
            crate::session_runtime::effect_entry::entries(writer.ids(), &record_id, &record)
                .map_err(|_| Error::storage())?;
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
            effects,
            causal_event_ids: vec![format!(
                "rt-{}-{}-0",
                scope.record, record.accepted_revision
            )],
            custody: None,
            events_omitted: 0,
        };
        Ok(Self {
            scope,
            status: Status::Stored(Box::new(projection), Arc::downgrade(writer)),
        })
    }

    pub(crate) fn respond(&self, claim: &PeerOperationClaim) -> Result<OperationRecord> {
        self.scope.operation(claim)?;
        if !matches!(claim.action, OperationAction::Get { .. }) {
            return Err(Error::forbidden());
        }
        match &self.status {
            Status::Retired => Err(Error::new("gone", "The original operation result expired")),
            Status::Live(original) => original.respond(claim, false),
            Status::Stored(record, writer) => {
                require_retained(&self.scope, writer)?;
                Ok((**record).clone())
            }
        }
    }

    pub(crate) fn prepare_cancel(
        &self,
        claim: &PeerOperationClaim,
    ) -> Result<(OperationRecord, Signal)> {
        self.scope.operation(claim)?;
        if !matches!(claim.action, OperationAction::Cancel { .. }) {
            return Err(Error::forbidden());
        }
        let (record, signal) = match &self.status {
            Status::Retired => {
                return Err(Error::new("gone", "The original operation result expired"))
            }
            Status::Live(active) => {
                let record = active.respond(claim, false)?;
                let original = active.clone();
                let check = active.clone();
                let (state, revision) = (record.state, record.revision);
                let claim = claim.clone();
                // The withdrawal is best effort. A newer irreversible
                // boundary cannot be undone by a delayed request.
                (
                    record,
                    Signal::watching(
                        move || check.still_observed(state, revision),
                        move || {
                            let _ = original.respond(&claim, true);
                        },
                    ),
                )
            }
            Status::Stored(record, writer) => {
                require_retained(&self.scope, writer)?;
                ((**record).clone(), Signal::settled())
            }
        };
        let control = self.scope.command != connect_store::RuntimeConnectionCommand::Offer;
        if !record.state.terminal()
            && !(control && record.state == OperationState::Unknown)
            && !record.cancel_requested
        {
            return Err(Error::new(
                "authority-busy",
                "Original offer is not available for cancellation",
            ));
        }
        Ok((record, signal))
    }
}
