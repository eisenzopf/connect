//! An observed Session end is never a Connection or a replacement grant.
//! Its operation key selects one receipt. Access is checked against the
//! frozen issuer and current actor at every response.
use super::durable;
use crate::session_runtime::{durable_sink::OperationKey, replace_submit::Caller};
use connect_protocol::{
    transitions::{OperationRecord, OperationState as State},
    Error, Outcome, Result,
};
use connect_store::{PeerOperationClaim, RuntimeEndRecord};

pub(crate) struct Observation {
    pub(crate) scope: RuntimeEndRecord,
    pub(super) record: OperationRecord,
}

impl Observation {
    pub(crate) fn stored(
        key: &OperationKey,
        record: String,
        row: &durable::OperationRecord,
        ids: &durable::IdCodec,
    ) -> Result<Box<Self>> {
        let effects = crate::session_runtime::effect_entry::entries(ids, &record, row)
            .map_err(|_| Error::storage())?;
        let (source, issuer) = super::source(row).map_err(|_| Error::storage())?;
        if row.owner.tenant().get() != key.keys.tenant
            || row.owner.get() != key.keys.principal
            || issuer.initiator_identity != key.owner
            || row.operation_id != key.operation.as_bytes()
            || issuer.actor_epoch == 0
            || row.accepted_revision == 0
            || row.revision < row.accepted_revision
        {
            return Err(Error::forbidden());
        }
        let scope = RuntimeEndRecord {
            operation: key.operation.clone(),
            record,
            owner: key.owner.clone(),
            tenant: key.tenant.clone(),
            keys: (key.keys.tenant, key.keys.principal),
            conversation: source.conversation_id.clone(),
            session: source.session_id.clone(),
            participant: issuer.actor_participant_id.clone(),
            epoch: issuer.actor_epoch,
            digest: row.digest,
            accepted_revision: row.accepted_revision,
        };
        use durable::Status as S;
        let (state, result) = match row.status().map_err(|_| Error::storage())? {
            S::Accepted => (State::Accepted, None),
            S::Committing => (State::Committing, None),
            S::Unknown => (State::Unknown, None),
            S::Cancelled => (State::Cancelled, None),
            S::Failed(_) | S::Expired | S::Interrupted => (State::Failed, None),
            S::Succeeded => {
                let raw = row.outcome.as_deref().ok_or_else(Error::storage)?;
                let outcome: Outcome = serde_json::from_slice(raw).map_err(|_| Error::storage())?;
                let Outcome::SessionControl(body) = &outcome else {
                    return Err(Error::storage());
                };
                if body.action != "session.end"
                    || body.operation_id != scope.operation
                    || body.session.conversation_id != scope.conversation
                    || body.session.id != scope.session
                    || body.session.state != "ended"
                    || body.session.ended_reason.is_none()
                    || source.expected_revision.and_then(|r| r.checked_add(1))
                        != Some(body.session.topology_revision)
                    || body.codec_reconciliation.is_some()
                {
                    return Err(Error::storage());
                }
                (
                    State::Completed,
                    Some(serde_json::to_value(outcome).map_err(|_| Error::storage())?),
                )
            }
        };
        let record = OperationRecord {
            operation_id: scope.operation.clone(),
            record_id: scope.record.clone(),
            command_type: "session.end".into(),
            conversation_id: Some(scope.conversation.clone()),
            session_id: Some(scope.session.clone()),
            connection_id: None,
            expected_revision: source.expected_revision,
            subscription_record_id: None,
            state,
            revision: row.revision,
            expires_at: row.expires_at.map(|ms| ms / 1000),
            created_at: row.accepted_at / 1000,
            updated_at: row.updated_at / 1000,
            cancel_requested: false,
            result,
            problem: row.code.map(
                |c| serde_json::json!({"code":crate::session_runtime::offer_journal::failure(c)}),
            ),
            effects,
            causal_event_ids: vec![format!("rt-{}-{}-0", scope.record, row.accepted_revision)],
            custody: None,
            events_omitted: 0,
        };
        Ok(Box::new(Self { scope, record }))
    }

    pub(crate) fn respond(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        permitted: &str,
    ) -> Result<OperationRecord> {
        self.scope.operation(claim)?;
        if !caller.may_read_operation
            || caller.identity != self.scope.owner
            || caller.tenant != self.scope.tenant
            || caller.keys.map(|k| (k.tenant, k.principal)) != Some(self.scope.keys)
            || caller
                .expires_at
                .is_none_or(|t| t <= chrono::Utc::now().timestamp())
            || permitted != self.scope.record
        {
            return Err(Error::forbidden());
        }
        Ok(self.record.clone())
    }
}
