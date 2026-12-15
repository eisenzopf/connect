//! Persist the observed catalog once. The public record name is derived at
//! projection, so neither the incoming command nor the adapter chooses it.
use super::*;
use connect_protocol::native_capabilities::Advertisement;

impl Open {
    pub(crate) fn advertised(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        payload: &Value,
    ) -> Result<Pending<durable::OperationRecord>> {
        let observed = Advertisement::observed(
            plan.origin().connection_id(),
            plan.origin().generation(),
            plan.stream_revision(),
            payload,
        )?;
        plan.require_advertisement(&observed)?;
        self.control_result(journal, plan, Applied::Catalog(&observed))
    }

    pub(crate) fn advertisement_conflict(
        &self,
        journal: Arc<dyn JournalWriter>,
    ) -> Result<Pending<durable::OperationRecord>> {
        if self.request.command().ok() != Some(Command::CapabilityAdvertise)
            || !self.attempt.acknowledged()
        {
            return Err(Error::forbidden());
        }
        Ok(self.completion(journal, Answer::Failed(durable::FailureCode::Conflict)))
    }
}

pub(super) fn details(
    bytes: &[u8],
    source: &durable::OperationSource,
    generation: Option<u64>,
) -> Result<Value> {
    let observed: Advertisement = serde_json::from_slice(bytes).map_err(|_| Error::storage())?;
    observed.validate().map_err(|_| Error::storage())?;
    let actor = source
        .control(Command::CapabilityAdvertise)
        .ok_or_else(Error::storage)?;
    if source.connection_id.as_deref() != Some(observed.connection_id.as_str())
        || generation.is_some_and(|g| g != observed.connection_generation)
        || source.expected_revision != Some(observed.stream_revision)
        || actor.actor_participant_id != observed.by_participant
    {
        return Err(Error::storage());
    }
    serde_json::to_value(observed).map_err(|_| Error::storage())
}
