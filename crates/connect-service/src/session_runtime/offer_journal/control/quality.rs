//! Persist only the exact output of the authorized local adapter setter.
use super::*;
use connect_protocol::native_streams::QualityObservation;

pub(super) fn details(
    bytes: &[u8],
    connection: &str,
    generation: Option<u64>,
    expected_revision: Option<u64>,
) -> Result<Value> {
    let observed: QualityObservation =
        serde_json::from_slice(bytes).map_err(|_| Error::storage())?;
    observed.validate().map_err(|_| Error::storage())?;
    if observed.connection_id != connection
        || generation.is_some_and(|issued| observed.connection_generation != issued)
        || Some(observed.stream_revision) != expected_revision
    {
        return Err(Error::storage());
    }
    serde_json::to_value(observed).map_err(|_| Error::storage())
}

impl Open {
    pub(crate) fn quality_conflict(
        &self,
        journal: Arc<dyn JournalWriter>,
    ) -> Result<Pending<durable::OperationRecord>> {
        if self.request.command().ok() != Some(Command::ConnectionUpdate)
            || !self.attempt.acknowledged()
        {
            return Err(Error::forbidden());
        }
        Ok(self.completion(journal, Answer::Failed(durable::FailureCode::Conflict)))
    }

    pub(crate) fn quality(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        interval_ms: u64,
    ) -> Result<Pending<durable::OperationRecord>> {
        if plan.intent().quality_interval_ms() != Some(interval_ms)
            || plan.intent().expected_revision != Some(plan.stream_revision())
        {
            return Err(Error::forbidden());
        }
        let observed = QualityObservation {
            connection_id: plan.origin().connection_id().into(),
            connection_generation: plan.origin().generation(),
            stream_revision: plan.stream_revision(),
            resources_changed: false,
            quality_interval_ms: interval_ms,
        };
        observed.validate()?;
        self.control_result(journal, plan, &observed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cold_quality_receipt_must_match_its_physical_generation_and_revision() {
        let mut observation = QualityObservation {
            connection_id: "current".into(),
            connection_generation: 2,
            stream_revision: 7,
            resources_changed: false,
            quality_interval_ms: 900,
        };
        let bytes = serde_json::to_vec(&observation).unwrap();
        let valid = details(&bytes, "current", Some(2), Some(7)).unwrap();
        assert_eq!(valid["quality_interval_ms"], 900);
        assert!(details(&bytes, "prior", Some(2), Some(7)).is_err());
        assert!(details(&bytes, "current", Some(1), Some(7)).is_err());
        assert!(details(&bytes, "current", Some(2), Some(8)).is_err());
        observation.resources_changed = true;
        assert!(details(
            &serde_json::to_vec(&observation).unwrap(),
            "current",
            Some(2),
            Some(7)
        )
        .is_err());
        observation.resources_changed = false;
        observation.quality_interval_ms = 60_001;
        assert!(details(
            &serde_json::to_vec(&observation).unwrap(),
            "current",
            Some(2),
            Some(7)
        )
        .is_err());
    }
}
