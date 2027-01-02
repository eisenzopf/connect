//! Persist only the exact output of the authorized local adapter setter.
use super::*;
use crate::session_runtime::offer_journal::attempt::Attempt;
use connect_protocol::native_streams::CodecObservation;
use connect_protocol::{native_gates::GateObservation, native_streams::QualityObservation};

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum Observed {
    Quality(QualityObservation),
    Gates(GateObservation),
    Codecs(CodecObservation),
}

pub(super) fn details(
    bytes: &[u8],
    connection: &str,
    generation: Option<u64>,
    expected_revision: Option<u64>,
) -> Result<Value> {
    let captured: Observed = serde_json::from_slice(bytes).map_err(|_| Error::storage())?;
    let observed = match captured {
        Observed::Codecs(codecs) => {
            codecs
                .validate(
                    connection,
                    generation,
                    expected_revision.ok_or_else(Error::storage)?,
                )
                .map_err(|_| Error::storage())?;
            return serde_json::to_value(codecs).map_err(|_| Error::storage());
        }
        Observed::Gates(gates) => {
            gates.validate_receipt().map_err(|_| Error::storage())?;
            if gates.connection_id != connection
                || generation.is_some_and(|issued| gates.connection_generation != issued)
                || expected_revision.and_then(|r| r.checked_add(1)) != Some(gates.stream_revision)
            {
                return Err(Error::storage());
            }
            return serde_json::to_value(gates).map_err(|_| Error::storage());
        }
        Observed::Quality(quality) => quality,
    };
    observed.validate().map_err(|_| Error::storage())?;
    if observed.connection_id != connection
        || generation.is_some_and(|issued| observed.connection_generation != issued)
        || Some(observed.stream_revision) != expected_revision
    {
        return Err(Error::storage());
    }
    serde_json::to_value(observed).map_err(|_| Error::storage())
}

/// The engine, or a step before it, reported that the issued change of gates
/// or of the selected voices did not happen. Only the exact attempt that was
/// issued can carry this.
#[derive(Clone)]
pub(in crate::session_runtime::offer_journal) struct GateRefusal {
    attempt: std::sync::Weak<Attempt>,
    code: durable::FailureCode,
}

impl PartialEq for GateRefusal {
    fn eq(&self, other: &Self) -> bool {
        self.attempt.ptr_eq(&other.attempt) && self.code == other.code
    }
}
impl Eq for GateRefusal {}

impl GateRefusal {
    pub(super) fn belongs_to(&self, attempt: &Arc<Attempt>) -> bool {
        self.attempt.ptr_eq(&Arc::downgrade(attempt))
    }

    pub(in crate::session_runtime::offer_journal) fn code(&self) -> durable::FailureCode {
        self.code
    }
}

impl Open {
    /// Record an issued change of gates or of the selected voices that did not
    /// happen. `conflict` says that somebody else's step took its revision, so
    /// it can be asked again.
    pub(crate) fn gates_refused(
        &self,
        journal: Arc<dyn JournalWriter>,
        conflict: bool,
    ) -> Result<Pending<durable::OperationRecord>> {
        use connect_session_runtime::connection::ControlEffect;
        if !self.attempt.activating()
            || !self.issued_control()
            || self.attempt.answer.get().is_some()
            || !self
                .attempt
                .turn
                .get()
                .is_some_and(|turn| turn.effect() == ControlEffect::ReplaceProgram)
        {
            return Err(Error::forbidden());
        }
        let code = if conflict {
            durable::FailureCode::Conflict
        } else {
            durable::FailureCode::Refused
        };
        let attempt = Arc::downgrade(&self.attempt);
        Ok(self.completion(journal, Answer::GatesRefused(GateRefusal { attempt, code })))
    }

    pub(crate) fn codecs(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        observed: &CodecObservation,
    ) -> Result<Pending<durable::OperationRecord>> {
        if !plan.intent().codec_update()
            || plan.intent().expected_revision != Some(plan.stream_revision())
        {
            return Err(Error::forbidden());
        }
        self.control_result(journal, plan, Applied::Codecs(observed))
    }

    pub(crate) fn gates(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        observed: &GateObservation,
    ) -> Result<Pending<durable::OperationRecord>> {
        plan.require_gate(observed)?;
        self.control_result(journal, plan, Applied::Gates(observed))
    }

    /// The engine refused this update at a revision that somebody else moved
    /// on. It changed nothing, so the caller may ask again at the new one.
    pub(crate) fn update_conflict(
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
        self.control_result(journal, plan, Applied::Quality(&observed))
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
