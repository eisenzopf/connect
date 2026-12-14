//! Committed quality-report configuration. This observation neither changes
//! a stream binding nor authorizes a setter on another physical connection.
use super::*;

pub(super) fn valid_interval(ms: u64) -> bool {
    (100..=60_000).contains(&ms)
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualityObservation {
    pub connection_id: String,
    pub connection_generation: u64,
    pub stream_revision: u64,
    pub resources_changed: bool,
    pub quality_interval_ms: u64,
}

impl QualityObservation {
    pub fn validate(&self) -> Result<()> {
        id(&self.connection_id)?;
        if self.resources_changed
            || !(1..=9_007_199_254_740_991).contains(&self.connection_generation)
            || !(1..=9_007_199_254_740_991).contains(&self.stream_revision)
            || !valid_interval(self.quality_interval_ms)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
