//! The live generation is distinct from the historical effect result.
//! Closing an old receiver never mutates a later connected generation.
use super::*;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Media {
    pub parent: String,
    pub generation: u64,
    pub revision: u64,
    pub state: String,
    pub runtime: Option<String>,
    pub at: Option<i64>,
    pub readiness: Option<Value>,
    pub snapshot: Option<Value>,
    pub audience: Vec<Delivery>,
}
impl Media {
    pub(crate) fn ready(cmd: &Command, revision: u64, details: Value, snapshot: Value) -> Self {
        Self {
            parent: cmd.record.record_id.clone(),
            generation: cmd.base.generation,
            revision: revision + 1,
            state: "ready".into(),
            runtime: Some(cmd.base.runtime.clone()),
            at: Some(crate::now()),
            readiness: Some(details),
            snapshot: Some(snapshot),
            audience: cmd.audience.clone(),
        }
    }
    pub(crate) fn retired(cmd: &Command, revision: u64) -> Self {
        Self {
            parent: cmd.record.record_id.clone(),
            generation: cmd.base.generation + 1,
            revision: revision + 1,
            state: "retired".into(),
            runtime: None,
            at: None,
            readiness: None,
            snapshot: None,
            audience: cmd.audience.clone(),
        }
    }
    pub(super) fn validate(&self, cmd: &Command, old: Option<&Media>) -> Result<()> {
        let a = &cmd.base;
        if self.generation > 9_007_199_254_740_991
            || self.revision > 9_007_199_254_740_991
            || (old.is_some_and(|v| v.parent != self.parent || v.state == "retired"))
        {
            return Err(conflict());
        }
        match &a.source {
            Source::Offer { .. }
                if self.parent == cmd.record.record_id && self.audience == cmd.audience =>
            {
                if self.state == "retired" {
                    if !cmd.retired
                        || self.generation != a.generation + 1
                        || self.runtime.is_some()
                        || self.at.is_some()
                        || self.readiness.is_some()
                        || self.snapshot.is_some()
                    {
                        return Err(conflict());
                    }
                    return Ok(());
                }
                if old.is_some()
                    || cmd.record.state != OperationState::Completed
                    || cmd.record.result != self.readiness
                    || self.snapshot.is_none()
                {
                    return Err(conflict());
                }
            }
            Source::Stream { parent, .. }
                if &self.parent == parent
                    && self.audience.is_empty()
                    && cmd.record.state == OperationState::Completed => {}
            _ => return Err(conflict()),
        }
        if self.generation != a.generation
            || self.runtime.as_ref() != Some(&a.runtime)
            || self.at.is_none()
            || !matches!(self.state.as_str(), "ready" | "active")
        {
            return Err(conflict());
        }
        let rev = self
            .readiness
            .as_ref()
            .and_then(|r| r["stream_revision"].as_u64())
            .filter(|n| *n > 0)
            .ok_or_else(conflict)?;
        if let Some(snapshot) = &self.snapshot {
            crate::native_stream_projection::validate_snapshot(snapshot, self.generation, rev)?;
        }
        Ok(())
    }
}
