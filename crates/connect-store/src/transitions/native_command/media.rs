//! The live generation is distinct from the historical effect result.
//! Closing an old receiver never mutates a later connected generation.
use super::*;

/// Recover the purpose once from the authenticated original. Neither an
/// engine result nor a later receipt reader gets to choose a new purpose.
#[derive(Clone)]
pub(super) enum Purpose {
    Ordinary,
    Handoff,
    Private(String),
}

impl Purpose {
    pub(super) fn from_admission(a: &Admission) -> Result<Self> {
        if matches!(a.source, Source::Stream { .. }) {
            return Ok(Self::Ordinary);
        }
        let intent: Value = serde_json::from_str(&a.intent).map_err(err)?;
        let offer = &intent["offer"];
        if matches!(a.source, Source::Refused { .. }) {
            // Even an invalid marker may have a durable refusal. It can never
            // become Ready, but reading its original still requires the grant.
            return Ok(if offer.get("handoff_preparation").is_some() {
                Self::Handoff
            } else {
                Self::Ordinary
            });
        }
        match (
            offer.get("handoff_preparation"),
            offer.get("private_consultation"),
        ) {
            (None, None) => Ok(Self::Ordinary),
            (Some(marker), None)
                if marker == &serde_json::json!({"profile":"connect-handoff-preparation-v1"}) =>
            {
                Ok(Self::Handoff)
            }
            (None, Some(marker))
                if marker["profile"] == "connect-private-audio-v1"
                    && marker.as_object().is_some_and(|m| m.len() == 2) =>
            {
                let id = marker["operation_record_id"]
                    .as_str()
                    .ok_or_else(conflict)?;
                connect_protocol::transitions::id(id)?;
                Ok(Self::Private(id.into()))
            }
            _ => Err(conflict()),
        }
    }

    fn confirms(&self, details: &Value) -> bool {
        let handoff = details.get("handoff_preparation");
        let private = details.get("private_consultation");
        match self {
            Self::Ordinary => handoff.is_none() && private.is_none(),
            Self::Handoff => {
                private.is_none()
                    && handoff
                        == Some(&serde_json::json!({
                            "profile":"connect-handoff-preparation-v1", "prepared_muted":true
                        }))
            }
            Self::Private(record) => {
                handoff.is_none()
                    && private
                        == Some(&serde_json::json!({
                            "profile":"connect-private-audio-v1", "operation_record_id":record, "prepared_muted":true
                        }))
            }
        }
    }
}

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
                if self.revision != old.map_or(1, |m| m.revision + 1) {
                    return Err(conflict());
                }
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
                    || !self
                        .readiness
                        .as_ref()
                        .is_some_and(|v| cmd.purpose.confirms(v))
                    || self.snapshot.is_none()
                {
                    return Err(conflict());
                }
            }
            Source::Stream { parent, .. }
                if &self.parent == parent
                    && self.audience.is_empty()
                    && cmd.record.state == OperationState::Completed =>
            {
                // A stream command may only refine its live parent. It cannot
                // publish Ready, change the muted context, or restore retired IO.
                let prior = old.ok_or_else(conflict)?;
                let before = prior.readiness.as_ref().ok_or_else(conflict)?;
                let after = self.readiness.as_ref().ok_or_else(conflict)?;
                if self.revision != prior.revision
                    || self.state != prior.state
                    || self.at != prior.at
                    || self.generation != prior.generation
                    || self.runtime != prior.runtime
                    || after.get("private_consultation") != before.get("private_consultation")
                    || after.get("handoff_preparation") != before.get("handoff_preparation")
                    || after["stream_revision"].as_u64() < before["stream_revision"].as_u64()
                {
                    return Err(conflict());
                }
            }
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
