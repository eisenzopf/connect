//! A server observation of the actual gate commit, never a new grant.
use super::*;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateObservation {
    pub connection_id: String,
    pub connection_generation: u64,
    pub stream_revision: u64,
    pub resources_changed: bool,
    pub action: String,
    pub gate_streams: Vec<GateStream>,
}

impl GateObservation {
    fn binding(&self) -> Result<()> {
        id(&self.connection_id)?;
        if self.resources_changed
            || !(1..=9_007_199_254_740_991).contains(&self.connection_generation)
            || !(2..=9_007_199_254_740_991).contains(&self.stream_revision)
            || self
                .gate_streams
                .iter()
                .any(|s| s.binding.connection_generation != self.connection_generation)
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Commit-time validation binds the full signed list and direction.
    pub fn validate(&self, request: &Value) -> Result<()> {
        self.binding()?;
        if request["action"].as_str() != Some(&self.action) {
            return Err(invalid());
        }
        validate_observation(request, &self.gate_streams)
    }

    /// Historical status has no live request. A held batch must still
    /// represent a single direction across every stream.
    pub fn validate_receipt(&self) -> Result<()> {
        self.binding()?;
        let direction = if self.action == "hold" {
            let first = self.gate_streams.first().ok_or_else(invalid)?;
            match (first.state.as_str(), first.held_direction.as_deref()) {
                ("paused", _) => Some("inactive"),
                ("active", Some("sendonly")) => Some("recvonly"),
                ("active", Some("recvonly")) => Some("sendonly"),
                _ => return Err(invalid()),
            }
        } else {
            None
        };
        validate_states(Some(&self.action), direction, &self.gate_streams)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hold() -> GateObservation {
        serde_json::from_value(json!({
            "connection_id":"conn", "connection_generation":2,
            "stream_revision":3, "resources_changed":false, "action":"hold",
            "gate_streams":[{
                "binding":{"stream_id":"voice","medium":"audio","direction":"sendrecv",
                    "codec":{"name":"pcmu","params":{}},"stream_local_id":1,
                    "stream_generation":1,"connection_generation":2},
                "state":"active","source_muted":false,"held_direction":"recvonly"
            }]
        }))
        .unwrap()
    }

    #[test]
    fn commit_requires_signed_targets_and_reversed_remote_direction() {
        let mut result = hold();
        let mut request =
            json!({"action":"hold","streams":["voice"],"details":{"direction":"sendonly"}});
        result.validate(&request).unwrap();
        result.validate_receipt().unwrap();
        request["streams"] = json!(["other"]);
        assert!(result.validate(&request).is_err());
        request["streams"] = json!(["voice"]);
        request["details"]["direction"] = json!("recvonly");
        assert!(result.validate(&request).is_err());
        result.connection_generation = 3;
        assert!(result.validate_receipt().is_err());
    }

    #[test]
    fn status_rejects_an_impossible_or_mixed_gate_observation() {
        let mut result = hold();
        let mut other = result.gate_streams[0].clone();
        other.binding.stream_id = "aux".into();
        other.binding.stream_local_id = 2;
        other.held_direction = Some("sendonly".into());
        result.gate_streams.push(other);
        assert!(result.validate_receipt().is_err());
        result.gate_streams.pop();
        result.action = "resume".into();
        assert!(result.validate_receipt().is_err());
        result.action = "mute".into();
        assert!(result.validate_receipt().is_err());
        result.gate_streams[0].source_muted = true;
        result.validate_receipt().unwrap();
        result.resources_changed = true;
        assert!(result.validate_receipt().is_err());
    }
}
