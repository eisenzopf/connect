//! A negotiated update records exactly the controller's returned ports.
//! Generation lives in the binding on this existing wire representation.
use super::*;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodecObservation {
    pub connection_id: String,
    pub stream_revision: u64,
    pub resources_changed: bool,
    pub codec_bindings: Vec<CodecBinding>,
}

impl CodecObservation {
    pub fn validate(
        &self,
        connection: &str,
        generation: Option<u64>,
        expected_revision: u64,
    ) -> Result<()> {
        id(&self.connection_id)?;
        if self.connection_id != connection
            || !self.resources_changed
            || !(2..=9_007_199_254_740_991).contains(&self.stream_revision)
            || expected_revision.checked_add(1) != Some(self.stream_revision)
        {
            return Err(invalid());
        }
        validate_codec_bindings(&self.codec_bindings)?;
        let issued = generation.unwrap_or(self.codec_bindings[0].connection_generation);
        if self
            .codec_bindings
            .iter()
            .any(|b| b.connection_generation != issued)
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cold_receipt_rejects_mixed_or_wrong_connection_generations_and_revision() {
        let binding = CodecBinding {
            stream_id: "voice".into(),
            medium: "audio".into(),
            direction: "sendrecv".into(),
            codec: json!({"name":"pcma","params":{"payload_type":8}}),
            stream_local_id: 4,
            stream_generation: 1,
            connection_generation: 2,
        };
        let mut observed = CodecObservation {
            connection_id: "target".into(),
            stream_revision: 6,
            resources_changed: true,
            codec_bindings: vec![binding.clone()],
        };
        observed.validate("target", Some(2), 5).unwrap();
        assert!(observed.validate("target", Some(1), 5).is_err());
        assert!(observed.validate("target", Some(2), 4).is_err());
        assert!(observed.validate("other", Some(2), 5).is_err());
        let mut old = binding;
        old.stream_id = "other".into();
        old.stream_local_id = 9;
        old.connection_generation = 1;
        observed.codec_bindings.push(old);
        assert!(observed.validate("target", None, 5).is_err());
        observed.codec_bindings.clear();
        assert!(observed.validate("target", None, 5).is_err());
    }
}
