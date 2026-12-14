//! A declaration only changes the catalog for future negotiation.
//! The public advertisement ID is derived from the committed operation.
use super::{invalid, validate_payload, Result, Value};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Advertisement {
    pub connection_id: String,
    pub connection_generation: u64,
    pub stream_revision: u64,
    pub resources_changed: bool,
    pub by_participant: String,
    pub capabilities: Value,
    pub trigger: String,
}

impl Advertisement {
    pub fn observed(
        connection: &str,
        generation: u64,
        revision: u64,
        payload: &Value,
    ) -> Result<Self> {
        validate_payload(payload)?;
        let receipt = Self {
            connection_id: connection.into(),
            connection_generation: generation,
            stream_revision: revision,
            resources_changed: false,
            by_participant: payload["by_participant"]
                .as_str()
                .ok_or_else(invalid)?
                .into(),
            capabilities: payload["capabilities"].clone(),
            trigger: payload["trigger"].as_str().ok_or_else(invalid)?.into(),
        };
        receipt.validate_scope()?;
        Ok(receipt)
    }

    fn validate_scope(&self) -> Result<()> {
        crate::transitions::id(&self.connection_id)?;
        if self.resources_changed
            || [self.connection_generation, self.stream_revision]
                .iter()
                .any(|v| !(1..=9_007_199_254_740_991).contains(v))
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_scope()?;
        validate_payload(&serde_json::to_value(self).map_err(|_| invalid())?)
    }

    pub fn matches(&self, payload: &Value) -> bool {
        payload["by_participant"].as_str() == Some(self.by_participant.as_str())
            && payload["trigger"].as_str() == Some(self.trigger.as_str())
            && self.capabilities == payload["capabilities"]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn catalog_is_exact_bounded_metadata_and_never_a_media_commit() {
        let payload = json!({"by_participant":"caller", "trigger":"network-adapt",
            "capabilities":{"future":{"field":[false,1]}}});
        let receipt = Advertisement::observed("device", 2, 3, &payload).unwrap();
        assert!(receipt.matches(&payload));
        let value = serde_json::to_value(&receipt).unwrap();
        for (field, bad) in [
            ("connection_generation", json!(0)),
            ("stream_revision", json!(0)),
            ("resources_changed", json!(true)),
            ("trigger", json!("fabricated")),
            ("capabilities", json!([])),
        ] {
            let mut changed = value.clone();
            changed[field] = bad;
            let observed: Advertisement = serde_json::from_value(changed).unwrap();
            assert!(observed.validate().is_err(), "{field}");
        }
        let mut withdrawal = payload.clone();
        withdrawal["capabilities"] = json!({});
        assert!(!receipt.matches(&withdrawal));
        Advertisement::observed("device", 2, 3, &withdrawal)
            .unwrap()
            .validate()
            .unwrap();
    }
}
