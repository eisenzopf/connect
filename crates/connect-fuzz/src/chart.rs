//! The orchestration chart as an admission oracle: for a command, the states
//! of each region it may start from. Read from `orchestration/connect.yaml`
//! itself (JSON-compatible YAML), so no table is written by hand.
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const MODEL: &str = include_str!("../../../orchestration/connect.yaml");

#[derive(Debug, Clone)]
pub struct Chart {
    /// event -> region -> states some transition on that event starts from.
    from: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    states: BTreeMap<String, BTreeSet<String>>,
}

impl Chart {
    pub fn load() -> Result<Self, String> {
        Self::parse(MODEL)
    }
    pub fn parse(text: &str) -> Result<Self, String> {
        let model: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let mut states = BTreeMap::new();
        for (region, body) in model["regions"].as_object().ok_or("chart has no regions")? {
            let names = body["states"].as_array().ok_or("region has no states")?;
            states.insert(
                region.clone(),
                names
                    .iter()
                    .filter_map(|name| name.as_str().map(str::to_owned))
                    .collect(),
            );
        }
        let mut from: BTreeMap<String, BTreeMap<String, BTreeSet<String>>> = BTreeMap::new();
        for transition in model["transitions"]
            .as_array()
            .ok_or("chart has no transitions")?
        {
            let event = transition["on"].as_str().ok_or("transition has no event")?;
            // "session.handoff:linked" and the like are variants of one command.
            let command = event.split(':').next().unwrap_or(event);
            let regions = from.entry(command.to_owned()).or_default();
            for (region, allowed) in transition["from"].as_object().into_iter().flatten() {
                let set = regions.entry(region.clone()).or_default();
                for state in allowed.as_array().into_iter().flatten() {
                    if let Some(state) = state.as_str() {
                        set.insert(state.to_owned());
                    }
                }
            }
        }
        if from.is_empty() {
            return Err("chart has no transitions".into());
        }
        Ok(Self { from, states })
    }
    /// The states of `region` from which `command` may be admitted. `None`
    /// when the chart does not constrain that region for the command.
    pub fn allowed(&self, command: &str, region: &str) -> Option<&BTreeSet<String>> {
        self.from.get(command)?.get(region)
    }
    pub fn knows_state(&self, region: &str, state: &str) -> bool {
        self.states
            .get(region)
            .is_some_and(|set| set.contains(state))
    }
    pub fn knows_command(&self, command: &str) -> bool {
        self.from.contains_key(command)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_chart_in_the_repository_loads_and_binds_movements_to_an_active_session() {
        let chart = Chart::load().expect("chart");
        for movement in ["session.handoff", "connection.replace"] {
            let allowed = chart
                .allowed(movement, "Session.engagement")
                .expect("region");
            assert!(allowed.contains("active"), "{movement}: {allowed:?}");
            assert!(!allowed.contains("ended"), "{movement}: {allowed:?}");
        }
        assert!(chart.knows_state("Session.engagement", "active"));
        assert!(chart.knows_command("session.consult"));
        assert!(chart
            .allowed("session.consult", "Session.consultation")
            .is_some());
    }
    #[test]
    fn an_empty_chart_is_an_error_not_a_silent_oracle() {
        assert!(Chart::parse(r#"{"regions":{},"transitions":[]}"#).is_err());
    }
}
