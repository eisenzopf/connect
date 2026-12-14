//! Immutable facts of the physical parent named by a control. These fields
//! are for receipt correlation only. They confer no permission to act.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlOrigin {
    pub record_id: String,
    pub connection_id: String,
    pub generation: u64,
    pub revision: u64,
    pub endpoint_id: String,
    pub device_id: String,
    pub predecessor: Option<String>,
    pub participant_id: String,
    pub membership_epoch: u64,
}
