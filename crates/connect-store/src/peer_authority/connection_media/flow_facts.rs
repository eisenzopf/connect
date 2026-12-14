//! Installation-owned historical flow facts, independent of hint completion.
use super::*;

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeConnectionFlowFact {
    pub runtime_connection_id: String,
    pub generation: u64,
    pub stream_revision: u64,
    pub credential_revision: u64,
    pub observed_at_millis: i64,
    pub streams: Vec<String>,
    pub negotiated_capabilities: serde_json::Value,
}
/// Trusted bridge from an engine-minted observation. No wire/body can construct
/// a bridge or obtain an installation-issued origin/current media reader.
pub trait NativeConnectionFlowObservation: Send + Sync {
    fn observe(&self) -> Result<NativeConnectionFlowFact>;
}
impl Store {
    /// Seal the first real flow observation for this original incarnation.
    /// Read custody is independently reacquired by the caller; this method
    /// never calls Core, sends a hint or grants IO. A public observation joins
    /// its appearance; Session activation waits for current observed public
    /// readiness covering every accepted Participant.
    pub fn record_native_connection_flow(
        &self,
        origin: &NativeMediaOrigin,
        read: &NativeMediaRead,
        observation: &dyn NativeConnectionFlowObservation,
    ) -> Result<NativeConnectionFlowFact> {
        let fact = observation.observe()?;
        if !read.current()
            || read.target().connection.connection_id != origin.connection_id()
            || fact.runtime_connection_id != origin.runtime_connection_id()
            || fact.generation != origin.generation()
            || fact.stream_revision == 0
            || fact.credential_revision == 0
            || fact.observed_at_millis <= 0
            || fact.stream_revision > 9_007_199_254_740_991
            || fact.credential_revision > 9_007_199_254_740_991
            || fact.observed_at_millis > chrono::Utc::now().timestamp_millis()
            || fact.streams.is_empty()
            || fact.streams.len() > 64
            || !fact.negotiated_capabilities.is_object()
            || serde_json::to_vec(&fact.negotiated_capabilities)
                .map_err(|_| Error::storage())?
                .len()
                > 16384
            || fact
                .streams
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != fact.streams.len()
        {
            return Err(Error::forbidden());
        }
        for id in &fact.streams {
            connect_protocol::transitions::id(id)?;
        }
        if let NativeMediaAdmission::Session(active) = &origin.attempt {
            return active.record_flow(self, origin, read, observation, fact);
        }
        // Established adapter successors retain the exact authorized
        // physical incarnation but have no SQL Session readiness row.
        let target = read.target();
        if !Arc::ptr_eq(&current_owner(self, origin)?, &read.owner)
            || read.source().is_some()
            || target.runtime_connection_id != origin.runtime_connection_id()
            || target.connection.generation != origin.generation()
            || target.connection.participant_id != origin.participant_id()
            || target.connection.membership_epoch != origin.membership_epoch()
            || target.connection.session_id != origin.session_id()
            || !matches!(target.connection.state.as_str(), "ready" | "active")
            || observation.observe()? != fact
            || !read.current()
        {
            return Err(Error::forbidden());
        }
        Ok(fact)
    }
}
