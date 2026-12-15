//! The signed preparation fixes physical identifiers and offered streams.
//! These stay private. Only the three public readiness fields are durable.
use super::{Admission, Open};
use connect_protocol::{
    native_streams::{validate_codec_bindings, CodecBinding},
    transitions::id,
    Error, Result,
};
use connect_store::{NativeReadyObservation, PeerConnectionProjection};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

const MAX_REV: u64 = 9_007_199_254_740_991;

#[derive(Clone)]
pub(super) struct Scope {
    runtime: String,
    generation: u64,
    device: String,
    endpoint: String,
    offered: HashMap<String, String>,
}

impl Scope {
    pub(super) fn target(&self) -> (&str, &str) {
        (&self.endpoint, &self.device)
    }

    pub(super) fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn matches_origin(&self, origin: &connect_store::NativeMediaOrigin) -> bool {
        origin.runtime_connection_id() == self.runtime && origin.generation() == self.generation
    }

    pub(super) fn matches_release(
        &self,
        fact: &connect_session_runtime::connection::ConnectionFact,
    ) -> bool {
        fact.endpoint.as_str() == self.endpoint
            && self.generation.checked_add(1) == Some(fact.generation)
            && fact.revision == 3
    }

    pub(super) fn capture(view: &PeerConnectionProjection) -> Result<Self> {
        let mut offered = HashMap::new();
        for stream in view.offer["streams_offered"]
            .as_array()
            .ok_or_else(Error::forbidden)?
        {
            let name = stream["id"].as_str().ok_or_else(Error::forbidden)?;
            let kind = stream["kind"].as_str().ok_or_else(Error::forbidden)?;
            id(name)?;
            if offered.insert(name.to_owned(), kind.to_owned()).is_some() {
                return Err(Error::forbidden());
            }
        }
        if offered.is_empty()
            || offered.len() > 32
            || !(1..=MAX_REV).contains(&view.connection.generation)
            || view.runtime_connection_id.is_empty()
            || view.connection.endpoint_id.is_empty()
            || view.device_id.is_empty()
        {
            return Err(Error::forbidden());
        }
        Ok(Self {
            runtime: view.runtime_connection_id.clone(),
            generation: view.connection.generation,
            endpoint: view.connection.endpoint_id.clone(),
            device: view.device_id.clone(),
            offered,
        })
    }

    #[cfg(test)]
    pub(super) fn fixture() -> Self {
        Self {
            runtime: "runtime-1".into(),
            generation: 1,
            endpoint: "endpoint-1".into(),
            device: "device-1".into(),
            offered: HashMap::from([("mic".into(), "audio".into())]),
        }
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Details {
    streams: Vec<String>,
    stream_revision: u64,
    participant_revision: u64,
}

impl Details {
    fn valid(&self) -> bool {
        let mut unique = HashSet::new();
        (1..=MAX_REV).contains(&self.stream_revision)
            && (1..=MAX_REV).contains(&self.participant_revision)
            && (1..=32).contains(&self.streams.len())
            && self
                .streams
                .iter()
                .all(|name| id(name).is_ok() && unique.insert(name))
    }
}

pub(super) fn details(payload: Option<&[u8]>) -> Result<Value> {
    let details: Details = serde_json::from_slice(payload.ok_or_else(Error::storage)?)
        .map_err(|_| Error::storage())?;
    if !details.valid() {
        return Err(Error::storage());
    }
    serde_json::to_value(details).map_err(|_| Error::storage())
}

impl Admission {
    fn matches_ready(&self, ready: &NativeReadyObservation) -> bool {
        let Some(scope) = &self.ready else {
            return false;
        };
        !ready.handoff_preparation
            && ready.private_consultation.is_none()
            && ready.runtime_connection_id == scope.runtime
            && ready.generation == scope.generation
            && ready.endpoint_id == scope.endpoint
            && ready.device_id == scope.device
            && ready.conversation_id == self.source.conversation_id
            && ready.session_id == self.source.session_id
            && self.source.offer().is_some_and(|actor| {
                ready.participant_id == actor.actor_participant_id
                    && ready.membership_epoch == actor.actor_epoch
            })
    }
}

impl Open {
    pub(super) fn observed(
        &self,
        ready: &NativeReadyObservation,
        bindings: &[CodecBinding],
    ) -> Result<Vec<u8>> {
        if !self.attempt.activating()
            || (self.request.audience.is_some() && self.attempt.registered.get() != Some(&true))
            || !self.request.matches_ready(ready)
            || bindings.len() != ready.streams.len()
            || !(1..=32).contains(&bindings.len())
        {
            return Err(Error::forbidden());
        }
        let details = Details {
            streams: ready.streams.clone(),
            stream_revision: ready.stream_revision,
            participant_revision: ready.participant_revision,
        };
        validate_codec_bindings(bindings)?;
        if !details.valid()
            || bindings.iter().any(|b| {
                b.connection_generation != ready.generation
                    || !details.streams.contains(&b.stream_id)
                    || self
                        .request
                        .ready
                        .as_ref()
                        .and_then(|r| r.offered.get(&b.stream_id))
                        != Some(&b.medium)
            })
        {
            return Err(Error::forbidden());
        }
        serde_json::to_vec(&details).map_err(|_| Error::storage())
    }
}
