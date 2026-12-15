//! Signal replay equality. Only the admitted live request can supply a tone.
//! The installation key is held by the already bound writer, never SQLite.
use crate::Store;
use connect_durable::{Durable, IdCodec};
use connect_protocol::{
    native_streams::Intent,
    received_dtmf::{SourceKind, SourceObservation},
    Error, Result,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) const SIGNED: &str = r#"{"witness":"dtmf-signed-v1"}"#;
pub(crate) const RECEIVED: &str = r#"{"witness":"dtmf-received-v1"}"#;

pub(crate) fn writer(store: &Store) -> Result<Arc<Durable>> {
    store
        .require_runtime_owner()?
        .session_writer
        .get()
        .and_then(|bound| bound.durable.upgrade())
        .ok_or_else(Error::storage)
}

fn witness(ids: &IdCodec, input: impl Serialize) -> Result<String> {
    let bytes = serde_jcs::to_vec(&input).map_err(|_| Error::storage())?;
    Ok(hex::encode(ids.signal_witness(&bytes)))
}

pub(crate) fn signed(
    ids: &IdCodec,
    tenant: &str,
    principal: &str,
    wire: &Intent,
) -> Result<String> {
    witness(ids, ("signed", tenant, principal, wire))
}

/// Some physical RTP identifiers contain the numeric event. Never persist the
/// original identifier, even as a correlation key or a plain digest.
pub(crate) fn observation_id(
    ids: &IdCodec,
    parent: &str,
    input: &SourceObservation,
) -> Result<String> {
    let tag = witness(ids, ("source", parent, input.kind, &input.observation_id))?;
    Ok(format!("obs_{tag}"))
}

pub(crate) fn received(
    ids: &IdCodec,
    tenant: &str,
    principal: &str,
    operation: &str,
    source: &serde_json::Value,
    input: &SourceObservation,
) -> Result<String> {
    witness(
        ids,
        ("received", tenant, principal, operation, source, input),
    )
}

// An allowlist for both the private row and public result. Newly added live
// observation fields cannot silently leak through the historical projection.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(crate) kind: SourceKind,
    pub(crate) observation_id: String,
    pub(crate) received_at: chrono::DateTime<chrono::Utc>,
    duration_ms: u32,
    rtp: Option<Timing>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Timing {
    ssrc: u32,
    payload_type: u8,
    clock_rate_hz: u32,
    rtp_timestamp: u32,
    extended_timestamp: u64,
    last_segment_timestamp: u32,
    duration_samples: u64,
    start_observed: bool,
}

impl Observation {
    pub(crate) fn capture(input: &SourceObservation, observation_id: String) -> Self {
        Self {
            kind: input.kind,
            observation_id,
            received_at: input.received_at,
            duration_ms: input.duration_ms,
            rtp: input.rtp.as_ref().map(|rtp| Timing {
                ssrc: rtp.ssrc,
                payload_type: rtp.payload_type,
                clock_rate_hz: rtp.clock_rate_hz,
                rtp_timestamp: rtp.rtp_timestamp,
                extended_timestamp: rtp.extended_timestamp,
                last_segment_timestamp: rtp.last_segment_timestamp,
                duration_samples: rtp.duration_samples,
                start_observed: rtp.start_observed,
            }),
        }
    }

    pub(crate) fn encode(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|_| Error::storage())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_protocol::native_streams::Command;
    use connect_protocol::received_dtmf::RtpObservation;
    use serde_json::{json, Value};

    #[test]
    fn signed_signal_replay_binds_every_intent_field_across_restart_without_a_plain_digest() {
        let ids = IdCodec::new(&[27; 32]).unwrap();
        let wire = Intent {
            operation_id: "send".into(),
            conversation_id: "cid".into(),
            session_id: "sid".into(),
            connection_id: "conn".into(),
            expected_revision: None,
            by_participant: None,
            command: Command::Dtmf,
            payload: json!({"digits":"12a#","method":"info","duration_ms":175,
                            "extension":{"private":"A#7"}}),
        };
        wire.validate().unwrap();
        let original = signed(&ids, "tenant", "owner", &wire).unwrap();
        assert_eq!(original.len(), 64);
        let restored = IdCodec::new(&[27; 32]).unwrap();
        assert_eq!(
            signed(&restored, "tenant", "owner", &wire).unwrap(),
            original
        );
        assert_ne!(
            signed(&restored, "other", "owner", &wire).unwrap(),
            original
        );
        assert_ne!(
            signed(&restored, "tenant", "other", &wire).unwrap(),
            original
        );
        assert_ne!(
            signed(&IdCodec::new(&[28; 32]).unwrap(), "tenant", "owner", &wire).unwrap(),
            original
        );
        let plain = crate::transitions::digest(&serde_json::to_value(&wire).unwrap())
            .unwrap()
            .0;
        assert_ne!(original, plain);
        for (field, value) in [
            ("digits", json!("12A#")),
            ("duration_ms", json!(176)),
            ("extension", json!({"private":"A#8"})),
            ("method", json!("rfc4733")),
        ] {
            let mut other = wire.clone();
            other.payload[field] = value;
            other.validate().unwrap();
            assert_ne!(
                signed(&restored, "tenant", "owner", &other).unwrap(),
                original
            );
        }
        for (field, value) in [
            ("operation_id", json!("other")),
            ("conversation_id", json!("other")),
            ("session_id", json!("other")),
            ("connection_id", json!("other")),
            ("expected_revision", json!(1)),
        ] {
            let mut other = serde_json::to_value(&wire).unwrap();
            other[field] = value;
            let other = serde_json::from_value(other).unwrap();
            assert_ne!(
                signed(&restored, "tenant", "owner", &other).unwrap(),
                original
            );
        }
    }

    #[test]
    fn received_signal_preserves_timing_but_never_digits_event_number_or_physical_source_id() {
        let ids = IdCodec::new(&[31; 32]).unwrap();
        let mut input = SourceObservation {
            kind: SourceKind::SipRfc4733,
            observation_id: "actual-adapter-7-101-8000".into(),
            digits: "7".into(),
            duration_ms: 237,
            received_at: chrono::Utc::now(),
            rtp: Some(RtpObservation {
                ssrc: 37,
                payload_type: 101,
                clock_rate_hz: 8000,
                rtp_timestamp: 100,
                extended_timestamp: 100,
                last_segment_timestamp: 100,
                duration_samples: 1896,
                event: 7,
                start_observed: true,
            }),
        };
        input.validate().unwrap();
        let source = json!({"connection_id":"origin"});
        let tag = observation_id(&ids, "parent", &input).unwrap();
        let digest = received(&ids, "t", "p", "op", &source, &input).unwrap();
        let saved = Observation::capture(&input, tag.clone()).encode().unwrap();
        assert!(!saved.contains(&input.observation_id));
        let receipt: Value = serde_json::from_str(&saved).unwrap();
        assert!(receipt.get("digits").is_none());
        assert!(receipt["rtp"].get("event").is_none());
        assert_eq!(receipt["duration_ms"], 237);
        assert_eq!(receipt["rtp"]["duration_samples"], 1896);
        assert_eq!(receipt["rtp"]["start_observed"], true);
        assert_ne!(tag, observation_id(&ids, "other", &input).unwrap());
        let mut injected = receipt.clone();
        injected["rtp"]["event"] = json!(7);
        assert!(serde_json::from_value::<Observation>(injected).is_err());
        let mut injected = receipt;
        injected["digits"] = json!("7");
        assert!(serde_json::from_value::<Observation>(injected).is_err());
        let restored = IdCodec::new(&[31; 32]).unwrap();
        assert_eq!(
            digest,
            received(&restored, "t", "p", "op", &source, &input).unwrap()
        );
        input.digits = "8".into();
        input.rtp.as_mut().unwrap().event = 8;
        input.validate().unwrap();
        // The same source key and same public evidence must still detect
        // different physical input, without publishing the distinguishing data.
        assert_eq!(tag, observation_id(&restored, "parent", &input).unwrap());
        assert_eq!(saved, Observation::capture(&input, tag).encode().unwrap());
        assert_ne!(
            digest,
            received(&restored, "t", "p", "op", &source, &input).unwrap()
        );
    }
}
