//! Reconstruct historical observations only. A durable success describes
//! a physical generation that belonged to an earlier process or ended call.
use super::*;
mod adapter;
use crate::canonical_runtime::Runtime;
use connect_durable as durable;
use connect_protocol::replacement_activation::{
    NativeActivationAudience, NativeActivationBoundary,
};

pub(crate) fn install(runtime: &Arc<Runtime>, store: &connect_store::Store) -> Result<()> {
    bind(
        Arc::downgrade(runtime),
        runtime.durable.ids().clone(),
        store,
    )
}

fn bind(runtime: Weak<Runtime>, ids: durable::IdCodec, store: &connect_store::Store) -> Result<()> {
    store.install_runtime_publications(
        move |key, cid, sid| {
            let Some(owner) = runtime
                .upgrade()
                .and_then(|runtime| runtime.session_owner.get().cloned())
            else {
                return Ok(None);
            };
            owner.publications.live(&owner, key, cid, sid)
        },
        move |record, cid, sid| decode(record, &ids.encode(record.op), cid, sid),
    )
}

// Earlier Ready receipts legitimately omitted this field. A stopped
// outcome must explicitly disclaim current readiness.
fn explicitly_null<'de, D: serde::Deserializer<'de>>(
    reader: D,
) -> std::result::Result<bool, D::Error> {
    use serde::Deserialize;
    Ok(serde_json::Value::deserialize(reader)?.is_null())
}

#[derive(serde::Deserialize)]
struct Receipt {
    activation_state: String,
    session_revision: u64,
    connection_id: String,
    replaces: String,
    generation: u64,
    participant_id: String,
    membership_epoch: u64,
    endpoint_id: String,
    device_id: String,
    admitted_connection_ids: [String; 1],
    retired_connection_ids: Vec<String>,
    #[serde(default, rename = "readiness", deserialize_with = "explicitly_null")]
    readiness_is_null: bool,
    #[serde(default)]
    physical_readiness: serde_json::Value,
    retained_connection_ids: [String; 1],
    retained_receiver_revision: Option<serde_json::Value>,
    native_activation: NativeActivationBoundary,
    private_successor: Option<serde_json::Value>,
    webrtc_public_video_phase: Option<Box<connect_protocol::webrtc_public_video_phase::Phase>>,
    webrtc_public_video_bridge: Option<Box<connect_protocol::webrtc_public_video_bridge::Snapshot>>,
}

pub(super) fn decode(
    record: &durable::OperationRecord,
    record_id: &str,
    cid: &str,
    sid: &str,
) -> durable::Result<RuntimePublication> {
    decode_with_receiver(record, record_id, cid, sid).map(|(view, _)| view)
}

pub(super) fn decode_with_receiver(
    record: &durable::OperationRecord,
    record_id: &str,
    cid: &str,
    sid: &str,
) -> durable::Result<(RuntimePublication, Option<serde_json::Value>)> {
    let invalid = || durable::Error::Invalid("invalid observed replacement");
    let (source, scope) = super::super::durable_binding::replacement_source(record)?;
    let receipt: Receipt = serde_json::from_slice(record.outcome.as_deref().ok_or_else(invalid)?)
        .map_err(|_| invalid())?;
    let proof = &receipt.native_activation;
    let retirement = match receipt.retired_connection_ids.as_slice() {
        [old] => old == &receipt.replaces && receipt.activation_state == "ready",
        [old, target] => {
            old == &receipt.replaces
                && target == &receipt.connection_id
                && old != target
                && receipt.activation_state == "stopped"
                // The same exact physical admission can stop before public
                // or private projection. adapter::matches below still checks
                // the original audience and every required sealed video fact.
                && matches!(
                    scope.transport,
                    Some(durable::ReplacementTransport::Native | durable::ReplacementTransport::Webrtc)
                )
                && receipt.readiness_is_null
                && receipt.physical_readiness["stream_revision"].as_u64()
                    == Some(proof.stream_revision)
                && receipt.physical_readiness["participant_revision"]
                    .as_u64()
                    .is_some_and(|v| v > 0)
                && receipt.physical_readiness["streams"]
                    .as_array()
                    .is_some_and(|ids| stopped_streams_match(ids, &proof.audience))
        }
        _ => false,
    };
    if source.conversation_id != cid
        || source.session_id != sid
        || source.expected_revision.and_then(|r| r.checked_add(1)) != Some(receipt.session_revision)
        || !retirement
        || receipt.generation <= 1
        || receipt.endpoint_id.is_empty()
        || receipt.device_id.is_empty()
        || receipt.participant_id != scope.actor_participant_id
        || receipt.membership_epoch != scope.actor_epoch
        || receipt.replaces != scope.source_connection_id
        || scope
            .candidate_connection_id
            .as_ref()
            .is_some_and(|id| *id != receipt.connection_id)
        || receipt.admitted_connection_ids[0] != receipt.connection_id
        || receipt.retained_connection_ids[0] != scope.retained_connection_id
        || receipt.connection_id == scope.retained_connection_id
        || proof.operation_record_id != record_id
        || proof.operation_id.as_bytes() != record.operation_id
        || proof.source_connection_id != receipt.replaces
        || proof.target_connection_id != receipt.connection_id
        || proof.target_generation != receipt.generation
        || proof.validate().is_err()
        || !adapter::matches(scope, &receipt)
    {
        return Err(invalid());
    }
    Ok((
        RuntimePublication {
            topology_revision: receipt.session_revision,
            current_identity: None,
            claimed_candidate: scope.candidate_connection_id.is_some(),
            target: ConnectionState {
                connection_id: receipt.connection_id,
                session_id: sid.into(),
                participant_id: receipt.participant_id,
                membership_epoch: receipt.membership_epoch,
                endpoint_id: receipt.endpoint_id,
                device_id: receipt.device_id,
                generation: receipt.generation,
                revision: 2,
                stream_revision: Some(proof.stream_revision),
                state: receipt.activation_state,
                replaces: Some(receipt.replaces),
            },
        },
        receipt.retained_receiver_revision,
    ))
}

// A stopped cut has no live readiness. Its physical certificate must
// still account for every cursor an SDK would validate on the same result.
fn stopped_streams_match(ids: &[serde_json::Value], audience: &NativeActivationAudience) -> bool {
    let mut observed = std::collections::HashSet::with_capacity(ids.len());
    if ids.is_empty()
        || !ids.iter().all(|id| {
            id.as_str()
                .is_some_and(|s| connect_protocol::transitions::id(s).is_ok() && observed.insert(s))
        })
    {
        return false;
    }
    match audience {
        NativeActivationAudience::Public { streams } => streams
            .iter()
            .all(|s| observed.contains(s.stream_id.as_str())),
        _ => true,
    }
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
