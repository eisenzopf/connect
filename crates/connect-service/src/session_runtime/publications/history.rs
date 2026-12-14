//! Reconstruct historical observations only. A durable success describes
//! a physical generation that belonged to an earlier process or ended call.
use super::*;
use crate::canonical_runtime::Runtime;
use connect_durable as durable;
use connect_protocol::replacement_activation::{
    NativeActivationAudience, NativeActivationBoundary,
};

pub(crate) fn install(runtime: &Arc<Runtime>, store: &connect_store::Store) -> Result<()> {
    let runtime = Arc::downgrade(runtime);
    let limit = usize::try_from(store.limits().operation_receipts).unwrap_or(usize::MAX);
    store.install_runtime_publications(move |c, key, cid, sid| {
        let runtime = runtime.upgrade().ok_or_else(Error::storage)?;
        if let Some(owner) = runtime.session_owner.get() {
            if let Some(live) = owner.publications.live(owner, key, cid, sid)? {
                return Ok(live);
            }
        }
        let mut history = Vec::new();
        durable::operations::visit_published_replacements_in(c, key, sid, limit, |record| {
            let id = runtime.durable.ids().encode(record.op);
            history.push(decode(&record, &id, cid, sid)?);
            Ok(())
        })
        .map_err(|_| Error::storage())?;
        Ok(history)
    })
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
    retired_connection_ids: [String; 1],
    retained_connection_ids: [String; 1],
    native_activation: NativeActivationBoundary,
}

fn decode(
    record: &durable::OperationRecord,
    record_id: &str,
    cid: &str,
    sid: &str,
) -> durable::Result<RuntimePublication> {
    let invalid = || durable::Error::Invalid("invalid observed replacement");
    let (source, scope) = super::super::durable_binding::replacement_source(record)?;
    let receipt: Receipt = serde_json::from_slice(record.outcome.as_deref().ok_or_else(invalid)?)
        .map_err(|_| invalid())?;
    let proof = &receipt.native_activation;
    if source.conversation_id != cid
        || source.session_id != sid
        || source.expected_revision.and_then(|r| r.checked_add(1)) != Some(receipt.session_revision)
        || receipt.activation_state != "ready"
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
        || receipt.retired_connection_ids[0] != receipt.replaces
        || receipt.retained_connection_ids[0] != scope.retained_connection_id
        || proof.operation_record_id != record_id
        || proof.operation_id.as_bytes() != record.operation_id
        || proof.source_connection_id != receipt.replaces
        || proof.target_connection_id != receipt.connection_id
        || proof.target_generation != receipt.generation
        || !matches!(proof.audience, NativeActivationAudience::Public { .. })
        || proof.validate().is_err()
    {
        return Err(invalid());
    }
    Ok(RuntimePublication {
        topology_revision: receipt.session_revision,
        current_identity: None,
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
    })
}
