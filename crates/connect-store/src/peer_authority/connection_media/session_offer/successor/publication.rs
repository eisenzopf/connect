//! The public grant belongs to the target on the committed original.
//! No field in the mutable service snapshot can confer that grant.
use super::*;
use crate::runtime_membership::topology::attempts::media;
use connect_durable::{ReplacementTransport, SuccessorPublication};
use connect_protocol::{
    provisioning::EndpointTransport,
    replacement_activation::{NativeActivationAudience, NativeActivationBoundary},
};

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
    retained_connection_ids: [String; 1],
    retired_connection_ids: [String; 1],
    native_activation: NativeActivationBoundary,
    private_successor: Option<serde_json::Value>,
    private_receiver_revisions: Option<std::collections::BTreeMap<String, (u64, u64)>>,
    /// What the new device itself reported ready, as the commit recorded it.
    physical_readiness: Option<serde_json::Value>,
}

impl Successor {
    fn check(
        &self,
        writer: &connect_durable::Durable,
        proof: SuccessorPublication,
        origin: &NativeMediaOrigin,
    ) -> Result<Receipt> {
        let answer = proof.consume(writer).map_err(|_| Error::forbidden())?;
        let source = answer.source.as_ref().ok_or_else(Error::forbidden)?;
        let scope = source.replacement().ok_or_else(Error::forbidden)?;
        let target = &self.active.view;
        let c = &target.connection;
        let issued = &self.original;
        let receipt: Receipt =
            serde_json::from_slice(answer.outcome.as_deref().ok_or_else(Error::forbidden)?)
                .map_err(|_| Error::forbidden())?;
        let boundary = &receipt.native_activation;
        // A public sequence boundary never installs a private grant. The
        // signed predecessor, scoped admission and observed device must agree.
        let private = origin.private_successor_capture();
        let consultation = match &boundary.audience {
            NativeActivationAudience::PrivateConsultation { original_operation } => {
                Some(original_operation.as_str())
            }
            _ => None,
        };
        if scope.private_consultation.as_deref() != consultation
            || private != receipt.private_successor
            || private
                .as_ref()
                .and_then(|v| v["consultation_record_id"].as_str())
                != consultation
            || private.as_ref().is_some_and(|v| {
                v["private_expires_at"]
                    .as_i64()
                    .is_none_or(|expiry| crate::now() >= expiry)
            })
        {
            return Err(Error::forbidden());
        }
        if answer.operation_id != issued.operation.as_bytes()
            || (answer.owner.tenant().get(), answer.owner.get()) != issued.owner
            || answer.journal != Some(target.session.conversation_k)
            || writer.ids().encode(answer.op) != self.active.record
            || source.session_id != c.session_id
            || source.conversation_id != c.conversation_id
            || source.connection_id.as_deref() != Some(issued.old.as_str())
            || source.expected_revision.and_then(|r| r.checked_add(1))
                != Some(receipt.session_revision)
            || scope.actor_participant_id != c.participant_id
            || scope.actor_epoch != c.membership_epoch
            || scope.source_connection_id != issued.old
            || scope.retained_connection_id != issued.retained
            || scope
                .candidate_connection_id
                .as_ref()
                .is_some_and(|id| id != &c.connection_id)
            || !matches!(
                (
                    &target.endpoint_transport,
                    scope.transport,
                    &boundary.audience
                ),
                (
                    EndpointTransport::Quic | EndpointTransport::Webtransport,
                    Some(ReplacementTransport::Native),
                    NativeActivationAudience::Public { .. }
                        | NativeActivationAudience::PrivateConsultation { .. }
                ) | (
                    EndpointTransport::Webrtc,
                    Some(ReplacementTransport::Webrtc),
                    NativeActivationAudience::Unsupported { .. }
                )
            )
            || receipt.activation_state != "ready"
            || receipt.connection_id != c.connection_id
            || receipt.generation != c.generation
            || receipt.participant_id != c.participant_id
            || receipt.membership_epoch != c.membership_epoch
            || receipt.device_id != target.device_id
            || receipt.endpoint_id != c.endpoint_id
            || receipt.replaces != issued.old
            || receipt.retained_connection_ids[0] != issued.retained
            || receipt.admitted_connection_ids[0] != c.connection_id
            || receipt.retired_connection_ids[0] != issued.old
            || boundary.operation_record_id != self.active.record
            || boundary.operation_id != issued.operation
            || boundary.source_connection_id != issued.old
            || boundary.target_connection_id != c.connection_id
            || boundary.target_generation != c.generation
            || boundary.validate().is_err()
        {
            return Err(Error::forbidden());
        }
        Ok(receipt)
    }
}

impl NativeMediaOrigin {
    pub fn confirm_runtime_successor(self: &Arc<Self>, proof: SuccessorPublication) -> Result<()> {
        let NativeMediaAdmission::Runtime(runtime) = &self.attempt else {
            return Err(Error::forbidden());
        };
        let owner = self.owner.upgrade().ok_or_else(Error::forbidden)?;
        let writer = owner
            .session_writer
            .get()
            .and_then(|s| s.durable.upgrade())
            .ok_or_else(Error::forbidden)?;
        let receipt = runtime.activated.check(&writer, proof, self)?;
        let active = &runtime.activated.active;
        // Validate the entire signed cut before publishing any part of it.
        // Hold the projection lock across the Session registry change so a
        // rejected successor can never advance a surviving receiver.
        let (mut streams, updates) = match (&runtime.private, &receipt.private_receiver_revisions) {
            (None, None) => (None, vec![]),
            (Some(pair), Some(actual)) if pair.receivers.len() == actual.len() => {
                let index = media::directory(&owner)?
                    .write()
                    .map_err(|_| Error::storage())?;
                let mut updates = Vec::new();
                for receiver in &pair.receivers {
                    if let Some(change) = receiver.prepare(&index, actual)? {
                        updates.push(change);
                    }
                }
                (Some(index), updates)
            }
            _ => return Err(Error::forbidden()),
        };
        let private = receipt
            .private_successor
            .map(|capture| (receipt.session_revision, capture));
        owner.session_offers.publish(self, private, || {
            if !owner.current()
                || !active.current()
                || active.phase.load(Ordering::Acquire) != PENDING
            {
                return Err(Error::forbidden());
            }
            active
                .topology_floor
                .set(receipt.session_revision)
                .map_err(|_| Error::forbidden())?;
            if let NativeActivationAudience::Public { streams } =
                &receipt.native_activation.audience
            {
                // Ready is what the new device itself reported, as on a
                // connection that was offered: the cut names only the streams
                // that took over a running programme, and a stream the device
                // brought of its own, such as its data stream, is not among
                // them. A cut stream that the device did not report is refused.
                let observed = super::super::reported_streams(
                    receipt
                        .physical_readiness
                        .as_ref()
                        .ok_or_else(Error::forbidden)?,
                )
                .map_err(|_| Error::forbidden())?;
                if streams
                    .iter()
                    .any(|cut| !observed.iter().any(|label| *label == cut.stream_id))
                {
                    return Err(Error::forbidden());
                }
                active
                    .ready_streams
                    .set(observed.into())
                    .map_err(|_| Error::forbidden())?;
            }
            active
                .stream_revision
                .compare_exchange(
                    0,
                    receipt.native_activation.stream_revision,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .map_err(|_| Error::forbidden())?;
            active
                .streams()?
                .confirm(receipt.native_activation.stream_revision);
            active
                .phase
                .compare_exchange(PENDING, READY, Ordering::AcqRel, Ordering::Acquire)
                .map_err(|_| Error::forbidden())?;
            if let Some(index) = streams.as_mut() {
                for (_, next) in &updates {
                    index.insert(next.connection.clone(), next.clone());
                }
            }
            Ok(())
        })?;
        drop(streams);
        for (from, next) in updates {
            owner.session_offers.audience_applied(
                self.session_id(),
                &next.connection,
                from,
                from + 1,
                &[],
            );
        }
        active.phase_changed.notify(usize::MAX);
        // Its routes can be registered as soon as Core has switched, before
        // this commit. They were refused then and would otherwise stay silent
        // until somebody else writes.
        if let Some(media) = runtime.activated.media.upgrade() {
            media.reconsider_refusals();
        }
        // A called phone beside this device asks for its routes again on the
        // next commit. The one that saved this move came just before.
        owner.store_changed(&[], true, &[]);
        Ok(())
    }
}
