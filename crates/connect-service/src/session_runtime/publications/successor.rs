//! Complete an observation only at its original staged physical slot.
//! A historical receipt reconstructs public facts but cannot authorize media.
use super::*;
use crate::canonical_media::Connection;
use connect_protocol::native_audience::AudienceStreamState;
use rvoip_core::staged_streams::StreamController;

pub(crate) fn retained_receipt(
    origin: &connect_store::RetainedOrigin,
    before: u64,
    after: u64,
) -> serde_json::Value {
    serde_json::json!({
        "connection_id": origin.connection_id(),
        "runtime_connection_id": origin.runtime_connection_id(),
        "generation": origin.generation(),
        "before": before,
        "after": after,
    })
}

/// Only weak physical references cross the journal boundary. Neither the
/// pending publication nor a later replay can keep this receiver alive.
pub(crate) struct RetainedReceiver {
    entry: Weak<Connection>,
    controller: Weak<StreamController>,
    receipt: serde_json::Value,
    before: u64,
    after: u64,
    gates: Vec<AudienceStreamState>,
}

impl RetainedReceiver {
    pub(crate) fn stage(
        entry: &Arc<Connection>,
        controller: &Arc<StreamController>,
        before: u64,
        after: u64,
        gates: Vec<AudienceStreamState>,
    ) -> Arc<Self> {
        Arc::new(Self {
            entry: Arc::downgrade(entry),
            controller: Arc::downgrade(controller),
            receipt: retained_receipt(&entry.origin.clone().into(), before, after),
            before,
            after,
            gates,
        })
    }

    fn live(&self) -> bool {
        self.entry
            .upgrade()
            .is_some_and(|entry| entry.origin.session_offer_live() == Some(true))
    }

    fn publish(&self) -> Result<()> {
        let entry = self.entry.upgrade().ok_or_else(Error::forbidden)?;
        let controller = self.controller.upgrade().ok_or_else(Error::forbidden)?;
        if controller.revision() != self.after
            || entry.physical_retirement.peer_ended()
            || entry.origin.session_offer_live().is_none()
        {
            return Err(Error::forbidden());
        }
        // Store finds the signer registered now on this same physical lease,
        // and checks the original revision under the control slot. Never
        // retarget by a public ID.
        entry
            .origin
            .observe_replacement_receiver(self.before, self.after, &self.gates)
    }
}

impl Publications {
    pub(in crate::session_runtime) fn activate(
        &self,
        sid: &str,
        record_id: &str,
        proof: connect_durable::SuccessorPublication,
    ) {
        let Some((origin, observation, conversation)) = self.pending_origin(sid, record_id) else {
            return;
        };
        let Origin::Native(_, retained) = &observation.origin else {
            return;
        };
        let Ok((replay, receiver)) =
            history::decode_with_receiver(proof.record(), record_id, &conversation, sid)
        else {
            tracing::error!("Committed replacement has an invalid activation receipt");
            return;
        };
        if replay.target != observation.target
            || replay.topology_revision != observation.topology
            || replay.claimed_candidate != observation.claimed_candidate
            || receiver.as_ref() != retained.as_ref().map(|r| &r.receipt)
        {
            tracing::error!("Committed replacement does not match the physical publication");
            return;
        }
        if let Err(error) = origin.confirm_runtime_successor(proof) {
            // Losing the physical lease after commit cannot roll back a cut
            // or authorize a different attachment.
            tracing::debug!(
                ?error,
                "Committed replacement has no current physical owner"
            );
            return;
        }
        // A rolled-back writer cannot provide a consumable proof. Keep the
        // snapshot fence until the same confirmed job projects its survivor.
        if let Some(receiver) = retained {
            if let Err(error) = receiver.publish() {
                if receiver.live() {
                    tracing::error!(
                        code = error.code,
                        "A completed move left the other person's stream revision behind"
                    );
                } else {
                    tracing::debug!(?error, "Committed replacement lost its retained receiver");
                }
            }
        }
    }

    /// This registration is only a physical identity. It must never count as
    /// public flow, or survive the owning process.
    pub(in crate::session_runtime) fn pending_registration(
        &self,
        sid: &str,
        record: &str,
        public: &str,
        generation: u64,
    ) -> Option<(ConnectionId, u64)> {
        let published = self.0.lock().ok()?;
        let series = published.sessions.get(sid)?;
        let cut = series.cuts.get(*series.pending.get(record)?)?;
        (!series.closed
            && matches!(cut.origin, Origin::Native(..))
            && cut.target.connection_id == public
            && cut.target.generation == generation
            && cut.target.state == "ready")
            .then(|| (cut.runtime.clone(), cut.generation))
    }

    fn pending_origin(
        &self,
        sid: &str,
        record: &str,
    ) -> Option<(Arc<NativeMediaOrigin>, Observation, String)> {
        let published = self.0.lock().ok()?;
        let series = published.sessions.get(sid)?;
        if series.closed {
            return None;
        }
        let observation = series.cuts.get(*series.pending.get(record)?)?;
        let Origin::Native(entry, _) = &observation.origin else {
            return None;
        };
        let origin = entry.upgrade()?;
        (origin.offer_record_id() == record
            && origin.runtime_connection_id() == observation.runtime.as_str())
        .then(|| (origin, observation.clone(), series.conversation.clone()))
    }
}
