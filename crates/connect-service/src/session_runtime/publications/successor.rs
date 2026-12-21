//! Complete an observation only at its original staged physical slot.
//! A historical receipt reconstructs public facts but cannot authorize media.
use super::*;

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
        let Ok(replay) = history::decode(proof.record(), record_id, &conversation, sid) else {
            tracing::error!("Committed replacement has an invalid activation receipt");
            return;
        };
        if replay.target != observation.target
            || replay.topology_revision != observation.topology
            || replay.claimed_candidate != observation.claimed_candidate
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
        }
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
        let Origin::Native(entry) = &observation.origin else {
            return None;
        };
        let origin = entry.upgrade()?;
        (origin.offer_record_id() == record
            && origin.runtime_connection_id() == observation.runtime.as_str())
        .then(|| (origin, observation.clone(), series.conversation.clone()))
    }
}
