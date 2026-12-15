//! End is positive only after the custodian removed this physical entry
//! and this turn retired its exact attachment. A cut still in flight can
//! defer the detach; such an outcome never becomes a success receipt.
use super::*;
use connect_session_runtime::{
    connection::{ConnectionFact, ConnectionState, EndpointId},
    AttachmentState, ParticipantId,
};
use connect_store::ControlOrigin;

fn retired(reference: &ControlOrigin) -> Option<ConnectionFact> {
    let previous = reference.predecessor.as_deref()?;
    if reference.revision != 2
        || reference.generation < 2
        || previous == reference.connection_id
        || reference.record_id.is_empty()
        || reference.device_id.is_empty()
        || reference.membership_epoch == 0
    {
        return None;
    }
    Some(ConnectionFact {
        connection: ConnectionId::new(reference.connection_id.as_str()).ok()?,
        participant: ParticipantId::new(reference.participant_id.as_str()).ok()?,
        membership_epoch: reference.membership_epoch,
        endpoint: EndpointId::new(reference.endpoint_id.as_str()).ok()?,
        generation: reference.generation.checked_add(1)?,
        revision: reference.revision.checked_add(1)?,
        state: ConnectionState::Retired,
        replaces: Some(ConnectionId::new(previous).ok()?),
        stream_revision: None,
    })
}

impl SessionRuntime {
    pub(crate) fn release_successor(
        &self,
        slot: SlotRef,
        runtime: &ConnectionId,
        generation: u64,
        reference: &ControlOrigin,
    ) -> Option<ConnectionFact> {
        let fact = retired(reference)?;
        self.apply_turn(slot, |session| {
            if !session.attachment(runtime).is_some_and(|attached| {
                attached.generation == generation
                    && attached.state == AttachmentState::Active
                    && attached.participant == fact.participant
                    && attached.membership_epoch == fact.membership_epoch
            }) {
                return (None, Vec::new());
            }
            {
                let mut owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
                let current = owners.by_public.get(fact.connection.as_str()) == Some(runtime)
                    && owners.by_runtime.get(runtime).is_some_and(|projected| {
                        projected.slot == slot
                            && projected.public.as_ref() == fact.connection.as_str()
                            && Some(projected.conversation.as_ref()) == session.conversation()
                            && projected
                                .origin
                                .as_ref()
                                .is_some_and(|(_, epoch)| *epoch == fact.membership_epoch)
                    });
                if !current || !owners.remove(slot, runtime) {
                    return (None, Vec::new());
                }
            }
            let effects = session.detach_device(runtime);
            let complete = session
                .attachment(runtime)
                .is_some_and(|a| a.state == AttachmentState::Retired && a.generation != generation);
            (complete.then_some(fact), effects)
        })
        .ok()
        .flatten()
    }
}
