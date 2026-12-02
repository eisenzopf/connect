use super::*;
use connect_protocol::Error;
use rvoip_core::{
    ids::{ConversationId, ParticipantId},
    orchestrator::Orchestrator,
};
use std::sync::TryLockError;

impl Policy {
    pub(crate) fn with_native_registration_writers_for_test<T>(
        &self,
        core: &Orchestrator,
        [publisher, recipient]: [&ConnectionId; 2],
        sends: [u16; 2],
        receives: [u16; 2],
        hold: impl FnOnce() -> T,
    ) -> connect_protocol::Result<T> {
        if publisher == recipient {
            return Err(Error::forbidden());
        }
        let source = self.entry(publisher).map_err(|_| Error::forbidden())?;
        let target = self.entry(recipient).map_err(|_| Error::forbidden())?;
        if source.origin.conversation_id() != target.origin.conversation_id()
            || source.origin.session_id() != target.origin.session_id()
        {
            return Err(Error::forbidden());
        }
        let source_routes = source
            .established_quic
            .as_ref()
            .filter(|bindings| bindings.is_ordinary())
            .ok_or_else(|| established_preparation_error(StreamControlError::NotReady))?;
        let target_routes = target
            .established_quic
            .as_ref()
            .filter(|bindings| bindings.is_ordinary())
            .ok_or_else(|| established_preparation_error(StreamControlError::NotReady))?;
        let session = SessionId::from_string(source.origin.session_id());
        let selected = core
            .try_selected_rtp_pair(&session, recipient, publisher)
            .map_err(core_rtp_metadata_error)
            .map_err(established_preparation_error)?;

        // Core's metadata reads have ended. Exclude the two real installed-route
        // writers in stable order, then check the same immutable packet epochs
        // actual RTP uses. Neither check prepares or refreshes a route.
        let (first, second) = if publisher < recipient {
            (source_routes, target_routes)
        } else {
            (target_routes, source_routes)
        };
        let _first = first.routes.try_lock().map_err(writer_error)?;
        let _second = second.routes.try_lock().map_err(writer_error)?;
        for ((medium, send), receive) in [Medium::Audio, Medium::Video]
            .into_iter()
            .zip(sends)
            .zip(receives)
        {
            let mut ports = selected
                .iter()
                .filter(|edge| {
                    edge.source.binding.negotiated.requested.medium == medium
                        && edge.target.binding.negotiated.requested.medium == medium
                })
                .peekable();
            if ports.peek().is_none() {
                return Err(established_preparation_error(StreamControlError::NotReady));
            }
            let edge = ports
                .find(|edge| {
                    edge.source.connection == *publisher
                        && edge.target.connection == *recipient
                        && edge.source.transport == Transport::Quic
                        && edge.target.transport == Transport::Quic
                        && edge.source.binding.stream_local_id == send
                        && edge.target.binding.stream_local_id == receive
                        && edge.source.binding.connection_generation == source.origin.generation()
                        && edge.target.binding.connection_generation == target.origin.generation()
                        && !edge.source.is_retired()
                        && !edge.target.is_retired()
                })
                .ok_or_else(Error::forbidden)?;
            let ingress = &edge.source.binding;
            let incoming = MediaSource {
                conversation: ConversationId::from_string(source.origin.conversation_id()),
                session: session.clone(),
                connection: publisher.clone(),
                participant: ParticipantId::from_string(source.origin.participant_id()),
                membership_epoch: source.origin.membership_epoch(),
                connection_generation: ingress.connection_generation,
                logical_id: ingress.negotiated.requested.logical_id.clone(),
                transport_id: ingress.transport_id.clone(),
                stream_generation: ingress.generation,
            };
            source_routes
                .admit(None, None, edge.source.transport, ingress)
                .map_err(established_preparation_error)?;
            target_routes
                .admit(
                    Some(&incoming),
                    Some(&source.origin),
                    edge.target.transport,
                    &edge.target.binding,
                )
                .map_err(established_preparation_error)?;
        }
        Ok(hold())
    }
}

fn writer_error<T>(error: TryLockError<T>) -> Error {
    match error {
        TryLockError::WouldBlock => established_preparation_error(StreamControlError::MetadataBusy),
        TryLockError::Poisoned(_) => Error::storage(),
    }
}
