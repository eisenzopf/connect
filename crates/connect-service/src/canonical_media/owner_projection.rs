//! Project each incumbent from its own negotiated connection. The target's
//! endpoint and identity never stand in for the retained participant.
use super::Connection;
use connect_media::replace::{
    live::{ConnectionProjection, NativeMedia, SessionProjection},
    target::Refusal,
    OwnerConnection,
};

impl Connection {
    pub(crate) fn project_for_replacement(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
    ) -> Result<NativeMedia, Refusal> {
        self.project_replacement_leg(expected, deadline, None)
    }

    pub(crate) fn project_replacement_leg(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
        consultation: Option<&str>,
    ) -> Result<NativeMedia, Refusal> {
        let actual = &self.original_view;
        let session = &actual.session;
        if expected.runtime_connection_id != actual.runtime_connection_id
            || expected.connection_id != actual.connection.connection_id
            || !self
                .owner_attachment
                .get()
                .is_some_and(|(_, generation)| *generation == expected.generation)
            || actual.connection.membership_epoch != session.actor.membership_epoch
            || actual.connection.participant_id != session.actor.participant_id
            || actual
                .private_consultation
                .as_deref()
                .is_some_and(|original| Some(original) != consultation)
            || actual.handoff_preparation
            || actual.publication_suspended
        {
            return Err(Refusal::forbidden());
        }
        let until = self
            .principal
            .expires_at
            .ok_or_else(Refusal::forbidden)?
            .timestamp();
        Ok(NativeMedia {
            target: ConnectionProjection {
                session: SessionProjection {
                    session: session.session.clone(),
                    actor: session.actor.clone(),
                    conversation_revision: session.conversation_revision,
                    present: session.present,
                },
                connection: actual.connection.clone(),
                runtime_connection_id: actual.runtime_connection_id.clone(),
                device_id: actual.device_id.clone(),
                endpoint_address: actual.endpoint_address.clone(),
                endpoint_transport: actual.endpoint_transport.clone(),
                endpoint_capabilities: actual.endpoint_capabilities.clone(),
                accepted_capabilities: actual.accepted_capabilities.clone(),
                presence_role: actual.presence_role.clone(),
                offer: actual.offer.clone(),
                private_consultation: actual.private_consultation.clone(),
                handoff_preparation: actual.handoff_preparation,
                publication_suspended: actual.publication_suspended,
            },
            source: None,
            snapshot_stamp: None,
            packet_epoch: None,
            // Allocation proves no right to subscribe. Route grants are
            // acquired separately by the owner for a specific source.
            permits_subscriptions: false,
            expires_at: deadline.min(until),
        })
    }
}
