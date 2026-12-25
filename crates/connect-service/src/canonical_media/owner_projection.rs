//! Project each incumbent from its own negotiated connection. The target's
//! endpoint and identity never stand in for the retained participant.
use super::{established_native::private_rtp::PrivateMove, owner_move::NativeMove, Connection};
use connect_media::replace::{
    live::{ConnectionProjection, NativeMedia, SessionProjection},
    target::Refusal,
    OwnerConnection,
};

impl NativeMove {
    pub(crate) fn project_incumbents(
        &self,
        source: &OwnerConnection,
        retained: &OwnerConnection,
        deadline: i64,
    ) -> Result<(NativeMedia, NativeMedia), Refusal> {
        let runtime = self.current().map_err(|_| Refusal::forbidden())?;
        let consultation = self.private_consultation();
        let promoted = consultation.is_none()
            && PrivateMove::public_pair(&runtime, &self.source, &self.retained, true)
                .map_err(|_| Refusal::forbidden())?;
        let store = &runtime.media.store;
        let legs = [self.source.seated(store)?, self.retained.seated(store)?];
        Ok((
            self.source.project_replacement_leg(
                source,
                deadline,
                consultation,
                promoted,
                legs[0],
            )?,
            self.retained.project_replacement_leg(
                retained,
                deadline,
                consultation,
                promoted,
                legs[1],
            )?,
        ))
    }
}

impl Connection {
    /// For a move to a phone. A device that ever waited for a handoff stays
    /// refused here, also once it has the call: that move has no test yet.
    pub(crate) fn project_for_replacement(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
    ) -> Result<NativeMedia, Refusal> {
        self.project_replacement_leg(expected, deadline, None, false, false)
    }

    /// The view kept from the day a device connected still says that it
    /// waits for a handoff. Whether it has the call by now is the Store's to
    /// say, and a device that still waits moves nowhere.
    fn seated(&self, store: &connect_store::Store) -> Result<bool, Refusal> {
        if !self.original_view.handoff_preparation {
            return Ok(false);
        }
        match store.native_connection_waits_for_handoff(&self.origin) {
            Ok(false) => Ok(true),
            _ => Err(Refusal::forbidden()),
        }
    }

    fn project_replacement_leg(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
        consultation: Option<&str>,
        promoted: bool,
        seated: bool,
    ) -> Result<NativeMedia, Refusal> {
        let actual = &self.original_view;
        let session = &actual.session;
        // Preserve the immutable offer for lineage. Only the projection of
        // this move may use the pair's current public audience.
        let private_consultation = actual.private_consultation.as_deref().filter(|_| !promoted);
        if expected.runtime_connection_id != actual.runtime_connection_id
            || expected.connection_id != actual.connection.connection_id
            || !self
                .session_attachment()
                .is_some_and(|(_, generation)| generation == expected.generation)
            || actual.connection.membership_epoch != session.actor.membership_epoch
            || actual.connection.participant_id != session.actor.participant_id
            || private_consultation.is_some_and(|original| Some(original) != consultation)
            || (actual.handoff_preparation && !seated)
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
                private_consultation: private_consultation.map(str::to_owned),
                handoff_preparation: actual.handoff_preparation && !seated,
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
