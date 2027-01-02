//! Project each incumbent from its own negotiated connection. The target's
//! endpoint and identity never stand in for the retained participant.
use super::{established_native::private_rtp::PrivateMove, owner_move::NativeMove, Connection};
use crate::canonical_runtime::Runtime;
use connect_media::replace::{
    live::{ConnectionProjection, NativeMedia, SessionProjection},
    target::Refusal,
    OwnerConnection,
};

impl NativeMove {
    pub(super) fn project_devices(
        &self,
        runtime: &Runtime,
        kept: &Connection,
        source: &OwnerConnection,
        retained: &OwnerConnection,
        deadline: i64,
    ) -> Result<(NativeMedia, NativeMedia), Refusal> {
        if let Some(line) = self.source.phone() {
            if line.slot() != self.slot
                || line.generation_now() != Some(source.generation)
                || !self.source.current_phone()
            {
                return Err(Refusal::forbidden());
            }
            let phone = project(
                &self.source.original_view,
                source,
                deadline,
                None,
                false,
                self.source.principal.expires_at,
            )?;
            return Ok((phone, kept.project_for_replacement(retained, deadline)?));
        }
        let device = self.source.device().map_err(|_| Refusal::forbidden())?;
        let consultation = self.private_consultation();
        let promoted = consultation.is_none()
            && PrivateMove::public_pair(runtime, device, kept, true)
                .map_err(|_| Refusal::forbidden())?;
        Ok((
            device.project_replacement_leg(source, deadline, consultation, promoted)?,
            kept.project_replacement_leg(retained, deadline, consultation, promoted)?,
        ))
    }
}

impl Connection {
    pub(crate) fn project_for_replacement(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
    ) -> Result<NativeMedia, Refusal> {
        self.project_replacement_leg(expected, deadline, None, false)
    }

    pub(super) fn project_beside_phone(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
    ) -> Result<NativeMedia, Refusal> {
        self.project_replacement_leg(expected, deadline, None, true)
    }

    fn project_replacement_leg(
        &self,
        expected: &OwnerConnection,
        deadline: i64,
        consultation: Option<&str>,
        promoted: bool,
    ) -> Result<NativeMedia, Refusal> {
        if !self
            .session_attachment()
            .is_some_and(|(_, generation)| generation == expected.generation)
        {
            return Err(Refusal::forbidden());
        }
        project(
            &self.original_view,
            expected,
            deadline,
            consultation,
            promoted,
            self.principal.expires_at,
        )
    }
}

// No physical admission accompanies this private preparation metadata.
fn project(
    actual: &connect_store::PeerConnectionProjection,
    expected: &OwnerConnection,
    deadline: i64,
    consultation: Option<&str>,
    promoted: bool,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<NativeMedia, Refusal> {
    let session = &actual.session;
    // Preserve the immutable offer for lineage. Only the projection of
    // this move may use the pair's current public audience.
    let private_consultation = actual.private_consultation.as_deref().filter(|_| !promoted);
    if expected.runtime_connection_id != actual.runtime_connection_id
        || expected.connection_id != actual.connection.connection_id
        || actual.connection.membership_epoch != session.actor.membership_epoch
        || actual.connection.participant_id != session.actor.participant_id
        || private_consultation.is_some_and(|original| Some(original) != consultation)
        || actual.handoff_preparation
        || actual.publication_suspended
    {
        return Err(Refusal::forbidden());
    }
    let until = expires_at.ok_or_else(Refusal::forbidden)?.timestamp();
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
