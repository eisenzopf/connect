//! Verify the irreversible physical observation before exposing it to
//! the Session. There is no public native sequence cursor on a SIP route.
use super::{line::Line, preparation::Ready};
use crate::{
    canonical_media::{owner_adoption, owner_turn::Publication},
    session_runtime::SessionRuntime,
};
use connect_media::replace::telephone::{
    AfterCut, Confirmation, CutObservation, CutRole, Leg, Movement, Progress,
};
use connect_protocol::{
    events::ConnectionState,
    replacement_activation::{NativeActivationAudience, NativeActivationBoundary, PROFILE},
    Error, Result,
};
use connect_session_runtime::{CutAttempt, Session};
use rvoip_core::{
    adapter::ConnectionAdapter, participant::ParticipantRole,
    participant_transitions::EndpointConfirmationPolicy,
    staged_streams::ReplacementActivationScope,
};
use std::sync::Arc;

pub(crate) struct Receipt {
    pub(crate) body: String,
    pub(crate) line: Arc<Line>,
    target: ConnectionState,
    topology: u64,
}
impl Ready {
    pub(crate) fn line(&self) -> Arc<Line> {
        self.muted.audio.line.clone()
    }
    pub(crate) fn observe(
        &self,
        attempt: &CutAttempt,
        publication: &Publication,
        leg: &mut Leg,
    ) -> Result<Receipt> {
        let audio = &self.muted.audio;
        let control = &audio.control;
        let route = &control.permit.leg;
        let root = &route.pair;
        let line = &audio.line;
        let runtime = root.runtime.upgrade().ok_or_else(Error::forbidden)?;
        let prepared = root.prepared.get().ok_or_else(Error::forbidden)?;
        let expected = prepared.intent();
        let result = &publication.observed;
        let media = &result.media;
        let movement = media
            .participant_replacement
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let boundary = media
            .replacement_activation
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let revision = *media
            .receiver_revisions
            .get(&root.candidate)
            .ok_or_else(Error::forbidden)?;
        if !publication.pair.publication.is_published()
            || !prepared.is_committed()
            || movement.operation_id != line.record
            || movement.correlation_id != expected.correlation_id
            || movement.session != *audio.pending.appearance().session()
            || movement.participant != expected.participant
            || movement.membership_epoch != control.target.member.epoch()
            || movement.replaced != expected.source
            || result.replaced != movement.replaced
            || movement.admitted != root.candidate
            || result.admitted != movement.admitted
            || movement.retained != expected.retained
            || result.retained != movement.retained
            || movement.endpoint != expected.endpoint
            || movement.device != expected.device
            || movement.confirmation != expected.confirmation
            || movement.generation != audio.pending.generation()
            || movement.role != *audio.pending.appearance().role()
            || movement.revision <= expected.expected_revision
            || result.new_stream.logical.as_str() != self.muted.observed.stream_id
            || revision != self.muted.controller.revision()
            || boundary.operation() != movement.operation_id
            || boundary.source() != &movement.replaced
            || boundary.target() != &movement.admitted
            || boundary.generation() != movement.generation
            || boundary.revision() != revision
            || !matches!(
                boundary.scope(),
                ReplacementActivationScope::UnsupportedAdapter
            )
            || !boundary.streams().is_empty()
        {
            return Err(Error::forbidden());
        }
        let ParticipantRole::Custom(role) = &movement.role else {
            return Err(Error::forbidden());
        };
        let EndpointConfirmationPolicy::AnsweredDtmf { digits } = &movement.confirmation else {
            return Err(Error::forbidden());
        };
        let confirmation = Confirmation::AnsweredDtmf {
            digits: digits.clone(),
        };
        let observation = CutObservation::Published {
            attempt: attempt.clone(),
            core_committed: prepared.is_committed(),
            role: CutRole::Custom(role.clone()),
            admitted_stream_revision: Some(revision),
            movement: Movement {
                operation_id: movement.operation_id.clone(),
                session_id: movement.session.as_str().into(),
                participant_id: movement.participant.as_str().into(),
                membership_epoch: movement.membership_epoch,
                source: movement.replaced.as_str().into(),
                candidate: movement.admitted.as_str().into(),
                retained: movement.retained.as_str().into(),
                endpoint_id: movement.endpoint.as_str().into(),
                device_id: movement.device.as_str().into(),
                role: role.clone(),
                generation: movement.generation,
                participant_revision: movement.revision,
                confirmation,
            },
        };
        if !matches!(leg.cut(observation), Ok(Progress::RoutePublicationPrepared)) {
            return Err(Error::forbidden());
        }
        let commit = publication.handle.audience().commit();
        let mut confirmed = false;
        for id in commit.connections() {
            if id == &movement.replaced || id == &movement.admitted {
                continue;
            }
            if id != &movement.retained {
                // Somebody else in the call. They keep what they had, and
                // they may have hung up since.
                if !publication.kept(id) {
                    return Err(Error::forbidden());
                }
                owner_adoption::observe_other(&runtime, id, publication);
                continue;
            }
            if confirmed {
                return Err(Error::forbidden());
            }
            if let Some(phone) = root.sip.as_ref().filter(|_| root.retained.is_phone()) {
                // Core confirms the untouched controller of the kept phone.
                let (before, after) = phone
                    .observe_audience(commit)
                    .filter(|_| phone.names(id))
                    .ok_or_else(Error::forbidden)?;
                if publication.retained_before != Some(before)
                    || media.receiver_revisions.get(id) != Some(&after)
                {
                    return Err(Error::forbidden());
                }
                phone.follow(&runtime.media.store, (before, after));
                confirmed = true;
                continue;
            }
            let controller = runtime.connection_media_controller(id)?;
            let (before, after) = commit
                .revisions_for(&controller)
                .map_err(|_| Error::forbidden())?;
            runtime
                .observe_native_audio_audience_commit(id, commit)
                .map_err(|_| Error::forbidden())?;
            if controller.revision() != after
                || root.retained.origin.runtime_connection_id() != id.as_str()
            {
                return Err(Error::forbidden());
            }
            let kept = root.retained.device().map_err(|_| Error::forbidden())?;
            if kept.origin.session_offer_live().is_some() {
                let gates = crate::canonical_runtime::changed_gates(commit, id)?;
                kept.origin
                    .observe_replacement_receiver(before, after, &gates)?;
            }
            confirmed = true;
        }
        let physical = line.current()
            && route.adapter.is_connection_live(&root.candidate)
            && root.retained.live(&runtime);
        if leg.after_cut(confirmed, physical) != AfterCut::Establish {
            return Err(Error::forbidden());
        }
        let target = ConnectionState {
            connection_id: line.public.clone(),
            session_id: movement.session.as_str().into(),
            participant_id: movement.participant.as_str().into(),
            membership_epoch: movement.membership_epoch,
            endpoint_id: movement.endpoint.as_str().into(),
            device_id: movement.device.as_str().into(),
            generation: movement.generation,
            revision: 2,
            stream_revision: Some(revision),
            state: "ready".into(),
            replaces: Some(root.source.origin.connection_id().into()),
        };
        let activation = NativeActivationBoundary {
            profile: PROFILE.into(),
            operation_record_id: line.record.clone(),
            operation_id: root.operation.clone(),
            source_connection_id: root.source.origin.connection_id().into(),
            target_connection_id: line.public.clone(),
            target_generation: movement.generation,
            stream_revision: revision,
            audience: NativeActivationAudience::Unsupported {
                reason: "non-native-adapter".into(),
            },
        };
        activation.validate()?;
        let topology = root
            .expected_revision
            .checked_add(1)
            .ok_or_else(Error::forbidden)?;
        let readiness = serde_json::json!({"streams":[result.new_stream.logical.as_str()],"stream_revision":revision,"participant_revision":movement.revision});
        let body=serde_json::json!({
            "activation_state":"ready","connection_id":target.connection_id,"replaces":target.replaces,
            "admitted_connection_ids":[target.connection_id],"retired_connection_ids":[root.source.origin.connection_id()],
            "retained_connection_ids":[root.retained.origin.connection_id()],"session_revision":topology,
            "conversation_revision":null,"generation":target.generation,"participant_id":target.participant_id,
            "membership_epoch":target.membership_epoch,"endpoint_id":target.endpoint_id,"device_id":target.device_id,
            "readiness":readiness,"physical_readiness":readiness,"native_activation":activation,
        }).to_string();
        Ok(Receipt {
            body,
            line: line.clone(),
            topology,
            target,
        })
    }
    pub(crate) fn project(
        &self,
        owner: &SessionRuntime,
        session: &Session,
        receipt: &Receipt,
        publication: &Publication,
    ) -> bool {
        let audio = &self.muted.audio;
        let root = &audio.control.permit.leg.pair;
        let line = &receipt.line;
        let old = &root.source.original_view;
        let previous = &old.connection;
        if !Arc::ptr_eq(line, &audio.line) || !line.adopt(session, &receipt.target) {
            return false;
        }
        if !line.current()
            || session.topology_revision() != receipt.topology
            || owner.attached(&line.public).is_some()
            || !publication.pair.seal(session)
        {
            line.retire();
            return false;
        }
        // Keep the logical member and accepted session media only. The
        // phone has its own physical binding, no old offer or credential.
        let state = &receipt.target;
        let mut session_view = old.session.clone();
        session_view.session.topology_revision = receipt.topology;
        let projection = connect_store::PeerConnectionProjection {
            session_lifetime: Default::default(),
            session: session_view,
            connection: connect_protocol::connection_control::PreparedConnection {
                connection_id: state.connection_id.clone(),
                conversation_id: previous.conversation_id.clone(),
                session_id: state.session_id.clone(),
                participant_id: state.participant_id.clone(),
                membership_epoch: state.membership_epoch,
                endpoint_id: state.endpoint_id.clone(),
                generation: state.generation,
                revision: state.revision,
                state: state.state.clone(),
            },
            runtime_connection_id: line.connection.as_str().into(),
            device_id: state.device_id.clone(),
            endpoint_address: line.endpoint.address.clone(),
            endpoint_transport: line.endpoint.transport.clone(),
            endpoint_capabilities: line.endpoint.capabilities.clone(),
            accepted_capabilities: old.accepted_capabilities.clone(),
            presence_role: audio.control.prepared.context.role.clone(),
            offer: serde_json::json!({}),
            private_consultation: None,
            handoff_preparation: false,
            publication_suspended: false,
        };
        if line.projection.set(Arc::new(projection)).is_err() {
            line.retire();
            return false;
        }
        owner.project_owner(
            line.attachment.clone(),
            &line.public,
            &old.session.actor.identity_id,
            root.slot,
            &previous.conversation_id,
        );
        owner.project_role(
            line.attachment.clone(),
            &audio.control.prepared.context.role,
        );
        owner.project_origin(
            &line.attachment,
            root.slot,
            &previous.conversation_id,
            root.conversation_k,
            &old.session.initiator_identity,
            previous.membership_epoch,
        ) && owner.project_telephone_publication(
            root.slot,
            session,
            old,
            line,
            receipt.target.clone(),
            &line.record,
        )
    }
}
