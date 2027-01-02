//! Capture both current native owners and bind the logical participant to
//! the route account before reserving a private Core candidate.
use super::{
    control::{member, Invocation},
    permit::Permit,
    TelephoneMove,
};
use crate::canonical_media::owner_members::active;
use crate::canonical_runtime::participant_role;
use connect_media::replace::{
    live::{Preparation, SourceMedia},
    telephone as c4, Lease, OwnerConnection, ReplaceContext, ReplaceLive,
};
use connect_protocol::{Error, Result};
use rvoip_core::{
    ids::{ConnectionId, ParticipantId, SessionId},
    orchestrator::participant_control::ReplacementPhase,
    participant_transitions::{EndpointConfirmationPolicy, ParticipantReplacementMutation},
};
use std::sync::Arc;

impl TelephoneMove {
    fn preparation(&self, context: &ReplaceContext) -> Result<Arc<Preparation>> {
        let until = self.route.expires_at.min(self.pair.controller.deadline());
        let source = OwnerConnection {
            connection_id: context.source_connection_id.clone(),
            runtime_connection_id: context.source_runtime_connection_id.clone(),
            generation: context.source_generation,
        };
        let retained = OwnerConnection {
            connection_id: context.retained_connection_id.clone(),
            runtime_connection_id: context.retained_runtime_connection_id.clone(),
            generation: context.retained_generation,
        };
        let (source, retained) = match self.pair.retained.device() {
            Ok(kept) => (
                self.pair
                    .source
                    .device()
                    .map_err(|_| Error::forbidden())?
                    .project_for_replacement(&source, until),
                kept.project_for_replacement(&retained, until),
            ),
            Err(_) => {
                let (source, phone) = self
                    .pair
                    .project_incumbents(&source, &retained, until)
                    .map_err(|_| Error::forbidden())?;
                (Ok(source), Ok(phone))
            }
        };
        let source = source.map_err(|_| Error::forbidden())?;
        let retained = retained.map_err(|_| Error::forbidden())?;
        Ok(Arc::new(Preparation {
            context: context.clone(),
            caller: source.target.session.clone(),
            source_session: source.target.session.clone(),
            accepted_capabilities: source.target.accepted_capabilities.clone(),
            expires_at: source.expires_at.min(retained.expires_at).min(until),
            source: SourceMedia::Native(Box::new(source)),
            retained,
        }))
    }

    /// As for a move to a device: wait while another thread holds the state of
    /// Core's participants. Nothing is asked of Core or of the phone here.
    pub(crate) async fn observe_participants(
        &self,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Result<u64> {
        let runtime = self.current()?;
        let pair = &self.pair;
        let session = SessionId::from_string(pair.source.origin.session_id());
        #[cfg(feature = "test-support")]
        runtime
            .media
            .await_core_reservation_for_test(&pair.operation, pair.deadline, stop)
            .await?;
        runtime
            .participant_revision_until(&session, pair.deadline, stop)
            .await
    }

    /// Bind the route principal to the existing logical participant. The
    /// endpoint address is constructed only from verified provisioned data.
    pub(crate) fn reserve(
        self: &Arc<Self>,
        live: &mut ReplaceLive,
        lease: &Lease,
        generation: u64,
        stop: tokio_util::sync::CancellationToken,
        expected_revision: u64,
    ) -> Result<Invocation> {
        let permit = Arc::new(Permit {
            leg: self.clone(),
            generation,
            stop,
        });
        let runtime = permit.current()?;
        let ctx = live.context.as_ref().ok_or_else(Error::forbidden)?;
        if live.original != self.pair.original.as_str()
            || live.route.as_ref() != Some(&self.route)
            || live.origin.as_ref().is_none_or(|o| {
                o.record_id != ctx.operation_record_id
                    || o.request.operation_id != self.pair.operation
            })
        {
            return Err(Error::forbidden());
        }
        let prepared = self.preparation(ctx)?;
        live.preparation = Some(prepared.clone());
        let old = active(self.pair.source.device().map_err(|_| Error::forbidden())?)
            .map_err(|_| Error::forbidden())?;
        let destination = self.route.destination(&ctx.target_address);
        let resolved = c4::target(
            live,
            lease,
            &member(&old),
            &destination,
            chrono::Utc::now().timestamp(),
        )
        .map_err(|_| Error::forbidden())?;
        let target = crate::telephone_replacement::authority::bind_target(
            self.account.principal.clone(),
            &resolved.member.identity_id,
            &resolved.endpoint_id,
            &resolved.device_id,
            &destination,
            &old.member,
        )?;
        let session = SessionId::from_string(&ctx.session_id);
        let intent = ParticipantReplacementMutation {
            operation_id: ctx.operation_record_id.clone(),
            correlation_id: ctx.operation_record_id.clone(),
            expected_revision,
            participant: ParticipantId::from_string(&ctx.participant_id),
            source: ConnectionId::from_string(&ctx.source_runtime_connection_id),
            retained: ConnectionId::from_string(&ctx.retained_runtime_connection_id),
            replacement: self.pair.candidate.clone(),
            endpoint: target.endpoint.endpoint().clone(),
            device: target.endpoint.device().clone(),
            confirmation: EndpointConfirmationPolicy::AnsweredDtmf {
                digits: self.account.route.policy.confirmation_digits.clone(),
            },
        };
        let held = Invocation {
            permit,
            target: Arc::new(target),
            phase: ReplacementPhase::Prepare,
            intent: Arc::new(intent.clone()),
            prepared,
            resolved: Arc::new(resolved),
        };
        let pair = &self.pair;
        let handle = runtime
            .core
            .prepare_staged_device_replacement_with_held(
                &session,
                pair.credential.principal().clone(),
                intent.clone(),
                pair.deadline,
                pair.cancel.clone(),
                &held,
            )
            .map_err(|_| Error::forbidden())?;
        if handle.intent() != &intent
            || handle.cancellation().is_cancelled()
            || handle.prepared_binding().appearance().role() != &participant_role(&ctx.role)
            || handle.is_committed()
            || held.permit.current().is_err()
        {
            handle.cancel();
            return Err(Error::forbidden());
        }
        pair.prepared.set(handle).map_err(|other| {
            other.cancel();
            Error::forbidden()
        })?;
        Ok(held)
    }
}
