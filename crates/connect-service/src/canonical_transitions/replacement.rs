//! Command admission and replay. The signed path retains its classification
//! with the exact new grant. HTTP holds the corresponding operation guard
//! through dispatch and response. Neither path rebinds an old media source.
use super::*;
use crate::canonical_runtime::Runtime;
use crate::peer_authority::Grant;
use crate::session_runtime::{
    replace::observation::{ReplacementObservation, RuntimeObservation},
    replace_submit::{Admission, Caller},
    replace_wiring::ServiceReplacer,
};
use connect_protocol::provisioning::EndpointTransport;
use connect_store::{
    AuthorityWait, RuntimeController, RuntimeControllerMembership, RuntimeCredentialWitness,
    RuntimeOperationGuard, VerifiedEndpoint,
};
use rvoip_core::ids::ConnectionId;
use std::sync::Arc;

pub(crate) enum CommandSource {
    Replay(ReplacementObservation),
    Status(RuntimeObservation),
    Controller(RuntimeController),
}

/// The destination may be native or an installed SIP route. Both projected
/// public IDs and actual Core incumbents are checked again during capture.
pub(crate) fn controller(
    runtime: &Runtime,
    admission: &Admission,
) -> Result<Option<RuntimeController>> {
    let submit = &admission.submit;
    let request = submit.scope.request.as_ref().ok_or_else(Error::forbidden)?;
    let destination = runtime.replacement_destination(&request.intent)?;
    let target = destination.endpoint;
    let candidate = destination.provisional.map(|pending| pending.offer.clone());
    if !matches!(
        target.transport,
        EndpointTransport::Quic
            | EndpointTransport::Webtransport
            | EndpointTransport::Webrtc
            | EndpointTransport::Telephone
    ) {
        return Ok(None);
    }
    let scope = submit.authority.as_ref().ok_or_else(Error::forbidden)?;
    let kept = submit
        .scope
        .retained
        .as_ref()
        .ok_or_else(Error::forbidden)?;
    let pair = RuntimeController {
        source: runtime.move_origin(
            &request.session_id,
            &ConnectionId::from_string(submit.old.as_str()),
        )?,
        retained: runtime
            .media
            .retained_origin(&ConnectionId::from_string(kept.as_str()))?,
        target,
        candidate,
        tenant: submit.key.tenant.clone(),
        durable_keys: (submit.key.keys.tenant, submit.key.keys.principal),
        initiator: scope.initiator_identity.clone(),
        retained_owner: scope.retained_identity.clone(),
    };
    if pair.source.participant_id() != scope.actor_participant_id
        || pair.source.membership_epoch() != scope.actor_epoch
    {
        return Err(Error::forbidden());
    }
    Ok(Some(pair))
}

pub(super) fn signed<'a>(
    authority: Option<&'a StoreInvocationAuthority>,
    caller: &Caller,
    command: &TransitionCommand,
) -> Result<Option<&'a Grant>> {
    caller.require_current_replace()?;
    let Some(authority) = authority else {
        return Ok(None);
    };
    let grant = authority
        .guard::<Arc<Grant>>()
        .ok_or_else(Error::forbidden)?;
    let record = grant.proof.controller_record(&caller.credential, command)?;
    let expected = match grant.replacement.as_deref() {
        Some(CommandSource::Replay(replay)) => Some(replay.scope.record.as_str()),
        Some(CommandSource::Status(_)) => return Err(Error::forbidden()),
        _ => None,
    };
    if record != expected {
        return Err(Error::forbidden());
    }
    Ok(Some(grant))
}

pub(super) async fn replay(
    runtime: &Runtime,
    replacer: &Arc<ServiceReplacer>,
    peer: Option<&Grant>,
    caller: &Caller,
    command: &TransitionCommand,
    http_guard: &mut Option<RuntimeOperationGuard>,
) -> Result<Option<OperationRecord>> {
    let key = caller.key(&command.operation_id)?;
    if let Some(grant) = peer {
        let Some(CommandSource::Replay(replay)) = grant.replacement.as_deref() else {
            return Ok(None);
        };
        let permitted = grant
            .proof
            .replacement_record()
            .ok_or_else(Error::forbidden)?;
        let record = replacer.replay_record(replay, &key, command, permitted);
        grant.proof.controller_record(&caller.credential, command)?;
        if !grant.proof.current() {
            return Err(Error::forbidden());
        }
        return record.map(Some);
    }
    let credential = caller.credential.clone();
    let until = caller.expires_at.ok_or_else(Error::forbidden)?;
    let store = runtime.media.store.clone();
    let replacer = replacer.clone();
    let command = command.clone();
    let wait = AuthorityWait::new(std::time::Duration::from_secs(2));
    let _cancel = wait.cancel_on_drop();
    let replay = tokio::task::spawn_blocking(move || {
        let Some(replay) = replacer.command_replay(&key, &command)? else {
            return Ok::<_, Error>(None);
        };
        let guard =
            store.admit_runtime_replay(&credential, until, &command, &replay.scope, &wait)?;
        let record = replacer.replay_record(&replay, &key, &command, guard.replacement_record());
        Ok(Some((record, guard)))
    })
    .await
    .map_err(|_| Error::storage())??;
    let Some((record, guard)) = replay else {
        return Ok(None);
    };
    if !guard.current() {
        return Err(Error::forbidden());
    }
    *http_guard = Some(guard);
    record.map(Some)
}

pub(super) struct AdmissionGuard {
    credential: RuntimeCredentialWitness,
    native: Option<(Arc<RuntimeControllerMembership>, Arc<VerifiedEndpoint>)>,
    route: Option<RuntimeCredentialWitness>,
    from_phone: Option<Arc<crate::canonical_media::owner_move::NativeMove>>,
}

impl AdmissionGuard {
    pub(super) fn check(&self, peer: Option<&Grant>) -> Result<()> {
        if !self.credential.current()
            || self.route.as_ref().is_some_and(|pin| !pin.current())
            || self
                .from_phone
                .as_ref()
                .is_some_and(|plan| !plan.source.current_phone())
            || peer.is_some_and(|g| !g.proof.current())
            || self
                .native
                .as_ref()
                .is_some_and(|(session, endpoint)| !session.current() || endpoint.withdrawn())
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

pub(super) async fn capture(
    runtime: &Arc<Runtime>,
    peer: Option<&Grant>,
    direct: Option<&connect_store::PeerAuthorityGuard>,
    caller: &Caller,
    command: &TransitionCommand,
    admission: &mut Admission,
) -> Result<AdmissionGuard> {
    let binding = caller.binding.as_ref().ok_or_else(Error::forbidden)?;
    let store = &runtime.media.store;
    let credential = binding.runtime_controller_witness(store.clone()).await?;
    let pair = if let Some(grant) = peer {
        match grant.replacement.as_deref() {
            Some(CommandSource::Controller(pair)) => Some(pair),
            None => None,
            Some(CommandSource::Replay(_) | CommandSource::Status(_)) => {
                return Err(Error::forbidden())
            }
        }
    } else {
        None
    };
    let pair = pair.or_else(|| direct.and_then(|proof| proof.replacement_pair()));
    let http = if peer.is_none() && direct.is_none() {
        controller(runtime, admission)?
    } else {
        None
    };
    let pair = pair.or(http.as_ref());
    let native = pair
        .map(|p| {
            store
                .runtime_controller_membership(&binding.actor, command, p)
                .map(|generation| (Arc::new(generation), p.target.clone()))
        })
        .transpose()?;
    crate::canonical_media::owner_move::NativeMove::capture(
        runtime,
        binding,
        credential.clone(),
        native.as_ref().map(|(membership, _)| membership.clone()),
        admission,
    )
    .await?;
    match (pair, admission.submit.scope.source_pair()) {
        (Some(pair), Some(plan))
            if pair.source.same(&plan.source.origin)
                && pair.retained.same(&plan.retained.origin)
                && Arc::ptr_eq(&pair.target, &plan.endpoint)
                && match (&pair.candidate, &plan.provisional) {
                    (None, None) => true,
                    (Some(expected), Some(actual)) => Arc::ptr_eq(expected, &actual.offer),
                    _ => false,
                } => {}
        (None, None) => {}
        _ => return Err(Error::forbidden()),
    }
    let route = admission
        .submit
        .scope
        .telephone
        .as_ref()
        .map(|leg| leg.account.witness.clone());
    let guard = AdmissionGuard {
        from_phone: admission
            .submit
            .scope
            .native
            .as_ref()
            .filter(|p| p.source.origin.installed().is_some())
            .cloned(),
        credential,
        native,
        route,
    };
    guard.check(peer)?;
    // Only a current controller witness proves an open, started Session
    // outside reconnect grace. Replay resolved before this admission.
    if guard.native.is_some() {
        admission.grant.engagement = connect_session_runtime::SessionEngagement::Active;
    }
    Ok(guard)
}
