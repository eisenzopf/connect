//! Classify on owner state before the Store's general Operation dispatch.
//! Neither routing metadata nor a public record ID grants permission.
use super::*;
use crate::canonical_runtime::Runtime;
use crate::canonical_transitions::{controller, CommandSource};
use crate::session_runtime::replace::observation::RuntimeObservation;
use crate::session_runtime::{
    replace_submit::{Caller, Named},
    replace_wiring::ServiceReplacer,
};
use connect_protocol::transitions::TransitionIntent;
use connect_protocol::{transitions::OperationAction, Error, Result};
use connect_store::RuntimeOperationGuard;

impl Grant {
    /// Preserve the exact signed request for the post-join authorization.
    /// No peer or Store scope guard is retained over the physical wait.
    pub(crate) fn session_end_input(
        &self,
        credential: &str,
        request: &connect_protocol::session_control::Request,
    ) -> Result<(
        PeerAuthorityRequest,
        Option<&crate::session_runtime::ending::Observation>,
    )> {
        if self.request.credentials.last().map(String::as_str) != Some(credential)
            || !matches!(&self.request.command, PeerCommand::SessionControl(held) if held == request)
            || !matches!(
                request.action,
                connect_protocol::session_control::Action::End { .. }
            )
            || self.proof.rejected_session_control()
            || !self.proof.current()
        {
            return Err(Error::forbidden());
        }
        let replay = match self.replacement.as_deref() {
            Some(CommandSource::Status(RuntimeObservation::SessionEnd(saved)))
                if self.proof.session_end_record() == Some(saved.scope.record.as_str()) =>
            {
                saved.scope.retry(request)?;
                Some(saved.as_ref())
            }
            None if self.proof.session_end_record().is_none() => None,
            _ => return Err(Error::forbidden()),
        };
        Ok((self.request.clone(), replay))
    }

    pub(crate) fn session_control_replay(
        &self,
        credential: &str,
        input: &connect_protocol::native_streams::Intent,
    ) -> Result<Option<&crate::session_runtime::offer_journal::Observation>> {
        if self.request.credentials.last().map(String::as_str) != Some(credential)
            || !matches!(&self.request.command,PeerCommand::NativeStream(intent) if input==intent)
            || !self.proof.current()
        {
            return Err(Error::forbidden());
        }
        match self.replacement.as_deref() {
            Some(CommandSource::Status(RuntimeObservation::Offer(held)))
                if self.proof.offer_record() == Some(held.scope.record.as_str()) =>
            {
                // A cold grant already checked the normalized wire digest
                // against the sealed parent during its acceptance read.
                if held.scope.audience.is_some() {
                    held.scope.require_control(input)?;
                }
                Ok(Some(held))
            }
            None if self.proof.offer_record().is_some() => Ok(None),
            _ => Err(Error::forbidden()),
        }
    }
    /// A held get cannot authorize a cancel on the same record or a claim
    /// with different assertions. The signed invocation selected both.
    pub(crate) fn runtime_status(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
    ) -> Result<Option<&RuntimeObservation>> {
        match self.replacement.as_deref() {
            Some(CommandSource::Status(original))
                if self.request.credentials.last().map(String::as_str) == Some(credential)
                    && matches!(&self.request.command, PeerCommand::Operation(held) if held == claim) =>
            {
                Ok(Some(original))
            }
            Some(_) => Err(Error::forbidden()),
            None => Ok(None),
        }
    }
}

fn status(
    replacer: &ServiceReplacer,
    binding: &StoreCredentialBinding,
    claim: &PeerOperationClaim,
) -> Result<Option<(RuntimeObservation, Option<PeerOperationClaim>)>> {
    let caller = Caller::of(binding.credential_id(), binding);
    if caller.keys.is_none() {
        return Ok(None);
    }
    let held = replacer.decision_target(&caller, claim)?;
    let claim = held.as_ref().unwrap_or(claim);
    let operation = match &claim.action {
        OperationAction::Get { operation_id } => operation_id,
        OperationAction::Cancel {
            target_operation_id,
            ..
        } => target_operation_id,
        OperationAction::Reconcile {
            target_operation_id,
            ..
        } => target_operation_id,
    };
    let Some(observation) = replacer.classify_operation(&caller.key(operation)?)? else {
        // A recorded decision never falls through to a different owner.
        return if held.is_some() {
            Err(Error::forbidden())
        } else {
            Ok(None)
        };
    };
    // Neither runtime command supports manual reconciliation. In particular
    // a colliding legacy name cannot grant access to this runtime original.
    match &observation {
        RuntimeObservation::SessionEnd(end) => end.scope.operation(claim)?,
        RuntimeObservation::Offer(offer) => {
            offer.scope.operation(claim)?;
        }
        RuntimeObservation::Replacement(original) => {
            let resources = &original.scope;
            caller.authorize_status(
                claim,
                &Named {
                    conversation_id: Some(resources.conversation.clone()),
                    session_id: Some(resources.session.clone()),
                    connection_id: Some(resources.source.clone()),
                    expected_revision: None,
                },
            )?;
        }
    }
    Ok(Some((observation, held)))
}

pub(super) fn admit(
    store: &Store,
    runtime: Option<&Runtime>,
    request: &PeerAuthorityRequest,
    credentials: &[ValidatedBearer],
    wait: &AuthorityWait,
) -> Result<(PeerAuthorityGuard, Option<Box<CommandSource>>)> {
    let replacer = runtime.and_then(|r| r.replacer.get()).map(Arc::as_ref);
    let binding = || {
        let credential = credentials.last().ok_or_else(Error::forbidden)?;
        let id = credential
            .token_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let meta = if matches!(request.command, PeerCommand::NativeStream(_)) {
            store.session_control_metadata(id, request, wait)?
        } else {
            store.runtime_credential_metadata(id, wait)?
        };
        StoreCredentialBinding::from_metadata(&meta, credential)
    };
    // Signed commands and status lookups use the same live Session owner
    // as HTTP. A matching original cannot fall through to a different
    // owner when its issuer no longer has authority.
    if let (PeerCommand::Operation(claim), Some(runtime)) = (&request.command, runtime) {
        let identity = credentials
            .last()
            .ok_or_else(Error::forbidden)?
            .principal
            .subject
            .as_str();
        let operation = match &claim.action {
            OperationAction::Get { operation_id } => operation_id,
            OperationAction::Cancel {
                target_operation_id,
                ..
            }
            | OperationAction::Reconcile {
                target_operation_id,
                ..
            } => target_operation_id,
        };
        if let Some(record) = runtime.close_operation(identity, operation, claim)? {
            return Ok((
                store.admit_runtime_session_status(request, identity, &record, wait)?,
                None,
            ));
        }
        let observed = match runtime.codec_book.route(identity, operation)? {
            Some(route) => Some(route.admission_record()?),
            None => runtime.session_operation(identity, operation),
        };
        if let Some(record) = observed {
            return Ok((
                store.admit_runtime_session_status(request, identity, &record, wait)?,
                None,
            ));
        }
    }
    let source = match (&request.command, replacer) {
        (PeerCommand::SessionControl(_), _) => {
            return Ok((store.admit_peer_authority(request, wait)?, None))
        }
        (PeerCommand::NativeStream(intent), Some(replacer))
            if matches!(
                intent.command,
                connect_protocol::native_streams::Command::End
                    | connect_protocol::native_streams::Command::Advertise
                    | connect_protocol::native_streams::Command::Subscribe
                    | connect_protocol::native_streams::Command::Unsubscribe
            ) || intent.local_update()
                || intent.codec_update() =>
        {
            let binding = binding()?;
            let caller = Caller::of(binding.credential_id(), &binding);
            if caller.keys.is_some() {
                let observed = replacer.classify_operation(&caller.key(&intent.operation_id)?)?;
                let prior = match &observed {
                    Some(RuntimeObservation::Offer(offer)) => Some(&offer.scope),
                    Some(_) => return Err(Error::forbidden()),
                    None => None,
                };
                // A different verb cannot replay the original. Authenticate the
                // refusal directly, without taking a replay grant first.
                if let Some(original) =
                    prior.filter(|prior| prior.command.name() != intent.command.name())
                {
                    let denial = store.admit_session_control_conflict(request, wait, original)?;
                    return Ok((denial, None));
                }
                match store.admit_session_control_peer(request, wait, prior) {
                    Ok(Some(proof)) => {
                        return Ok((
                            proof,
                            observed.map(|prior| Box::new(CommandSource::Status(prior))),
                        ))
                    }
                    Ok(None) => {}
                    Err(error) if error.code == "conflict" && prior.is_some() => {
                        let original = prior.ok_or_else(Error::forbidden)?;
                        let denial =
                            store.admit_session_control_conflict(request, wait, original)?;
                        return Ok((denial, None));
                    }
                    Err(error) => return Err(error),
                }
            }
            None
        }
        (PeerCommand::Operation(claim), Some(replacer)) => {
            if let Some((observation, target)) = status(replacer, &binding()?, claim)? {
                // Store authority belongs to the target. Grant::runtime_status
                // still binds the unmodified signed decision request.
                let scoped;
                let request = if let Some(target) = target {
                    scoped = PeerAuthorityRequest {
                        command: PeerCommand::Operation(target),
                        ..request.clone()
                    };
                    &scoped
                } else {
                    request
                };
                let proof = match &observation {
                    RuntimeObservation::SessionEnd(end) => {
                        store.admit_runtime_end_peer(request, wait, &end.scope)
                    }
                    RuntimeObservation::Offer(offer) => {
                        store.admit_runtime_offer_peer(request, wait, &offer.scope)
                    }
                    RuntimeObservation::Replacement(original) => {
                        store.admit_runtime_peer(request, wait, &original.scope)
                    }
                }?;
                return Ok((proof, Some(Box::new(CommandSource::Status(observation)))));
            }
            None
        }
        (PeerCommand::Transition(command), Some(replacer))
            if matches!(command.intent, TransitionIntent::Replace { .. }) =>
        {
            let binding = binding()?;
            let caller = Caller::of(binding.credential_id(), &binding);
            caller.require_current_replace()?;
            let key = caller.key(&command.operation_id)?;
            if let Some(replay) = replacer.command_replay(&key, command)? {
                let guard = store.admit_runtime_replay_peer(request, wait, &replay.scope)?;
                return Ok((guard, Some(Box::new(CommandSource::Replay(replay)))));
            }
            let stage = |stage: &'static str| {
                move |error: &connect_protocol::Error| {
                    tracing::debug!(stage, code = %error.code, "Device move admission refused");
                }
            };
            let admission = crate::session_runtime::replace_submit::admission(
                replacer.owner(),
                &caller,
                command,
            )
            .inspect_err(stage("attachment"))?;
            if let Some(pair) = controller(runtime.ok_or_else(Error::forbidden)?, &admission)
                .inspect_err(stage("destination"))?
            {
                let guard = store
                    .admit_runtime_controller_peer(request, wait, &pair)
                    .inspect_err(stage("current-membership"))?;
                return Ok((guard, Some(Box::new(CommandSource::Controller(pair)))));
            }
            // Transports without a managed pair retain their own checks.
            // A refused controller proof cannot fall back to Store admission.
            None
        }
        (PeerCommand::NativeConnectionOffer(intent), replacer)
            if intent.offer.get("replacement_preparation").is_some() =>
        {
            let record = intent.offer["replacement_preparation"]["operation_record_id"]
                .as_str()
                .ok_or_else(Error::forbidden)?;
            Some(
                replacer
                    .ok_or_else(Error::forbidden)?
                    .signed_target_resources(record, intent)?,
            )
        }
        _ => None,
    };
    let proof = match source {
        Some(original) => store.admit_runtime_peer(request, wait, &original)?,
        None => store.admit_session_offer_peer(request, wait)?,
    };
    Ok((proof, None))
}

impl crate::canonical_runtime::Runtime {
    /// The HTTP dispatcher holds the returned guard through the operation,
    /// matches its record ID before acting and checks freshness before reply.
    pub(crate) async fn authorize_runtime_operation(
        &self,
        binding: &StoreCredentialBinding,
        claim: &PeerOperationClaim,
    ) -> Result<Option<(RuntimeOperationGuard, RuntimeObservation)>> {
        let Some(replacer) = self.replacer.get().cloned() else {
            return Ok(None);
        };
        let store = self.media.store.clone();
        let binding = binding.clone();
        let claim = claim.clone();
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let _cancel = wait.cancel_on_drop();
        tokio::task::spawn_blocking(move || {
            let Some((original, target)) = status(&replacer, &binding, &claim)? else {
                return Ok(None);
            };
            let claim = target.unwrap_or(claim);
            let until = binding
                .principal()
                .expires_at
                .ok_or_else(Error::forbidden)?
                .timestamp();
            let credential = binding.credential_id();
            let guard = match &original {
                RuntimeObservation::SessionEnd(end) => {
                    store.admit_runtime_end_operation(credential, until, &claim, &end.scope, &wait)
                }
                RuntimeObservation::Offer(offer) => store.admit_runtime_offer_operation(
                    credential,
                    until,
                    &claim,
                    &offer.scope,
                    &wait,
                ),
                RuntimeObservation::Replacement(replacement) => store.admit_runtime_operation(
                    credential,
                    until,
                    &claim,
                    &replacement.scope,
                    &wait,
                ),
            }?;
            Ok(Some((guard, original)))
        })
        .await
        .map_err(|_| Error::storage())?
    }
}

#[cfg(feature = "test-support")]
impl crate::Service {
    /// What the issuer of a Session-owned command reads about it. The
    /// Store alone cannot answer for one that is still running.
    pub fn session_operation_for_test(
        &self,
        credential_id: &str,
        operation: &str,
    ) -> Result<Option<connect_protocol::transitions::OperationRecord>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let replacer = runtime.replacer.get().ok_or_else(Error::forbidden)?;
        let meta = runtime.media.store.credential_metadata(credential_id)?;
        let (tenant, principal) = meta.durable_keys.ok_or_else(Error::forbidden)?;
        let key = crate::session_runtime::durable_sink::OperationKey {
            tenant: meta.tenant_id,
            owner: meta.actor.identity_id,
            operation: operation.into(),
            keys: connect_session_runtime::binding::DurableKeys { tenant, principal },
        };
        let Some(RuntimeObservation::Offer(original)) = replacer.classify_operation(&key)? else {
            return Ok(runtime.session_operation(&key.owner, operation));
        };
        let claim = PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: operation.into(),
            },
            conversation_id: None,
            session_id: None,
            connection_id: None,
        };
        original.respond(&claim).map(Some)
    }
}
