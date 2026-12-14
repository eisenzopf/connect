//! Classify on owner state before the Store's general Operation dispatch.
//! Neither routing metadata nor a public record ID grants permission.
use super::*;
use crate::canonical_runtime::Runtime;
use crate::canonical_transitions::{controller, CommandSource};
use crate::session_runtime::replace::observation::ReplacementObservation;
use crate::session_runtime::{
    replace_submit::{Caller, Named},
    replace_wiring::ServiceReplacer,
};
use connect_protocol::transitions::TransitionIntent;
use connect_protocol::{transitions::OperationAction, Error, Result};
use connect_store::RuntimeOperationGuard;

fn status(
    replacer: &ServiceReplacer,
    binding: &StoreCredentialBinding,
    claim: &PeerOperationClaim,
) -> Result<Option<ReplacementObservation>> {
    let operation = match &claim.action {
        OperationAction::Get { operation_id } => operation_id,
        OperationAction::Cancel {
            target_operation_id,
            ..
        } => target_operation_id,
        OperationAction::Reconcile { .. } => return Ok(None),
    };
    let caller = Caller::of(binding.credential_id(), binding);
    if caller.keys.is_none() {
        return Ok(None);
    }
    let Some(observation) = replacer.observe_operation(&caller.key(operation)?)? else {
        return Ok(None);
    };
    let resources = &observation.scope;
    caller.authorize_status(
        claim,
        &Named {
            conversation_id: Some(resources.conversation.clone()),
            session_id: Some(resources.session.clone()),
            connection_id: Some(resources.source.clone()),
            expected_revision: None,
        },
    )?;
    Ok(Some(observation))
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
        let meta = store.runtime_credential_metadata(id, wait)?;
        StoreCredentialBinding::from_metadata(&meta, credential)
    };
    let source = match (&request.command, replacer) {
        (PeerCommand::Operation(claim), Some(replacer))
            if !matches!(claim.action, OperationAction::Reconcile { .. }) =>
        {
            if let Some(observation) = status(replacer, &binding()?, claim)? {
                let proof = store.admit_runtime_peer(request, wait, &observation.scope)?;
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
            let admission = crate::session_runtime::replace_submit::admission(
                replacer.owner(),
                &caller,
                command,
            )?;
            if let Some(pair) = controller(runtime.ok_or_else(Error::forbidden)?, &admission)? {
                let guard = store.admit_runtime_controller_peer(request, wait, &pair)?;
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
                    .signed_target_resources(record,intent)?,
            )
        }
        _ => None,
    };
    let proof = match source {
        Some(original) => store.admit_runtime_peer(request, wait, &original)?,
        None => store.admit_peer_authority(request, wait)?,
    };
    Ok((proof, None))
}

impl crate::canonical_runtime::Runtime {
    /// The HTTP dispatcher holds the returned guard through the operation,
    /// matches its record ID before acting and checks freshness before reply.
    pub(crate) async fn authorize_replacement_operation(
        &self,
        binding: &StoreCredentialBinding,
        claim: &PeerOperationClaim,
    ) -> Result<Option<(RuntimeOperationGuard, ReplacementObservation)>> {
        let Some(replacer) = self.replacer.get().cloned() else {
            return Ok(None);
        };
        let store = self.media.store.clone();
        let binding = binding.clone();
        let claim = claim.clone();
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let _cancel = wait.cancel_on_drop();
        tokio::task::spawn_blocking(move || {
            let Some(original) = status(&replacer, &binding, &claim)? else {
                return Ok(None);
            };
            let until = binding
                .principal()
                .expires_at
                .ok_or_else(Error::forbidden)?
                .timestamp();
            store
                .admit_runtime_operation(
                    binding.credential_id(),
                    until,
                    &claim,
                    &original.scope,
                    &wait,
                )
                .map(|guard| Some((guard, original)))
        })
        .await
        .map_err(|_| Error::storage())?
    }
}
