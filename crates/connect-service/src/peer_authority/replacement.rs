//! Classify on owner state before the Store's general Operation dispatch.
//! Neither routing metadata nor a public record ID grants permission.
use super::*;
use crate::session_runtime::{
    replace_submit::{Caller, Named},
    replace_wiring::ServiceReplacer,
};
use connect_protocol::{transitions::OperationAction, Error, Result};
use connect_store::{RuntimeOperationGuard, RuntimeReplacement};

fn status(
    replacer: &ServiceReplacer,
    binding: &StoreCredentialBinding,
    claim: &PeerOperationClaim,
) -> Result<Option<RuntimeReplacement>> {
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
    let Some(resources) = replacer.operation_resources(&caller.key(operation)?)? else {
        return Ok(None);
    };
    caller.authorize_status(
        claim,
        &Named {
            conversation_id: Some(resources.conversation.clone()),
            session_id: Some(resources.session.clone()),
            connection_id: Some(resources.source.clone()),
            expected_revision: None,
        },
    )?;
    Ok(Some(resources))
}

pub(super) fn admit(
    store: &Store,
    replacer: Option<&ServiceReplacer>,
    request: &PeerAuthorityRequest,
    credentials: &[ValidatedBearer],
    wait: &AuthorityWait,
) -> Result<PeerAuthorityGuard> {
    let source = match (&request.command, replacer) {
        (PeerCommand::Operation(claim), Some(replacer))
            if !matches!(claim.action, OperationAction::Reconcile { .. }) =>
        {
            let credential = credentials.last().ok_or_else(Error::forbidden)?;
            let id = credential
                .token_id
                .as_deref()
                .ok_or_else(Error::forbidden)?;
            let meta = store.runtime_credential_metadata(id, wait)?;
            let binding = StoreCredentialBinding::from_metadata(&meta, credential)?;
            status(replacer, &binding, claim)?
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
                    .target_resources(record)?,
            )
        }
        _ => None,
    };
    match source {
        Some(original) => store.admit_runtime_peer(request, wait, &original),
        None => store.admit_peer_authority(request, wait),
    }
}

impl crate::canonical_runtime::Runtime {
    /// The HTTP dispatcher holds the returned guard through the operation,
    /// matches its record ID before acting and checks freshness before reply.
    pub(crate) async fn authorize_replacement_operation(
        &self,
        binding: &StoreCredentialBinding,
        claim: &PeerOperationClaim,
    ) -> Result<Option<RuntimeOperationGuard>> {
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
                .admit_runtime_operation(binding.credential_id(), until, &claim, &original, &wait)
                .map(Some)
        })
        .await
        .map_err(|_| Error::storage())?
    }
}
