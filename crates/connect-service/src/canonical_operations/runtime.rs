//! Bind the original classified by the owner to this invocation only.
use super::*;
use crate::session_runtime::{
    offer_journal, replace::observation::RuntimeObservation, replace_submit::Caller,
};
use connect_store::{PeerAuthorityGuard, PeerOperationClaim, RuntimeOperationGuard};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Permission<'a> {
    Replacement(&'a str),
    Offer(&'a str),
    SessionEnd(&'a str),
}

fn permission<'a>(
    peer: Option<&'a PeerAuthorityGuard>,
    http: Option<&'a RuntimeOperationGuard>,
) -> Result<Option<Permission<'a>>> {
    let end = match (peer, http) {
        (Some(p), None) => p.session_end_record(),
        (None, Some(h)) => h.session_end_record(),
        _ => None,
    };
    if let Some(id) = end {
        return Ok(Some(Permission::SessionEnd(id)));
    }
    match (peer, http) {
        (Some(peer), None) => match (peer.replacement_record(), peer.offer_record()) {
            (Some(id), None) => Ok(Some(Permission::Replacement(id))),
            (None, Some(id)) => Ok(Some(Permission::Offer(id))),
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(Error::forbidden()),
        },
        (None, Some(guard)) => Ok(Some(match guard.offer_record() {
            Some(id) => Permission::Offer(id),
            None => Permission::Replacement(guard.replacement_record()),
        })),
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(Error::forbidden()),
    }
}

impl Service {
    /// The signed policy already holds the exact observation and resource
    /// fence. HTTP obtains the same grant and keeps it through serialization.
    pub(super) async fn runtime_operation(
        &self,
        caller: &Caller,
        claim: &PeerOperationClaim,
        http_guard: &mut Option<RuntimeOperationGuard>,
        authority: Option<&StoreInvocationAuthority>,
    ) -> Result<Option<OperationObservation>> {
        let grant = authority
            .map(|a| {
                a.guard::<std::sync::Arc<crate::peer_authority::Grant>>()
                    .ok_or_else(Error::forbidden)
            })
            .transpose()?;
        let peer = grant.map(|g| &g.proof);
        let mut http_observation = None;
        if peer.is_none() {
            if let Some(runtime) = self.canonical_runtime.get() {
                let binding = caller.binding.as_ref().ok_or_else(Error::forbidden)?;
                if let Some((guard, observation)) =
                    runtime.authorize_runtime_operation(binding, claim).await?
                {
                    *http_guard = Some(guard);
                    http_observation = Some(observation);
                }
            }
        }
        let observation = match grant {
            Some(grant) => grant.runtime_status(&caller.credential, claim)?,
            None => http_observation.as_ref(),
        };
        let current =
            || peer.is_none_or(|p| p.current()) && http_guard.as_ref().is_none_or(|g| g.current());
        let permitted = permission(peer, http_guard.as_ref())?;
        if observation.is_none() && permitted.is_none() {
            return Ok(None);
        }
        if !current() {
            return Err(Error::forbidden());
        }
        let get = matches!(claim.action, OperationAction::Get { .. });
        let response = match (observation, permitted) {
            (
                Some(RuntimeObservation::Replacement(original)),
                Some(Permission::Replacement(id)),
            ) => {
                let record = self.replace_operation(caller, claim, id, original)?;
                if !current() {
                    return Err(Error::forbidden());
                }
                self.replacement_observation(record, original, get)?
            }
            (Some(RuntimeObservation::SessionEnd(original)), Some(Permission::SessionEnd(id))) => {
                OperationObservation {
                    record: original.respond(caller, claim, id)?,
                    session_prepared: None,
                    intent: None,
                    phase: None,
                    bridge: None,
                }
            }
            (Some(RuntimeObservation::Offer(original)), Some(Permission::Offer(id))) => {
                offer_response(caller, claim, id, original)?
            }
            _ => return Err(Error::forbidden()),
        };
        if !current() {
            return Err(Error::forbidden());
        }
        // Offer cancellation wakes the exact worker. Replays and decisions
        // about already-terminal offers do not advance the journal.
        if !get && matches!(permitted, Some(Permission::Replacement(_))) {
            self.notify_changed();
        }
        Ok(Some(response))
    }
}

fn offer_response(
    caller: &Caller,
    claim: &PeerOperationClaim,
    permitted: &str,
    observation: &offer_journal::Observation,
) -> Result<OperationObservation> {
    let scope = &observation.scope;
    let allowed = match claim.action {
        OperationAction::Get { .. } => caller.may_read_operation,
        OperationAction::Cancel { .. } => caller.may_cancel_operation,
        OperationAction::Reconcile { .. } => false,
    };
    if !allowed
        || scope.record != permitted
        || scope.tenant != caller.tenant
        || scope.owner != caller.identity
        || caller.keys.map(|k| (k.tenant, k.principal)) != Some(scope.durable_keys)
        || caller
            .expires_at
            .is_none_or(|until| until <= chrono::Utc::now().timestamp())
    {
        return Err(Error::forbidden());
    }
    let record = observation.respond(claim)?;
    if record.record_id != permitted {
        return Err(Error::forbidden());
    }
    Ok(OperationObservation {
        record,
        session_prepared: None,
        intent: None,
        phase: None,
        bridge: None,
    })
}

impl Service {
    /// Both transports carry the exact observation their current grant
    /// authorized. A live original may progress while the grant is acquired.
    pub(super) fn replace_operation(
        &self,
        caller: &crate::session_runtime::replace_submit::Caller,
        claim: &connect_store::PeerOperationClaim,
        permitted_record: &str,
        observation: &crate::session_runtime::replace::observation::ReplacementObservation,
    ) -> Result<OperationRecord> {
        use crate::session_runtime::replace_submit as submit;
        let (target, cancel) = match &claim.action {
            OperationAction::Get { operation_id } => (operation_id, None),
            OperationAction::Cancel {
                operation_id,
                target_operation_id,
                ..
            } => (target_operation_id, Some(operation_id)),
            OperationAction::Reconcile { .. } => return Err(Error::forbidden()),
        };
        let replacer = self
            .canonical_runtime
            .get()
            .and_then(|r| r.replacer.get())
            .ok_or_else(Error::forbidden)?;
        let key = caller.key(target)?;
        let scope = &observation.scope;
        caller.authorize_status(
            claim,
            &submit::Named {
                conversation_id: Some(scope.conversation.clone()),
                session_id: Some(scope.session.clone()),
                connection_id: Some(scope.source.clone()),
                expected_revision: None,
            },
        )?;
        let record =
            replacer.observed_record(observation, &key, permitted_record, cancel.is_some())?;
        Ok(match cancel {
            Some(cancel) => submit::cancel_reply(cancel, &record, chrono::Utc::now().timestamp())?,
            None => record,
        })
    }
}
