//! Bind the original classified by the owner to this invocation only.
use super::*;
use crate::session_runtime::replace::decisions::Fence;
use crate::session_runtime::{
    offer_journal, replace::observation::RuntimeObservation, replace_submit::Caller,
};
use connect_store::{PeerAuthorityGuard, PeerOperationClaim, RuntimeOperationGuard};
use std::sync::Arc;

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
        let fence = || -> Result<Fence> {
            match (grant, http_guard.as_ref()) {
                (Some(held), None) => {
                    let grant = Arc::clone(held);
                    Ok(Arc::new(move || grant.proof.current()))
                }
                (None, Some(guard)) => Ok(Arc::new(guard.commit_guard())),
                _ => Err(Error::forbidden()),
            }
        };
        let response = match (observation, permitted) {
            (
                Some(RuntimeObservation::Replacement(original)),
                Some(Permission::Replacement(id)),
            ) => {
                let answer = self
                    .replace_operation(caller, claim, id, original, fence)
                    .await;
                // Gone and changed-intent responses disclose a prior
                // command just as a completed receipt does.
                if !current() {
                    return Err(Error::forbidden());
                }
                return answer.map(Some);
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
                authorize_offer(caller, claim, id, original)?;
                // A held observation may have expired during admission. Both
                // the answer and the fact of expiry require a current grant.
                let answer = async {
                    if original.is_retired() {
                        original.scope.operation(claim)?;
                        return Err(Error::new("gone", "The original operation result expired"));
                    }
                    let owner = self
                        .canonical_runtime
                        .get()
                        .and_then(|r| r.replacer.get())
                        .ok_or_else(Error::forbidden)?;
                    if let Some(saved) = owner.recorded_decision(caller, claim, id)? {
                        return Ok(response(saved));
                    }
                    if matches!(claim.action, OperationAction::Cancel { .. }) {
                        let observe = || {
                            let (target, signal) = original.prepare_cancel(claim)?;
                            if target.record_id != id {
                                return Err(Error::forbidden());
                            }
                            Ok((target, signal))
                        };
                        return Ok(response(
                            owner.decide_current(caller, claim, fence, observe).await?,
                        ));
                    }
                    let record = original.respond(claim)?;
                    if record.record_id != id {
                        return Err(Error::forbidden());
                    }
                    Ok(response(record))
                }
                .await;
                if !current() {
                    return Err(Error::forbidden());
                }
                return answer.map(Some);
            }
            _ => return Err(Error::forbidden()),
        };
        if !current() {
            return Err(Error::forbidden());
        }
        // Decision publication wakes only the captured target worker.
        Ok(Some(response))
    }
}

pub(super) fn authorize_offer(
    caller: &Caller,
    claim: &PeerOperationClaim,
    permitted: &str,
    observation: &offer_journal::Observation,
) -> Result<()> {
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
    Ok(())
}

fn response(record: OperationRecord) -> OperationObservation {
    OperationObservation {
        record,
        session_prepared: None,
        intent: None,
        phase: None,
        bridge: None,
    }
}

impl Service {
    /// Both transports carry the exact observation their current grant
    /// authorized. A live original may progress while the grant is acquired.
    pub(super) async fn replace_operation(
        &self,
        caller: &crate::session_runtime::replace_submit::Caller,
        claim: &connect_store::PeerOperationClaim,
        permitted_record: &str,
        observation: &crate::session_runtime::replace::observation::ReplacementObservation,
        fence: impl Fn() -> Result<Fence>,
    ) -> Result<OperationObservation> {
        use crate::session_runtime::replace_submit as submit;
        let target = match &claim.action {
            OperationAction::Get { operation_id } => operation_id,
            OperationAction::Cancel {
                target_operation_id,
                ..
            }
            | OperationAction::Reconcile {
                target_operation_id,
                release: Some(_),
                ..
            } => target_operation_id,
            OperationAction::Reconcile { .. } => return Err(Error::forbidden()),
        };
        let replacer = self
            .canonical_runtime
            .get()
            .and_then(|r| r.replacer.get())
            .ok_or_else(Error::forbidden)?;
        caller.require_current_replace()?;
        if observation.scope.record != permitted_record {
            return Err(Error::forbidden());
        }
        if let Some(saved) = replacer.recorded_decision(caller, claim, permitted_record)? {
            return Ok(response(saved));
        }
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
        if matches!(claim.action, OperationAction::Cancel { .. }) {
            let observe = || replacer.prepare_cancel(observation, &key, permitted_record);
            let record = replacer
                .decide_current(caller, claim, fence, observe)
                .await?;
            return Ok(response(record));
        }
        if matches!(claim.action, OperationAction::Reconcile { .. }) {
            let record = replacer.observed_record(observation, &key, permitted_record, false)?;
            let record = replacer
                .release_lost(
                    caller,
                    claim,
                    record,
                    fence()?,
                    !self.store.takes_incoming_calls(),
                )
                .await?;
            return Ok(response(record));
        }
        let (record, plan) = replacer.observed_with(observation, &key, permitted_record, || {
            replacer.reported_plan(permitted_record)
        })?;
        replacement::observation(record, plan, observation)
    }
}
