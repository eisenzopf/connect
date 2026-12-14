//! One Session-end dispatch across the canonical signed and HTTP adapters.
//! The reply always holds current rights for the same logical operation.
use super::{dispatch::Dispatch, Observation, Request};
use crate::{
    canonical::reply,
    canonical_runtime::Runtime,
    peer_authority::Grant,
    session_runtime::{replace::observation::RuntimeObservation, replace_submit::Caller},
    CanonicalHandler, StoreInvocationAuthority,
};
use connect_protocol::{transitions::OperationRecord, Error, Result};
use connect_store::{AuthorityWait, RuntimeOperationGuard, RuntimeSessionEnd};
use rvoip_uctp::v2::{auth_dispatch::AuthorizedEnvelope, Envelope};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

fn end_reply(original: &Envelope, record: OperationRecord) -> Result<Envelope> {
    let mut payload = json!({
        "operation_id":record.operation_id,"record_id":record.record_id,
        "command_type":record.command_type,"expected_revision":record.expected_revision,
        "state":record.state,"revision":record.revision,
    });
    if let Some(result) = record.result {
        payload["result"] = result
    }
    if let Some(problem) = record.problem {
        payload["problem"] = problem
    }
    reply(original, "operation.updated", payload)
}

fn cutoff(caller: &Caller) -> Result<Instant> {
    let end = caller.expires_at.ok_or_else(Error::forbidden)?;
    let seconds = end
        .checked_sub(chrono::Utc::now().timestamp())
        .filter(|n| *n > 0)
        .ok_or_else(Error::forbidden)?;
    Ok(Instant::now() + Duration::from_secs(seconds.min(30) as u64))
}

impl Runtime {
    async fn validate_end_reply(
        &self,
        caller: &Caller,
        request: Request,
        end: Box<Observation>,
        held: &mut Option<RuntimeOperationGuard>,
    ) -> Result<OperationRecord> {
        let credential = caller.credential.clone();
        let expires = caller.expires_at.ok_or_else(Error::forbidden)?;
        let store = self.media.store.clone();
        let (guard, record) = tokio::task::spawn_blocking(move || {
            let wait = AuthorityWait::new(Duration::from_secs(2));
            let guard =
                store.admit_runtime_end_reply(&credential, expires, &request, &end.scope, &wait)?;
            if guard.session_end_record() != Some(end.record.record_id.as_str()) || !guard.current()
            {
                return Err(Error::forbidden());
            }
            Ok((guard, end.record))
        })
        .await
        .map_err(|_| Error::storage())??;
        *held = Some(guard);
        Ok(record)
    }
}

enum Input {
    Replay(Box<Observation>),
    Fresh(RuntimeSessionEnd),
}

impl CanonicalHandler {
    pub(crate) async fn http_session_end(
        &self,
        envelope: &Envelope,
        caller: &Caller,
        request: Request,
        guard: &mut Option<RuntimeOperationGuard>,
    ) -> Result<Envelope> {
        let runtime = self
            .service
            .canonical_runtime
            .get()
            .ok_or_else(Error::storage)?;
        runtime.ensure_session_owner();
        let owner = runtime.replacer.get().cloned().ok_or_else(Error::storage)?;
        let key = caller.key(&request.operation_id)?;
        let saved_key = key.clone();
        let store = self.service.store.clone();
        let credential = caller.credential.clone();
        let command = request.clone();
        let until = cutoff(caller)?;
        let input =
            tokio::task::spawn_blocking(move || match owner.classify_operation(&saved_key)? {
                Some(RuntimeObservation::SessionEnd(old)) => Ok(Input::Replay(old)),
                Some(_) => Err(Error::forbidden()),
                None => store
                    .session_end_projection(&credential, command, None)
                    .map(Input::Fresh),
            })
            .await
            .map_err(|_| Error::storage())??;
        let received = match input {
            Input::Replay(end) => end,
            Input::Fresh(grant) => {
                let job = Dispatch {
                    key,
                    credential: caller.credential.clone(),
                    request: request.clone(),
                    peer: None,
                    cutoff: until,
                };
                let end = job.submit(runtime, grant).await?;
                self.service.notify_changed();
                end
            }
        };
        let record = runtime
            .validate_end_reply(caller, request, received, guard)
            .await?;
        end_reply(envelope, record)
    }

    pub(crate) async fn signed_session_end(
        &self,
        authorized: AuthorizedEnvelope,
        credential: String,
    ) -> Result<Envelope> {
        let envelope = authorized.envelope().clone();
        let request =
            crate::canonical_sessions::command(&envelope)?.ok_or_else(Error::forbidden)?;
        let authority = authorized
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        let (peer, prior) = authority
            .guard::<Arc<Grant>>()
            .ok_or_else(Error::forbidden)?
            .session_end_input(&credential, &request)?;
        if let Some(observed) = prior {
            return end_reply(&envelope, observed.record.clone());
        }
        let runtime = self
            .service
            .canonical_runtime
            .get()
            .ok_or_else(Error::storage)?;
        runtime.ensure_session_owner();
        let caller = Caller::of(&credential, authority.binding());
        let key = caller.key(&request.operation_id)?;
        let store = self.service.store.clone();
        let binding = authority.retained();
        let command = request.clone();
        let id = credential.clone();
        let grant = tokio::task::spawn_blocking(move || {
            let proof = binding.peer_guard().ok_or_else(Error::forbidden)?;
            store.session_end_projection(&id, command, Some(proof))
        })
        .await
        .map_err(|_| Error::storage())??;
        let (waiting, until) = authorized
            .into_session_end_wait(cutoff(&caller)?)
            .map_err(|_| Error::forbidden())?;
        let job = Dispatch {
            key,
            credential: credential.clone(),
            request: request.clone(),
            peer: Some(peer),
            cutoff: until,
        };
        let end = job.submit(runtime, grant).await?;
        self.service.notify_changed();
        let fresh = waiting
            .reauthorize_resource_preparation()
            .await
            .map_err(|_| Error::forbidden())?;
        let binding = fresh
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        self.physical
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .validate(&waiting, binding)?;
        let (_, current) = binding
            .guard::<Arc<Grant>>()
            .ok_or_else(Error::forbidden)?
            .session_end_input(&credential, &request)?;
        let current = current.ok_or_else(Error::forbidden)?;
        if current.record != end.record {
            return Err(Error::forbidden());
        }
        waiting
            .install_resource_reply_authority(&fresh)
            .map_err(|_| Error::forbidden())?;
        end_reply(&envelope, end.record)
    }
}
