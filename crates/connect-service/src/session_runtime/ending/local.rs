//! Shared local and HTTP dispatch. The original guard remains current
//! through the local return or through HTTP response construction.
use super::{dispatch::Dispatch, Input, Observation, Request};
use crate::{canonical_runtime::Runtime, session_runtime::durable_sink::OperationKey, Service};
use connect_protocol::{
    transitions::{OperationRecord, OperationState},
    Error, Outcome, Result,
};
use connect_store::{AuthorityWait, RuntimeOperationGuard};
use std::time::Duration;

pub(super) struct Issuer {
    pub(super) credential: String,
    pub(super) key: OperationKey,
    pub(super) expires: i64,
}

impl Runtime {
    pub(super) async fn validate_end_reply(
        &self,
        credential: String,
        expires: i64,
        request: Request,
        end: Box<Observation>,
        held: &mut Option<RuntimeOperationGuard>,
    ) -> Result<OperationRecord> {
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

impl Service {
    pub(super) async fn execute_end_record(
        &self,
        issuer: Issuer,
        request: Request,
        guard: &mut Option<RuntimeOperationGuard>,
    ) -> Result<OperationRecord> {
        let runtime = self
            .canonical_runtime
            .get()
            .ok_or_else(|| Error::new("unavailable", "Session runtime is not installed"))?;
        runtime.ensure_session_owner();
        let owner = runtime.clone();
        let key = issuer.key;
        let saved_key = key.clone();
        let store = self.store.clone();
        let credential = issuer.credential.clone();
        let command = request.clone();
        let until = super::entry::cutoff(issuer.expires)?;
        let input = tokio::task::spawn_blocking(move || {
            super::admit(&owner, &saved_key, &command.session_id, || {
                store.session_end_projection(&credential, command.clone(), None)
            })
        })
        .await
        .map_err(|_| Error::storage())?;
        let received = match runtime.ask_after_refused_end(input)? {
            Input::Replay(end) => end,
            Input::Fresh(grant) => {
                let job = Dispatch {
                    key,
                    credential: issuer.credential.clone(),
                    request: request.clone(),
                    peer: None,
                    cutoff: until,
                };
                let end = job.submit(runtime, grant).await?;
                self.notify_changed();
                end
            }
        };
        runtime
            .validate_end_reply(issuer.credential, issuer.expires, request, received, guard)
            .await
    }

    /// The trusted in-process API receives the already selected credential
    /// ID. Its metadata routes the operation. Admission and replay each
    /// require the exact current command rights under the original guard.
    pub(crate) async fn local_session_end(
        &self,
        credential: String,
        mut request: Request,
        expires: Option<i64>,
    ) -> Result<Outcome> {
        request.normalize()?;
        let store = self.store.clone();
        let operation = request.operation_id.clone();
        let issuer = tokio::task::spawn_blocking(move || {
            let wait = AuthorityWait::new(Duration::from_secs(2));
            let meta = store.runtime_credential_metadata(&credential, &wait)?;
            meta.actor.require("session.end")?;
            let (tenant, principal) = meta.durable_keys.ok_or_else(Error::forbidden)?;
            let deadline = meta.actor.expires_at;
            Ok::<_, Error>(Issuer {
                credential,
                expires: expires.map_or(deadline, |limit| limit.min(deadline)),
                key: OperationKey {
                    operation,
                    owner: meta.actor.identity_id.clone(),
                    tenant: meta.tenant_id,
                    keys: connect_session_runtime::binding::DurableKeys { tenant, principal },
                },
            })
        })
        .await
        .map_err(|_| Error::storage())??;
        let mut guard = None;
        let record = self.execute_end_record(issuer, request, &mut guard).await?;
        if !guard.as_ref().is_some_and(RuntimeOperationGuard::current) {
            return Err(Error::forbidden());
        }
        if record.state != OperationState::Completed {
            return Ok(Outcome::DurableOperation(record));
        }
        serde_json::from_value(record.result.ok_or_else(Error::storage)?)
            .map_err(|_| Error::storage())
    }
}
