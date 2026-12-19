//! Durable application task state. No media socket or host session owns its lifetime.
mod authority;
mod authority_fences;
pub(crate) mod budget;
mod claims;
mod clock;
mod defaults;
pub use defaults::TaskCreateDefaults;
mod effects;
pub(crate) use effects::journal as effect_journal;
pub(crate) use effects::journal::{EffectIndex, PendingEffect};
pub use effects::{session::RuntimeTaskSession, TaskObservationBinding};
pub(crate) mod grants;
pub use grants::{IssuedTaskGrant, NativeTaskAuthority, TaskInvocation};
mod inbox;
pub(crate) mod journal;
pub(crate) mod lifecycle;
pub(crate) use lifecycle::advance as advance_reply;
mod media_context;
mod media_setup;
mod media_setup_binding;
pub use media_context::VapiSessionContext;
mod native_reply;
mod owner;
pub(crate) mod recall;
mod replies;
mod sms;
mod storage;
use connect_protocol::{tasks::TaskRequest, Error, Result};

/// Qualification hooks are compiled only into explicit test-support binaries.
pub(super) fn commit(
    tx: crate::artifacts::Transaction<'_, '_>,
    request: &TaskRequest,
) -> Result<()> {
    #[cfg(feature = "test-support")]
    if let Some(id) = request.command.request_id() {
        crate::fault_point("task-before-commit", id);
    }
    tx.commit()?;
    #[cfg(feature = "test-support")]
    if let Some(id) = request.command.request_id() {
        crate::fault_point("task-after-commit", id);
    }
    #[cfg(not(feature = "test-support"))]
    let _ = request;
    Ok(())
}

/// Ordinary jobs have no effect link. Task jobs must retain their original
/// delegation at dispatch, even when the account-level credential still works.
pub(crate) fn authorize_effect_link(
    c: &rusqlite::Connection,
    kind: &str,
    resource: &str,
    timestamp: i64,
) -> Result<()> {
    effect_link_deadline(c, kind, resource, timestamp).map(|_| ())
}
pub(crate) fn effect_link_deadline(
    c: &rusqlite::Connection,
    kind: &str,
    resource: &str,
    timestamp: i64,
) -> Result<i64> {
    use rusqlite::OptionalExtension;
    if let Some(index) = effect_journal::installed(c) {
        return match index.unique(kind, resource)? {
            Some(id) => effects::effect_deadline(c, &id, timestamp),
            None => Ok(i64::MAX),
        };
    }
    let id: Option<String> = c
        .query_row(
            "SELECT effect_id FROM task_effect_links WHERE kind=?1 AND resource_id=?2",
            rusqlite::params![kind, resource],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    if let Some(id) = id {
        return effects::effect_deadline(c, &id, timestamp);
    } else if let Some(operation) = match kind {
        "call" => Some("call_start"),
        "sip_leg" => Some("sip_dial"),
        _ => None,
    } {
        let legacy: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_effects WHERE json_extract(operation_json,'$.op')=?1 AND json_extract(outcome_json,'$.data.id')=?2)",
            rusqlite::params![operation, resource], |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        if legacy {
            return Err(Error::forbidden());
        }
    }
    Ok(i64::MAX)
}
pub(crate) use effects::{authorize_effect, effect_deadline};
pub(crate) use effects::{provider_task_context, provider_task_reply, ProviderTaskContext};

#[cfg(test)]
mod tests;

/// Match only a task's explicitly reviewed SMS purpose. Ordinary jobs retain
/// their existing eligibility path; enrollment creation remains authority-owned.
pub(crate) fn task_sms_decision(
    c: &rusqlite::Connection,
    job: &str,
    phone: &str,
    sender: &str,
    conversation: &str,
) -> connect_protocol::Result<Option<std::result::Result<String, &'static str>>> {
    sms::dispatch(c, job, phone, sender, conversation)
}

/// Context reads retain only explicitly delegated record permission. Other
/// operations keep their existing command admission; no backing wildcard is
/// borrowed to add record bodies to a narrower task/invocation context.
pub(crate) fn context_actor(
    c: &rusqlite::Connection,
    actor: &crate::Actor,
    task_id: &str,
    grant: Option<&str>,
) -> connect_protocol::Result<crate::Actor> {
    let task = storage::load(c, task_id)?.record;
    let mut allowed = task
        .scope
        .operations
        .contains(&connect_protocol::tasks::TaskPermission::RecordGet);
    if let Some(grant) = grant {
        let row = grants::rows::get(c, grant).map_err(|e| {
            if e.code == "unauthorized" {
                Error::forbidden()
            } else {
                e
            }
        })?;
        if row.grant.task_id != task_id || row.grant.revoked || row.grant.expires_at <= crate::now()
        {
            return Err(Error::forbidden());
        }
        allowed &= row
            .grant
            .operations
            .contains(&connect_protocol::tasks::TaskPermission::RecordGet);
    }
    let mut narrowed = actor.clone();
    if !allowed {
        narrowed.scope.operations = ["context_view", "history"]
            .into_iter()
            .filter(|op| actor.permits(op))
            .map(str::to_owned)
            .collect();
    }
    Ok(narrowed)
}
