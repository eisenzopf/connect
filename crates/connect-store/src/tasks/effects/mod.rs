//! One transaction owns task intent, ordinary operation receipt and effect journal.
mod dispatch;
pub(crate) mod journal;
mod links;
mod observations;
pub use observations::TaskObservationBinding;
mod provider;
mod rows;
pub(crate) use provider::{
    context as provider_task_context, reply as provider_task_reply, Context as ProviderTaskContext,
};
mod state;
use super::{authority, lifecycle, storage};
use crate::{Actor, DiscoveryRuntime, Store};
use connect_protocol::{
    tasks::{TaskCommand, TaskOutcome, TaskRecord, TaskRequest, TaskState, TaskToolResult},
    Error, Result,
};
use rusqlite::Connection;

/// Outer errors roll back admission; inner errors are durable business rejections.
#[derive(Clone, Copy)]
pub(super) struct Execution<'a> {
    pub c: &'a Connection,
    pub actor: &'a Actor,
    pub task: &'a TaskRecord,
    pub store: &'a Store,
    pub runtime: &'a DiscoveryRuntime,
    pub timestamp: i64,
    pub authority: Option<&'a crate::AuthorityGuardSet>,
}

/// Bulk preparation runs outside the resolution transaction. Apply the same
/// task ceiling, reply binding and continuation rules before opening any bytes.
pub(in crate::tasks) fn authorize_artifact_io(
    c: &Connection,
    actor: &Actor,
    task: &TaskRecord,
    request: &TaskRequest,
    timestamp: i64,
) -> Result<bool> {
    let TaskCommand::Invoke {
        task_id,
        step_id,
        request_id,
        operation,
        reply_to,
        ..
    } = &request.command
    else {
        return Ok(false);
    };
    authority::operation(c, actor, task, operation)?;
    dispatch::authorize_reply(c, actor, task, reply_to.as_deref())?;
    if operation.request_id().is_none() {
        return Ok(true);
    }
    if rows::matching(c, task_id, step_id, request_id)?.is_some() {
        return Ok(false);
    }
    authority::fanout_audience(c, actor, task, operation, None)?;
    authority::continuation(c, &storage::load(c, task_id)?, timestamp, false)?;
    Ok(true)
}

pub(super) fn invoke(
    execution: Execution<'_>,
    request: &TaskRequest,
    grant_id: Option<&str>,
) -> Result<Result<TaskOutcome>> {
    let Execution {
        c,
        actor,
        task,
        store,
        runtime,
        timestamp,
        authority: fence,
    } = execution;
    let TaskCommand::Invoke {
        operation,
        reply_to,
        wait_for_reply,
        ..
    } = &request.command
    else {
        return Err(Error::forbidden());
    };
    authority::operation(c, actor, task, operation)?;
    dispatch::authorize_reply(c, actor, task, reply_to.as_deref())?;
    if operation.request_id().is_none() {
        let outcome = crate::operations::execute_in_task(
            c, actor, operation, runtime, store, &task.id, grant_id, fence,
        )?
        .outcome?;
        return Ok(Ok(TaskOutcome::Tool(TaskToolResult::Completed {
            task_id: task.id.clone(),
            outcome: Box::new(outcome),
        })));
    }
    let link_context = crate::artifact_links::TaskLinkContext {
        task_id: task.id.clone(),
        grant_id: grant_id.map(str::to_owned),
    };
    crate::artifact_links::check_operation(c, actor, operation, Some(&link_context), store)?;
    let intent = storage::digest(&rows::retained_request(request))?;
    let TaskCommand::Invoke {
        request_id,
        step_id,
        ..
    } = &request.command
    else {
        return Err(Error::forbidden());
    };
    if let Some(mut saved) = rows::matching(c, &task.id, step_id, request_id)? {
        if saved.intent != intent {
            return Err(Error::new(
                "request-conflict",
                "Task effect already has different inputs",
            ));
        }
        rows::verify(&saved)?;
        authority::fanout_audience(c, actor, task, operation, saved.effect.outcome.as_deref())?;
        let prior = saved.effect.state;
        state::reconcile(c, actor, task, &mut saved, timestamp, store)?;
        if saved.effect.state != prior {
            journal::stage(execution, &saved, false, Vec::new())?;
        }
        return Ok(state::tool(c, &saved));
    }
    authority::fanout_audience(c, actor, task, operation, None)?;
    // A completed task may expose a matching receipt, but cannot create work.
    authority::continuation(c, &storage::load(c, &task.id)?, timestamp, false)?;
    let mut record = task.clone();
    let managed = crate::tasks::journal::managed(c, &record.id)?;
    let mut transitions = Vec::new();
    if record.state == TaskState::Ready {
        if managed {
            record = lifecycle::advance(record, TaskState::Running, None, timestamp)?;
            transitions.push(record.clone());
        } else {
            record =
                lifecycle::change(c, actor, record, TaskState::Running, None, timestamp, store)?;
        }
    }
    let mut effect = rows::prepare(c, actor, request, grant_id, timestamp, store)?;
    state::event(c, actor, &record, &effect.effect, timestamp, store)?;
    let operation = rows::namespaced(
        operation,
        effect
            .wire_request_id
            .as_deref()
            .ok_or_else(Error::storage)?,
    )?;
    let result = dispatch::execute(
        Execution {
            task: &record,
            ..execution
        },
        request,
        &operation,
        grant_id,
    )?;
    effect.result = Some(result.clone());
    if let Ok(outcome) = &result {
        effect.effect.outcome = Some(Box::new(outcome.clone()));
        links::register(c, &effect.effect.id, &operation, outcome)?;
    } else if let Err(error) = &result {
        effect.effect.error = Some(error.clone());
    }
    rows::save_result(c, &effect)?;
    state::change(
        c,
        actor,
        &record,
        &mut effect.effect,
        connect_protocol::tasks::EffectState::Dispatched,
        timestamp,
        store,
    )?;
    state::reconcile(c, actor, &record, &mut effect, timestamp, store)?;
    if *wait_for_reply && result.is_ok() && record.state == TaskState::Running {
        if managed {
            transitions.push(lifecycle::advance(
                record,
                TaskState::Waiting,
                None,
                timestamp,
            )?);
        } else {
            lifecycle::change(c, actor, record, TaskState::Waiting, None, timestamp, store)?;
        }
    }
    journal::stage(execution, &effect, true, transitions)?;
    Ok(state::tool(c, &effect))
}

pub(super) fn get(
    c: &Connection,
    actor: &Actor,
    task: &TaskRecord,
    id: &str,
    timestamp: i64,
    store: &Store,
) -> Result<TaskOutcome> {
    let mut effect = rows::load(c, id, &task.id)?;
    // Current operation scope still applies when reading a retained receipt.
    authority::operation(c, actor, task, &effect.operation)?;
    authority::fanout_audience(
        c,
        actor,
        task,
        &effect.operation,
        effect.effect.outcome.as_deref(),
    )?;
    let prior = effect.effect.state;
    state::reconcile(c, actor, task, &mut effect, timestamp, store)?;
    if effect.effect.state != prior {
        journal::stage_at(c, actor, task, timestamp, store, &effect, false, Vec::new())?;
    }
    Ok(TaskOutcome::Effect(effect.effect))
}

pub(crate) use dispatch::{authorize_effect, effect_deadline};

/// Store-only setup for context tests. Invoke the installed command owner
/// outside the Store transaction, then record the actual admitted result
/// through the signed task-effect reducer. This does not exercise a Service
/// task dispatch or make the ordinary SQL mutation path a Session host.
#[cfg(test)]
pub(crate) fn invite_for_media_test(
    store: &Store,
    credential: &str,
    request: &TaskRequest,
) -> Result<()> {
    use connect_protocol::{tasks::EffectState, Operation, Outcome};
    let TaskCommand::Invoke {
        operation, task_id, ..
    } = &request.command
    else {
        return Err(Error::forbidden());
    };
    if !matches!(operation.as_ref(), Operation::SessionInvite { .. }) {
        return Err(Error::forbidden());
    }
    let authorized = |c: &Connection| {
        let actor = crate::identity::actor_from_connection(c, credential)?;
        let task = authority::task(c, &actor, task_id)?;
        authority::continuation(c, &task, crate::now(), false)?;
        authority::operation(c, &actor, &task.record, operation)?;
        Ok::<_, Error>((actor, task.record))
    };
    authorized(&*store.connection()?)?;
    let wire = rows::namespaced(operation, &rows::wire_request_id(request)?)?;
    let Outcome::Session(session) = store.execute(credential, &wire)? else {
        return Err(Error::storage());
    };
    let mut connection = store.connection()?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|_| Error::storage())?;
    let tx = crate::artifacts::Transaction::new(store, tx);
    let (actor, task) = authorized(&tx)?;
    let now = crate::now();
    let mut saved = rows::prepare(&tx, &actor, request, None, now, store)?;
    let result = Outcome::Session(session);
    saved.effect.outcome = Some(Box::new(result.clone()));
    saved.result = Some(Ok(result));
    state::change(
        &tx,
        &actor,
        &task,
        &mut saved.effect,
        EffectState::Dispatched,
        now,
        store,
    )?;
    state::reconcile(&tx, &actor, &task, &mut saved, now, store)?;
    let transitions = vec![lifecycle::advance(
        task.clone(),
        TaskState::Running,
        None,
        now,
    )?];
    journal::stage_at(&tx, &actor, &task, now, store, &saved, true, transitions)?;
    tx.commit()
}
