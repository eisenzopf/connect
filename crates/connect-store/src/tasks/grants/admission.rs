//! Command arguments cannot select authority beyond the authenticated invocation.
use super::{revalidate, TaskInvocation};
use crate::Actor;
use connect_protocol::{
    tasks::{TaskCommand, TaskPermission, TaskRecord, TaskRequest},
    Error, Result,
};
use rusqlite::Connection;

pub(in crate::tasks) fn authorize(
    c: &Connection,
    invocation: &TaskInvocation,
    request: &TaskRequest,
    timestamp: i64,
) -> Result<(Actor, TaskRecord)> {
    let (grant, actor, task) = revalidate(c, invocation, timestamp)?;
    request.validate(timestamp)?;
    if invocation.task_id != task.id || request.command.task_id() != Some(task.id.as_str()) {
        return Err(Error::forbidden());
    }
    let permits = |permission| grant.grant.operations.contains(&permission);
    match &request.command {
        TaskCommand::Get { .. } => (),
        TaskCommand::Cancel { .. } if permits(TaskPermission::TaskCancel) => {
            actor.require("task_cancel")?;
        }
        TaskCommand::Inbox { .. } | TaskCommand::Wait { .. } if permits(TaskPermission::Inbox) => {}
        TaskCommand::Recall { .. }
            if permits(TaskPermission::History) || permits(TaskPermission::ContextView) => {}
        TaskCommand::EffectGet { effect_id, .. } if permits(TaskPermission::RequestStatus) => {
            let operation = super::super::effect_journal::operation(c, effect_id, &task.id)?;
            if !permits(TaskPermission::for_operation(&operation)?) {
                return Err(Error::forbidden());
            }
        }
        TaskCommand::Invoke { operation, .. } => {
            if !permits(TaskPermission::for_operation(operation)?) {
                return Err(Error::forbidden());
            }
            super::super::authority::operation(c, &actor, &task, operation)?;
        }
        _ => return Err(Error::forbidden()),
    }
    let actor = if matches!(request.command, TaskCommand::Recall { .. }) {
        super::super::context_actor(c, &actor, &task.id, Some(&invocation.grant_id))?
    } else {
        actor
    };
    Ok((actor, task))
}
