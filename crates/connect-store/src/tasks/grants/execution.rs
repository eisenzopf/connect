//! Revalidated invocation execution owns the transaction through commit.
use super::super::clock::Clock;
use super::{admission, TaskInvocation};
use crate::{DiscoveryRuntime, Store};
use connect_protocol::{
    tasks::{TaskCommand, TaskOutcome, TaskRequest},
    Error, Result,
};
use rusqlite::TransactionBehavior;
impl Store {
    /// Execute under a narrow authenticated invocation. Current authority is
    /// checked inside the transaction again, including on a cached handle.
    pub fn execute_task_invocation(
        &self,
        invocation: &TaskInvocation,
        request: &TaskRequest,
    ) -> Result<TaskOutcome> {
        self.execute_task_invocation_with_runtime(invocation, request, &DiscoveryRuntime::default())
    }
    /// Task tools observe the server's configured transport/capability profile.
    pub fn execute_task_invocation_with_runtime(
        &self,
        invocation: &TaskInvocation,
        request: &TaskRequest,
        runtime: &DiscoveryRuntime,
    ) -> Result<TaskOutcome> {
        self.execute_task_invocation_runtime_at(invocation, request, runtime, Clock::Current)
    }
    #[cfg(test)]
    pub(in crate::tasks) fn execute_task_invocation_at(
        &self,
        invocation: &TaskInvocation,
        request: &TaskRequest,
        timestamp: i64,
    ) -> Result<TaskOutcome> {
        self.execute_task_invocation_runtime_at(
            invocation,
            request,
            &DiscoveryRuntime::default(),
            Clock::At(timestamp),
        )
    }
    fn execute_task_invocation_runtime_at(
        &self,
        invocation: &TaskInvocation,
        request: &TaskRequest,
        runtime: &DiscoveryRuntime,
        clock: Clock,
    ) -> Result<TaskOutcome> {
        if let Some(result) =
            super::super::effects::session::execute(self, request, clock, None, Some(invocation))
        {
            return result;
        }
        let _upload = if let TaskCommand::Invoke {
            operation, task_id, ..
        } = &request.command
        {
            self.prepare_artifact_io(
                operation,
                Some(&crate::artifact_links::TaskLinkContext {
                    task_id: task_id.clone(),
                    grant_id: Some(invocation.grant_id.clone()),
                }),
                |c| {
                    let now = clock.read();
                    let (actor, task) = admission::authorize(c, invocation, request, now)?;
                    Ok(super::super::effects::authorize_artifact_io(
                        c, &actor, &task, request, now,
                    )?
                    .then_some(actor))
                },
            )?
        } else {
            None
        };
        let authority = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let timestamp = clock.read();
                let (actor, _) = admission::authorize(&c, invocation, request, timestamp)?;
                super::super::authority_fences::request_scopes(&c, &actor, request, timestamp, self)
            },
        )?;
        let mut c = self.connection_with_authority(&authority)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let tx = crate::artifacts::Transaction::new(self, tx);
        let timestamp = clock.read();
        let (actor, task) = admission::authorize(&tx, invocation, request, timestamp)?;
        let result = match &request.command {
            TaskCommand::Invoke { .. } => super::super::effects::invoke(
                super::super::effects::Execution {
                    c: &tx,
                    actor: &actor,
                    task: &task,
                    store: self,
                    runtime,
                    timestamp,
                    authority: Some(&authority),
                },
                request,
                Some(&invocation.grant_id),
            )?,
            TaskCommand::EffectGet { effect_id, .. } => {
                super::super::effects::get(&tx, &actor, &task, effect_id, timestamp, self)
            }
            TaskCommand::Get { .. } => Ok(TaskOutcome::Record(Box::new(task))),
            TaskCommand::Cancel { .. } => Ok(super::super::lifecycle::cancel_delegated(
                &tx, &actor, task, request, timestamp, self,
            )?),
            TaskCommand::Inbox { after, limit, .. } | TaskCommand::Wait { after, limit, .. } => {
                super::super::inbox::read(&tx, &actor, &task, after.as_deref(), *limit, self)
            }
            TaskCommand::Recall { after, limit, .. } => super::super::recall::read(
                &tx,
                &actor,
                &task,
                after.as_deref(),
                *limit,
                timestamp,
                self,
            ),
            _ => Err(Error::new(
                "unsupported-operation",
                "Task operation is not implemented yet",
            )),
        };
        super::super::commit(tx, request)?;
        result
    }
}
