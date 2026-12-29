//! Bridge authenticated transport adapters to the canonical Session host.
//! Task admissions retain their revocation pins. No SQLite handle crosses the call.
use crate::canonical_runtime::Runtime;
use connect_protocol::{session_control::Action, Error, Result};
use std::sync::Arc;
use tokio::runtime::{Handle, RuntimeFlavor};

// Tokio enters its Handle on blocking workers too. RuntimeFlavor alone
// cannot distinguish one from the single-thread scheduler. Only set the
// marker inside a submitted blocking job. sync_scope restores it on unwind.
tokio::task_local! {
    static SESSION_WORKER: bool;
}

impl crate::Service {
    /// Dispatch a synchronous Store operation that may call a Session owner.
    #[doc(hidden)]
    pub fn spawn_session_worker<R: Send + 'static>(
        job: impl FnOnce() -> R + Send + 'static,
    ) -> tokio::task::JoinHandle<R> {
        tokio::task::spawn_blocking(move || SESSION_WORKER.sync_scope(true, job))
    }

    pub(crate) fn spawn_application_worker<R: Send + 'static>(
        kind: crate::runtime_retention::Kind,
        job: impl FnOnce() -> R + Send + 'static,
    ) -> tokio::task::JoinHandle<R> {
        crate::runtime_retention::spawn_blocking(kind, move || SESSION_WORKER.sync_scope(true, job))
    }
}

fn on_worker<R>(run: impl FnOnce() -> Result<R>) -> Result<R> {
    if SESSION_WORKER.try_with(|marked| *marked).unwrap_or(false) {
        // Never transfer the permission into the async command being driven.
        return SESSION_WORKER.sync_scope(false, run);
    }
    match Handle::try_current() {
        Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(run)
        }
        Ok(_) => Err(Error::new(
            "authority-busy",
            "Synchronous Session adapter requires a worker",
        )),
        Err(_) => run(),
    }
}

impl Runtime {
    pub(super) fn install_routed_adapter(self: &Arc<Self>) -> Result<()> {
        let weak = Arc::downgrade(self);
        let handle = Handle::current();
        self.media
            .store
            .install_runtime_consultation_joins(move |join| {
                let runtime = weak
                    .upgrade()
                    .filter(|r| !r.stop.is_cancelled())
                    .ok_or_else(Error::forbidden)?;
                let run = || {
                    handle.block_on(async move {
                        runtime.activate_memberships().await?;
                        runtime
                            .membership_writer()?
                            .configured_join(&runtime, join)
                            .await
                    })
                };
                on_worker(run)
            })?;
        let weak = Arc::downgrade(self);
        let handle = Handle::current();
        self.media
            .store
            .install_runtime_routed_admissions(move |call| {
                let runtime = weak
                    .upgrade()
                    .filter(|r| !r.stop.is_cancelled())
                    .ok_or_else(Error::forbidden)?;
                let run = || {
                    handle.block_on(async move {
                        runtime.activate_memberships().await?;
                        runtime
                            .membership_writer()?
                            .routed_call(&runtime, call)
                            .await
                    })
                };
                on_worker(run)
            })?;
        let weak = Arc::downgrade(self);
        let handle = Handle::current();
        self.media
            .store
            .install_runtime_task_sessions(move |task| {
                let runtime = weak
                    .upgrade()
                    .filter(|r| !r.stop.is_cancelled())
                    .ok_or_else(Error::forbidden)?;
                let run = || {
                    handle.block_on(async move {
                        runtime.activate_memberships().await?;
                        let mut request = task.request().clone();
                        if !matches!(request.action, Action::Invite { .. }) {
                            request.expected_revision = Some(
                                runtime
                                    .membership_writer()?
                                    .views
                                    .session(&request.session_id)
                                    .ok_or_else(Error::forbidden)?
                                    .topology_revision,
                            );
                        }
                        request.normalize()?;
                        let proof = task.admission().clone();
                        runtime
                            .run_admitted_member_command(
                                proof,
                                request,
                                false,
                                None,
                                || true,
                                Some(Box::new(task)),
                            )
                            .await?;
                        Ok(())
                    })
                };
                on_worker(run)
            })?;
        let weak = Arc::downgrade(self);
        let handle = Handle::current();
        self.media.store.install_runtime_session_commands(
            move |credential, mut request, implicit_issuer| {
                let runtime = weak
                    .upgrade()
                    .filter(|r| !r.stop.is_cancelled())
                    .ok_or_else(Error::forbidden)?;
                // A translated operation has no wire revision. Retain the one
                // attached to the original attempt even after later changes.
                // The command owner still authenticates this actor independently.
                if let Some(identity) = implicit_issuer {
                    if !matches!(request.action, Action::Invite { .. }) {
                        let views = &runtime.membership_writer()?.views;
                        request.expected_revision =
                            match views.operation(&identity, &request.operation_id) {
                                Some(original) => original.expected_revision,
                                None => Some(
                                    views
                                        .session(&request.session_id)
                                        .ok_or_else(Error::forbidden)?
                                        .topology_revision,
                                ),
                            };
                    }
                }
                let run = || {
                    let (record, current) = handle.block_on(runtime.run_member_command(
                        credential,
                        request,
                        None,
                        None,
                        || true,
                        true,
                    ))?;
                    Ok((record, current.session))
                };
                on_worker(run)
            },
        )
    }
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn session_worker_permission_is_scoped_and_never_enters_the_executor() {
    fn refused() {
        let error = on_worker(|| -> Result<()> { panic!("entered an unconfirmed worker") })
            .expect_err("the executor must refuse a synchronous Session call");
        assert_eq!(error.code, "authority-busy");
    }
    refused();
    tokio::task::spawn_blocking(refused)
        .await
        .expect("unmarked worker");
    crate::Service::spawn_session_worker(|| {
        assert!(std::panic::catch_unwind(|| {
            let _ = on_worker(|| -> Result<()> { panic!("interrupted command") });
        })
        .is_err());
        on_worker(|| {
            Handle::current().block_on(async {
                refused();
                Ok(())
            })
        })
        .expect("the same worker can run the next command");
    })
    .await
    .expect("confirmed worker");
    refused();
}
