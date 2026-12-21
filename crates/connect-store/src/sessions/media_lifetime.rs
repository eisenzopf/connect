//! Negative wake hints for the external media supervisor. Snapshot the
//! generation under its owner lock before validating a live route. A wake
//! requires fresh authority and never grants a packet or a cleanup right.
use super::*;
use crate::{runtime_membership::Generation, RuntimeCredentialWitness};
use connect_protocol::tasks::{task_grant_id, TASK_PRINCIPAL_PREFIX};

/// One Session projection, or the writer currently changing it.
pub struct MediaProjectionLifetime {
    generation: Generation,
    settling: bool,
}
impl MediaProjectionLifetime {
    /// A pending writer must settle before classifying this projection.
    pub fn settling(&self) -> bool {
        self.settling
    }
    /// Also completes if publication raced the first poll of this future.
    pub async fn changed(&self) {
        self.generation.invalidated().await;
    }
}

struct TaskLifetime {
    grant: Generation,
    task: Generation,
    owner: RuntimeCredentialWitness,
}

/// Exact credential, delegation, and optional native invocation dependencies.
pub struct MediaBindingLifetime {
    issuer: RuntimeCredentialWitness,
    task: Option<TaskLifetime>,
    until: i64,
}
impl MediaBindingLifetime {
    /// Unix seconds, including both backing credentials and the grant limit.
    pub fn expires_at(&self) -> i64 {
        self.until
    }

    /// A caller arms the grant expiry independently of these latches.
    pub async fn changed(&self) {
        if let Some(task) = &self.task {
            tokio::select! {
                _ = self.issuer.invalidated() => {},
                _ = task.owner.invalidated() => {},
                _ = task.grant.invalidated() => {},
                _ = task.task.invalidated() => {},
            }
        } else {
            self.issuer.invalidated().await;
        }
    }
}

impl Store {
    /// Inspect one installed Session only. None means the projected
    /// Session is absent or no longer attachable. No SQL or network IO.
    pub fn media_projection_lifetime(&self, id: &str) -> Result<Option<MediaProjectionLifetime>> {
        let owner = self.require_runtime_owner()?;
        Ok(owner
            .memberships
            .projection_lifetime(id)?
            .map(|(generation, settling)| MediaProjectionLifetime {
                generation,
                settling,
            }))
    }

    /// Install wake dependencies for an authenticated transport subject.
    /// The caller must independently authorize its particular Session,
    /// including the configured route for a selected browser video leg.
    pub fn media_binding_lifetime(&self, subject: &str) -> Result<MediaBindingLifetime> {
        let owner = self.require_runtime_owner()?;
        let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
        let credential = |id: &str| writer.direct.session_caller(self, id).map(|(_, pin)| pin);
        if subject.starts_with(TASK_PRINCIPAL_PREFIX) {
            let (id, issuing, limit, grant) =
                writer.task_grants.media_lifetime(task_grant_id(subject)?)?;
            let (backing, task) = writer.work.media_lifetime(&id)?;
            let issuer = credential(&issuing)?;
            let owner = if backing == issuing {
                issuer.clone()
            } else {
                credential(&backing)?
            };
            let until = limit.min(issuer.deadline()).min(owner.deadline());
            Ok(MediaBindingLifetime {
                issuer,
                until,
                task: Some(TaskLifetime { owner, task, grant }),
            })
        } else {
            let issuer = credential(subject)?;
            Ok(MediaBindingLifetime {
                until: issuer.deadline(),
                issuer,
                task: None,
            })
        }
    }
}
