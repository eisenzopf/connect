//! The synchronous library entry hands off *before* any legacy transaction.
//! The bridge is held by Store, so its reference back to the host is weak.
//! Loss of a mounted host must never fall through to an independent writer.
use super::*;
use crate::{canonical_runtime::Runtime, session_runtime::replace_submit::Caller};
use std::sync::{Arc, Weak};
use tokio::runtime::{Handle, RuntimeFlavor};

struct Route {
    host: crate::back_reference::BackRef<Runtime>,
    executor: Handle,
}
pub(crate) fn install(host: &Arc<Runtime>) -> Result<()> {
    let executor = Handle::try_current().map_err(|_| Error::storage())?;
    host.media
        .store
        .install_replacement_admission(Arc::new(Route {
            host: Arc::downgrade(host),
            executor,
        }))
}
impl connect_store::RuntimeReplacementAdmission for Route {
    fn admit(
        &self,
        metadata: &connect_store::CredentialMetadata,
        command: TransitionCommand,
        expires_at: Option<i64>,
        proof: Option<&connect_store::PeerAuthorityGuard>,
    ) -> Result<OperationRecord> {
        let host = self
            .host
            .upgrade()
            .filter(|h| !h.stop.is_cancelled())
            .ok_or_else(Error::forbidden)?;
        if metadata
            .actor
            .identity_id
            .starts_with(connect_protocol::tasks::TASK_PRINCIPAL_PREFIX)
        {
            return Err(Error::forbidden());
        }
        let bearer = crate::authentication::validated(metadata).map_err(|_| Error::forbidden())?;
        let mut binding = crate::StoreCredentialBinding::from_metadata(metadata, &bearer)?;
        if let Some(proof) = proof {
            let pin = proof
                .runtime_controller_witness()
                .ok_or_else(Error::forbidden)?;
            if !pin.current_in(&host.media.store) {
                return Err(Error::forbidden());
            }
            binding.controller = Some(pin);
        }
        let caller = Caller::of(binding.credential_id(), &binding);
        let issue = || {
            self.executor.block_on(async {
                let mut guard = None;
                submit_owner(
                    &host,
                    &caller,
                    &command,
                    None,
                    &mut guard,
                    Direct { proof, expires_at },
                )
                .await
            })
        };
        match Handle::try_current() {
            Err(_) => issue(),
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(issue)
            }
            // A synchronous call cannot drive its own single-threaded
            // executor while the Session lane is awaiting publication.
            Ok(_) => Err(Error::new(
                "unavailable",
                "Use the synchronous Store outside the single-threaded executor",
            )),
        }
    }
}

#[derive(Default)]
pub(super) struct Direct<'a> {
    pub(super) proof: Option<&'a connect_store::PeerAuthorityGuard>,
    pub(super) expires_at: Option<i64>,
}
impl Direct<'_> {
    pub(super) fn check(&self) -> Result<()> {
        if self.proof.is_some_and(|p| !p.current()) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(super) fn replay(&self, record: OperationRecord) -> Result<OperationRecord> {
        self.check()?;
        if self.expires_at.is_some() && self.expires_at != record.expires_at {
            return Err(Error::new(
                "conflict",
                "Replacement deadline differs from its original",
            ));
        }
        Ok(record)
    }
    pub(super) fn bound(
        &self,
        submit: &mut crate::session_runtime::replace::ReplaceSubmit,
    ) -> Result<()> {
        if let Some(expiry) = self.expires_at {
            let now = chrono::Utc::now().timestamp_millis();
            let within = remaining(expiry, now)?;
            submit.within = within;
            submit
                .scope
                .request
                .as_mut()
                .ok_or_else(Error::forbidden)?
                .expires_at = expiry;
        }
        Ok(())
    }
}
fn remaining(expiry: i64, now: i64) -> Result<u64> {
    expiry
        .checked_mul(1000)
        .and_then(|ms| ms.checked_sub(now))
        .filter(|duration| *duration > 0 && *duration <= MAX_OPERATION_TTL * 1000)
        .and_then(|duration| u64::try_from(duration).ok())
        .ok_or_else(|| Error::new("invalid-request", "Invalid replacement deadline"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn library_deadline_remains_absolute_after_authority_capture() {
        assert_eq!(remaining(104, 100123).ok(), Some(3877));
        assert_eq!(remaining(104, 103999).ok(), Some(1));
        assert!(remaining(104, 104000).is_err());
        assert!(remaining(i64::MAX, 0).is_err());
        assert!(remaining(MAX_OPERATION_TTL + 1, 0).is_err());
    }
}
