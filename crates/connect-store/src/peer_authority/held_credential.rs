//! Borrow credential and enrollment facts only from this installation's
//! live peer guard. Enrollment receipts fence the enrolled subject, and
//! delegation writers fence the child identity alongside the issuer.
use super::*;

impl Store {
    pub fn held_peer_enrollment<'a>(
        &self,
        proof: &'a PeerAuthorityGuard,
        credential: &str,
    ) -> Result<Option<&'a crate::EnrollmentCredentialBinding>> {
        let metadata = &proof.metadata;
        let actor = &metadata.actor;
        let now = crate::now();
        let identity = [AuthorityScope::identity(
            &actor.identity_id,
            AuthorityMode::Read,
        )?];
        if !Arc::ptr_eq(&self.require_runtime_owner()?, &proof._owner)
            || !proof.current()
            || metadata.issued_at > now
            || proof.key.not_before > now
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
            || actor.credential_id != credential
            || proof.key.identity_id != actor.identity_id
            || proof.key.device_id != proof.request.device.id
            || proof.key.algorithm.as_str() != proof.request.algorithm
            || !(self.authority_covers(&proof._scopes, &identity)
                || proof
                    .session_admission
                    .as_ref()
                    .is_some_and(|signed| signed.covers_enrollment(self, &identity)))
        {
            return Err(Error::forbidden());
        }
        if let Some(binding) = &metadata.enrollment {
            if binding.identity_id != actor.identity_id
                || binding.device_id != proof.key.device_id
                || binding.key_id != proof.key_id()
            {
                return Err(Error::forbidden());
            }
        }
        Ok(metadata.enrollment.as_deref())
    }
}
