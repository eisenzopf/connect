//! Startup snapshot for one explicitly configured outbound SIP account.
//! The witness only invalidates this immutable account. It cannot admit a
//! destination, subscriber, Session, call or network write.
use super::*;

fn identities(metadata: &CredentialMetadata) -> Result<Vec<AuthorityScope>> {
    let mut scopes = vec![AuthorityScope::identity(
        &metadata.actor.identity_id,
        AuthorityMode::Read,
    )?];
    if let Some(delegation) = &metadata.user_authorization {
        scopes.push(AuthorityScope::identity(
            &delegation.user_id,
            AuthorityMode::Read,
        )?);
    }
    Ok(scopes)
}

impl Store {
    /// Register revocation dependencies under the actor's authority fence.
    /// A concurrent mutation before the fence requires a fresh observation.
    /// No SQLite connection, reader or authority lock is kept by the caller.
    pub fn observe_runtime_telephone_route(
        &self,
        credential: &str,
        wait: &AuthorityWait,
    ) -> Result<(CredentialMetadata, RuntimeCredentialWitness)> {
        let owner = self.require_runtime_owner()?;
        let seen = self.seen();
        let mut meta = self.runtime_credential_metadata(credential, wait)?;
        let guard = self.acquire_authority(&identities(&meta)?, wait)?;
        if !seen.is_some_and(|s| s.holds()) {
            meta = self.runtime_credential_metadata(credential, wait)?;
        }
        if !guard.covers(&identities(&meta)?) || meta.actor.credential_id != credential {
            return Err(Error::forbidden());
        }
        meta.actor.require("sip_dial")?;
        let mut sources = credential_witness::Sources::default();
        sources.include_telephone_route(&meta);
        let witness = sources
            .pin(&owner, meta.actor.expires_at)?
            .ok_or_else(Error::forbidden)?;
        wait.check()?;
        if !witness.current_in(self) {
            return Err(Error::forbidden());
        }
        Ok((meta, witness))
    }
}
