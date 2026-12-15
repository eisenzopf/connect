//! A Session peer can only rotate while its original writer still owns
//! every target. No connection, operation, or refresh row outlives the
//! physical peer. Only an exact Core observation publishes a new signer.
use super::*;
use std::sync::atomic::{AtomicU8, Ordering};

const ADMITTED: u8 = 0;
const RESERVED: u8 = 1;
const STARTED: u8 = 2;
const PUBLISHING: u8 = 3;
const APPLIED: u8 = 4;
const STOPPED: u8 = 5;

#[derive(Default)]
pub(super) struct Token(AtomicU8);

impl Token {
    fn advance(&self, previous: u8, next: u8) -> Result<()> {
        self.0
            .compare_exchange(previous, next, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| {
                Error::new(
                    "reconciliation-required",
                    "Original credential transition already consumed",
                )
            })
    }
}

pub(super) struct Attempt {
    token: Arc<Token>,
    pairs: Vec<(Arc<NativeMediaOrigin>, Arc<NativeMediaOrigin>, u64)>,
}

impl NativeCredentialRefreshPlan {
    pub(super) fn reserve_session(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
        refresh: &str,
        token: &Arc<Token>,
    ) -> Result<NativeCredentialRefreshAttempt> {
        let write_scopes: Vec<_> = proof
            ._scopes
            .read_scopes()
            .iter()
            .map(AuthorityScope::write_scope)
            .collect();
        if !store.authority_covers(&proof._scopes, &write_scopes) {
            return Err(Error::forbidden());
        }
        let mut pairs = Vec::with_capacity(self.targets.len());
        let mut rows = Vec::with_capacity(self.targets.len());
        for t in &self.targets {
            if !t.original.same_session_lease(&t.next)
                || t.original
                    .session_active()
                    .ok_or_else(Error::forbidden)?
                    .refresh_revision()?
                    != t.stream_revision
            {
                return Err(Error::forbidden());
            }
            pairs.push((t.original.clone(), t.next.clone(), t.stream_revision));
            rows.push(Reserved {
                id: refresh.into(),
                parent: t.original.offer_record_id().into(),
                epoch: t.next.credential_epoch,
                snapshot: snapshot(t, &self.binding)?,
            });
        }
        token.advance(ADMITTED, RESERVED)?;
        Ok(NativeCredentialRefreshAttempt {
            owner: self.owner.clone(),
            runtime: self.runtime.clone(),
            refresh: refresh.into(),
            rows,
            writer: Arc::downgrade(&proof._scopes),
            write_scopes,
            session: Some(Attempt {
                token: token.clone(),
                pairs,
            }),
        })
    }
}

impl Attempt {
    pub(super) fn prepared(&self, plan: &NativeCredentialRefreshPlan) -> Result<()> {
        if !plan
            .session
            .as_ref()
            .is_some_and(|t| Arc::ptr_eq(t, &self.token))
            || self.token.0.load(Ordering::Acquire) != RESERVED
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(super) fn begin(&self, plan: &NativeCredentialRefreshPlan) -> Result<()> {
        self.prepared(plan)?;
        for (old, next, revision) in &self.pairs {
            if old
                .session_active()
                .ok_or_else(Error::forbidden)?
                .refresh_revision()?
                != *revision
                || !next.session_active().is_some_and(|a| a.current())
            {
                return Err(Error::forbidden());
            }
        }
        self.token.advance(RESERVED, STARTED)
    }

    pub(super) fn publish(&self, owner: &InstallationOwnership) -> Result<()> {
        if self.token.0.load(Ordering::Acquire) == APPLIED {
            return Ok(());
        }
        self.token.advance(STARTED, PUBLISHING)?;
        owner.session_offers.rotate_credentials(&self.pairs)?;
        self.token.advance(PUBLISHING, APPLIED)
    }

    pub(super) fn stop(&self, uncertain: bool) -> Result<()> {
        self.token
            .advance(if uncertain { STARTED } else { RESERVED }, STOPPED)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_receipt_never_reissues_or_publishes_after_an_uncertain_effect() {
        let token = Token::default();
        assert!(token.advance(STARTED, PUBLISHING).is_err());
        token.advance(ADMITTED, RESERVED).unwrap();
        token.advance(RESERVED, STARTED).unwrap();
        assert!(token.advance(RESERVED, STARTED).is_err());
        token.advance(STARTED, STOPPED).unwrap();
        assert!(token.advance(STARTED, PUBLISHING).is_err());
        assert!(token.advance(ADMITTED, RESERVED).is_err());
    }
}
