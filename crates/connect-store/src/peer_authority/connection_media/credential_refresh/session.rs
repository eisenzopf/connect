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

/// A private projection can outlive the worker that prepared it. Its
/// issuer must still own the reservation, or have published that signer.
pub(super) struct Permit {
    token: Arc<Token>,
}

impl Permit {
    pub(super) fn current(&self) -> bool {
        matches!(
            self.token.0.load(Ordering::Acquire),
            RESERVED | STARTED | PUBLISHING | APPLIED
        )
    }
}

impl Token {
    pub(super) fn permit(self: &Arc<Self>) -> Permit {
        Permit {
            token: self.clone(),
        }
    }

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

impl NativeCredentialRefreshAttempt {
    /// Negative witness for retained SIP directions. It grants no route
    /// and can never escape as a readable projected origin.
    pub fn retained_telephone_credential(
        &self,
        store: &Store,
        plan: &NativeCredentialRefreshPlan,
        proof: &PeerAuthorityGuard,
        previous: &Arc<NativeMediaOrigin>,
        successor: &Arc<NativeMediaOrigin>,
    ) -> Result<Arc<dyn Fn() -> bool + Send + Sync>> {
        self.validate_credential_stage(store, None, plan, proof)?;
        if !plan
            .targets()
            .iter()
            .any(|t| Arc::ptr_eq(t.original(), previous) && Arc::ptr_eq(t.next(), successor))
            || !previous.same_session_lease(successor)
            || !previous.session_offer_current()
        {
            return Err(Error::forbidden());
        }
        let origin = self.rtp_origin(plan, successor)?;
        let owner = current_owner(store, &origin)?;
        if !owner
            .session_offers
            .lookup(previous.session_id(), previous.connection_id())?
            .is_some_and(|registered| Arc::ptr_eq(&registered, previous))
            || origin.session_active().is_none_or(|active| {
                active.actor().credential_id != proof.metadata.actor.credential_id
            })
        {
            return Err(Error::forbidden());
        }
        // Only weak lifetime pins and the original token survive staging.
        // The route must not keep the predecessor, payload or owner alive.
        let installation = Arc::downgrade(&owner);
        // A retained receiver need not keep its original speaker role, but
        // a suspended membership must temporarily fence both directions.
        let guard = Arc::downgrade(origin.session_active().ok_or_else(Error::forbidden)?);
        let permit = self
            .session
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .token
            .permit();
        Ok(Arc::new(move || {
            permit.current()
                && guard.upgrade().is_some_and(|a| a.data_ready())
                && installation.upgrade().is_some_and(|o| o.current())
        }))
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
            .advance(if uncertain { STARTED } else { RESERVED }, STOPPED)?;
        // Previously issued direction witnesses can be retained separately
        // from the private projection. Fence their exact unpublished signer.
        for (_, next, _) in &self.pairs {
            next.retire_unpublished_credential();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_rtp_permit_fails_after_either_credential_rollback() {
        for uncertain in [false, true] {
            let token = Arc::new(Token::default());
            token.advance(ADMITTED, RESERVED).unwrap();
            let retained = token.permit();
            let attempt = Attempt {
                token,
                pairs: vec![],
            };
            assert!(retained.current());
            if uncertain {
                attempt.token.advance(RESERVED, STARTED).unwrap();
                assert!(retained.current());
            }
            attempt.stop(uncertain).unwrap();
            drop(attempt);
            assert!(!retained.current());
        }
    }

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
