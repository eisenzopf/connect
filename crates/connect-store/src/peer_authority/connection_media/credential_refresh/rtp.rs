//! Prospective credential facts sealed exclusively for installed RTP.
use super::*;

pub(in crate::peer_authority::connection_media) struct RtpCredentialProjection {
    owner: Weak<InstallationOwnership>,
    runtime: String,
    refresh: String,
    row: Reserved,
    permit: Option<session::Permit>,
    predecessor: Arc<NativeMediaOrigin>,
}

impl RtpCredentialProjection {
    pub(in crate::peer_authority::connection_media) fn session_permit_current(&self) -> bool {
        self.permit.as_ref().is_some_and(session::Permit::current)
    }

    pub(in crate::peer_authority::connection_media) fn predecessor(&self) -> &NativeMediaOrigin {
        &self.predecessor
    }

    pub(in crate::peer_authority::connection_media) fn require_current(
        &self,
        store: &Store,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<()> {
        owner(store, &self.owner, &self.runtime)?;
        if self.row.parent != origin.offer_record_id() || self.row.epoch != origin.credential_epoch
        {
            return Err(Error::forbidden());
        }
        let (state, started) = exact_row(c, &self.runtime, &self.refresh, &self.row)?;
        match (state.as_str(), started) {
            // Core must select the exact credential before Service can use
            // this privately installed seat.
            ("prepared", _) => require_recorded_epoch(store, c, &self.predecessor, false),
            ("applied", true) => require_recorded_epoch(store, c, origin, false),
            _ => Err(Error::forbidden()),
        }
    }
}

impl NativeCredentialRefreshAttempt {
    pub(crate) fn validate_rtp_preparation(
        &self,
        store: &Store,
        c: &Connection,
        plan: &NativeCredentialRefreshPlan,
        proof: &PeerAuthorityGuard,
    ) -> Result<()> {
        self.validate_credential_stage(store, Some(c), plan, proof)
    }

    // A private Session projection requires its still-reserved rotation
    // token and original writer. No projected origin grants a public read.
    pub(in crate::peer_authority::connection_media) fn validate_credential_stage(
        &self,
        store: &Store,
        c: Option<&Connection>,
        plan: &NativeCredentialRefreshPlan,
        proof: &PeerAuthorityGuard,
    ) -> Result<()> {
        let actual = owner(store, &self.owner, &self.runtime)?;
        if !plan.current()
            || !proof.current()
            || !Arc::ptr_eq(&actual, &proof._owner)
            || !self
                .writer
                .upgrade()
                .is_some_and(|held| Arc::ptr_eq(&held, &proof._scopes))
            || !store.authority_covers(&proof._scopes, &self.write_scopes)
            || plan.runtime != self.runtime
            || self.rows.len() != plan.targets.len()
        {
            return Err(Error::forbidden());
        }
        if let Some(session) = &self.session {
            return session.prepared(plan);
        }
        let c = c.ok_or_else(Error::forbidden)?;
        for row in &self.rows {
            let (state, started) = exact(c, self, row)?;
            if state != "prepared" || started {
                return Err(Error::forbidden());
            }
        }
        Ok(())
    }

    pub(crate) fn rtp_origin(
        &self,
        plan: &NativeCredentialRefreshPlan,
        origin: &Arc<NativeMediaOrigin>,
    ) -> Result<NativeMediaOrigin> {
        let mut resolved = origin.as_ref().clone();
        if let Some(target) = plan
            .targets
            .iter()
            .find(|target| Arc::ptr_eq(&target.next, origin))
        {
            let row = self
                .rows
                .iter()
                .find(|row| row.parent == target.original.offer_record_id())
                .filter(|row| row.epoch == target.next.credential_epoch)
                .ok_or_else(Error::forbidden)?;
            if row.snapshot != snapshot(target, &plan.binding)? {
                return Err(Error::forbidden());
            }
            resolved.rtp_credential_projection = Some(Arc::new(RtpCredentialProjection {
                owner: self.owner.clone(),
                runtime: self.runtime.clone(),
                refresh: self.refresh.clone(),
                row: row.clone(),
                predecessor: target.original.clone(),
                permit: plan.session.as_ref().map(session::Token::permit),
            }));
        }
        Ok(resolved)
    }
}
