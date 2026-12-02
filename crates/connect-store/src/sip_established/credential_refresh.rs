//! A signed endpoint's exact credential successor alongside the same phone.
use super::*;
use crate::{NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan, PeerAuthorityGuard};

impl Store {
    pub fn stage_credential_sip_pair(&self, plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt, proof: &PeerAuthorityGuard,
        native: &Arc<NativeMediaOrigin>, request: &SipCutRequest,
    ) -> Result<SipCutPermit> {
        let owner = self.require_runtime_owner()?;
        let c = self.try_connection()?;
        attempt.validate_rtp_preparation(self, &c, plan, proof)?;
        let native = Arc::new(attempt.rtp_origin(plan, native)?);
        let request = request.clone();
        let capture = move |store: &Store, c: &Connection, owner: &Arc<InstallationOwnership>| {
            store.require_sip_native_pair_context(c, request.phone.connection_id(), &native, None)?;
            let peer = store.established_sip_peer(c, &native, owner, &request.native_audio)?;
            let phone = request.phone.facts(store, c, Some(&peer))?;
            Ok(Checked { phone, peer: Some(peer) })
        };
        let checked = Arc::new(capture(self, &c, &owner)?);
        if !self.authority_covers(&proof._scopes, &checked.phone.scopes)
            || checked.peer.as_ref().is_none_or(|peer| !self.authority_covers(&proof._scopes, &peer.scopes))
            || !proof.current() || !plan.current() { return Err(Error::forbidden()); }
        let binding = self.publish_sip_checked(&owner, checked.clone(), (), capture)?;
        Ok(SipCutPermit { binding, checked })
    }
}
