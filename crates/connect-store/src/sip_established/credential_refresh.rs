//! Resolve both sides of the retained ordinary SIP edge while the exact native
//! rotation is reserved. Index the immutable result before releasing SQL.
use super::*;
use crate::{NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan, PeerAuthorityGuard};

impl Store {
    pub fn stage_credential_sip_pair(
        &self,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        native: &Arc<NativeMediaOrigin>,
        request: &SipCutRequest,
        native_receives: bool,
    ) -> Result<Option<SipCutPermit>> {
        let owner = self.require_runtime_owner()?;
        let c = self.try_connection()?;
        attempt.validate_rtp_preparation(self, &c, plan, proof)?;
        let target = plan
            .targets()
            .iter()
            .find(|target| Arc::ptr_eq(target.next(), native))
            .ok_or_else(Error::forbidden)?;
        let (conversation, session) = match &request.phone {
            SipCutPeer::Initial(phone) => {
                (&phone.source().conversation_id, &phone.source().session_id)
            }
            SipCutPeer::Established(phone) => (
                &phone.snapshot().conversation_id,
                &phone.snapshot().session_id,
            ),
            SipCutPeer::Installed(phone) => {
                (&phone.facts().conversation_id, &phone.facts().session_id)
            }
        };
        if native.conversation_id() != conversation || native.session_id() != session {
            return Err(Error::forbidden());
        }
        let original = self.credential_sip_pair(&c, &owner, target.original(), request)?;
        let actor =
            crate::identity::actor_from_connection(&c, &proof.metadata.actor.credential_id)?;
        if !actor.permits("connection.offer")
            || (native_receives && !actor.permits("stream.subscribe"))
            || !actor.permits_recipient(&original.phone.member.identity_id)
        {
            // Only an exact selected successor's real rights reduction may
            // omit an edge. A metadata/projection failure aborts preparation.
            return Ok(None);
        }
        let native = Arc::new(attempt.rtp_origin(plan, native)?);
        let request = request.clone();
        let capture = move |store: &Store, c: &Connection, owner: &Arc<InstallationOwnership>| {
            store.credential_sip_pair(c, owner, &native, &request)
        };
        let checked = Arc::new(capture(self, &c, &owner)?);
        if !proof.current() || !plan.current() {
            return Err(Error::forbidden());
        }
        // The retained SIP route owner may be outside the original signed
        // conversation Writer. Current facts and insertion run in the same
        // process-owned SQL interval. Subsequently only exact indexed
        // authority changes can fence the installed pair.
        let binding = self.publish_sip_checked(&owner, checked.clone(), (), capture)?;
        Ok(Some(SipCutPermit { binding, checked }))
    }

    fn credential_sip_pair(
        &self,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        native: &NativeMediaOrigin,
        request: &SipCutRequest,
    ) -> Result<Checked> {
        self.require_sip_native_pair_context(c, request.phone.connection_id(), native, None)?;
        let peer = self.established_sip_peer(c, native, owner, &request.native_audio)?;
        let phone = request.phone.facts(self, c, Some(&peer))?;
        Ok(Checked {
            phone,
            peer: Some(peer),
        })
    }
}
