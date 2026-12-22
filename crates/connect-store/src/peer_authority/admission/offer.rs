//! Installed offer admission never opens the command database. The second
//! scope resolution is the only fresh check under the acquired readers.
use super::*;

impl Store {
    pub(super) fn resident_offer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
            return Err(Error::forbidden());
        };
        let owner = self.require_runtime_owner()?;
        let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
        let resolve = || {
            let signed = installed
                .direct
                .session_signatures(request)?
                .ok_or_else(Error::forbidden)?;
            let checked = checks::resident_offer(self, request, signed.entries)?;
            if !signed.pins.iter().all(|p| p.current_in(self)) {
                return Err(Error::forbidden());
            }
            Ok(checked)
        };
        wait.check()?;
        let initial = resolve()?;
        let guard = self.acquire_authority(&AuthorityScope::merged(&initial.scopes)?, wait)?;
        let checked = resolve()?;
        if !self.authority_covers(&guard, &checked.scopes) {
            return Err(Error::forbidden());
        }
        if installed
            .sdp
            .preparations
            .contains_name(&intent.connection_id)?
            || installed
                .prior_operations
                .prior_connection(&intent.connection_id)
            || crate::transitions::private_execution::sip::reservation::name_taken(
                &owner,
                &intent.connection_id,
            )?
        {
            return Err(Error::new(
                "conflict",
                "Connection name is already reserved",
            ));
        }
        let witness = checked
            .credential_sources
            .pin(&owner, checked.expires_at)?
            .ok_or_else(Error::forbidden)?;
        let issuer =
            connection_projection::Issuer::capture(request, &checked.metadata, &checked.key, true)
                .ok_or_else(Error::forbidden)?;
        let proof = PeerAuthorityGuard {
            controller_pair: None,
            session_admission: None,
            offer_issuer: Some(issuer),
            successor: None,
            credential_witness: Some(witness),
            membership: Some(checked.membership.ok_or_else(Error::forbidden)?),
            replacement_record: None,
            offer_access: None,
            native_member: Some(checked.offer_member.ok_or_else(Error::forbidden)?),
            _owner: owner,
            _scopes: guard,
            metadata: checked.metadata,
            key: checked.key,
            expires_at: checked.expires_at,
            request: request.clone(),
            creation_id: None,
        };
        wait.check()?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(proof)
    }
}
