//! Current target facts for a protected initializer; these are not an IO grant.
use super::*;
pub struct NativeConsultationTarget {
    pub identity_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub kind: String,
    pub present: bool,
    pub registered: bool,
    /// Original protected reservation, never inferred from public presence.
    pub candidate_kind: Option<String>,
}
impl Store {
    pub fn native_consultation_target(
        &self,
        origin: &NativeConsultationOrigin,
    ) -> Result<NativeConsultationTarget> {
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                origin.require(self, &c).map(|(_, scopes)| scopes)
            },
        )?;
        let c = self.connection()?;
        let (actor, scopes) = origin.require(self, &c)?;
        if !self.authority_covers(&held, &scopes) {
            return Err(Error::forbidden());
        }
        let TransitionIntent::Consult {
            private_participants,
            ..
        } = &origin.request.intent
        else {
            return Err(Error::forbidden());
        };
        if private_participants.len() != 2 {
            return Err(Error::new(
                "unsupported-media-profile",
                "Private initialization requires two private Participants",
            ));
        }
        let primary = origin
            .request
            .connection_id
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let session = &origin.request.session_id;
        let moved = crate::transitions::waiting_telephone::on_call(&c, session, primary)?;
        let primary_pid = match moved {
            // No slot of the Store names a telephone that a call moved to.
            Some(line) => line.facts().participant_id.clone(),
            None => crate::peer_authority::connection_participant(&c, session, primary)?,
        };
        if !private_participants.contains(&primary_pid) {
            return Err(Error::forbidden());
        }
        let target = private_participants
            .iter()
            .find(|p| **p != primary_pid)
            .ok_or_else(Error::forbidden)?;
        let (identity, epoch, kind, candidate_kind) = if let Some(parent) =
            native_control::parent(&c, origin.record_id())?
        {
            let admission = &parent.admission;
            if parent.progress.original_digest != origin.digest
                || parent.progress.session != origin.request.session_id
                || parent.progress.issuer != actor.identity_id
                || admission.connection.as_ref() != Some(primary)
                || admission.runtime != origin.runtime
            {
                return Err(Error::forbidden());
            }
            let (identity, epoch) = admission.members.get(target).ok_or_else(Error::forbidden)?;
            let member =
                crate::audience::member(&c, identity, &origin.request.conversation_id, true)?;
            let person = crate::identity::directory::lookup(&c, identity)?;
            if member.participant_id != *target
                || member.membership_epoch != *epoch
                || member.identity_id != *identity
                || person.revoked
                || person.tenant_id != admission.tenant
                || member.kind.as_str() != person.kind
            {
                return Err(Error::forbidden());
            }
            let kind = private_execution::links::media::target_kind(&c, &parent, target, *epoch)?;
            (identity.clone(), *epoch, person.kind, kind)
        } else {
            if let Some(names) = crate::operations::application::history::installed(&c)? {
                let tenant = authority::tenant(&c, &actor)?;
                if names.record(&tenant, &actor.identity_id, &origin.request.operation_id)
                    != Some(origin.record_id())
                {
                    return Err(Error::forbidden());
                }
            }
            let (identity,epoch,kind,identity_kind):(String,u64,String,String)=c.query_row("SELECT p.identity_id,p.membership_epoch,p.kind,i.kind FROM handoff_members m JOIN connect_current_participants_v161 p ON p.participant_id=m.participant_id AND p.identity_id=m.identity_id AND p.membership_epoch=m.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 WHERE m.operation_record_id=?1 AND m.participant_id=?2",params![origin.record,target],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(|_|Error::forbidden())?;
            if kind != identity_kind {
                return Err(Error::forbidden());
            }
            let candidate_kind:Option<String>=c.query_row("SELECT candidate_kind FROM consultation_candidate_bindings WHERE operation_record_id=?1",[&origin.record],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
            (identity, epoch, kind, candidate_kind)
        };
        let present = crate::runtime_membership::adapters::present(
            &c,
            &origin.request.session_id,
            target,
            epoch,
        )?
        .is_some_and(|current| current.identity == identity);
        Ok(NativeConsultationTarget {
            identity_id: identity,
            participant_id: target.clone(),
            membership_epoch: epoch,
            kind,
            present,
            registered: candidate_kind.is_some(),
            candidate_kind,
        })
    }
}
