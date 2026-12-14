//! One complete current physical footprint for durable Session role projection.
//! This grants no role command; the host must bind only the already stored role.
mod roster;
use super::*;
use std::collections::{BTreeMap, BTreeSet};
pub struct SessionRoleMediaRead {
    roster: Option<crate::runtime_membership::Generation>,
    enrollment: Option<crate::runtime_membership::Generation>,
    native: BTreeMap<String, NativeMediaRead>,
    telephone: BTreeMap<String, crate::TelephoneMediaRead>,
}
impl SessionRoleMediaRead {
    pub fn current(&self) -> bool {
        (!self.native.is_empty() || !self.telephone.is_empty())
            && self.roster.as_ref().is_none_or(|r| r.current())
            && self.enrollment.as_ref().is_none_or(|r| r.current())
            && self.native.values().all(NativeMediaRead::current)
            && self
                .telephone
                .values()
                .all(crate::TelephoneMediaRead::current)
    }
    pub fn native(&self, id: &str) -> Option<&NativeMediaRead> {
        self.native.get(id)
    }
    pub fn telephone(&self, id: &str) -> Option<&crate::TelephoneMediaRead> {
        self.telephone.get(id)
    }
}
impl Store {
    pub fn try_session_role_media_read(
        &self,
        native: &[Arc<NativeMediaOrigin>],
        telephone: &[Arc<crate::TelephoneMediaOrigin>],
        conversation: &str,
        session: &str,
        participant: &str,
        epoch: u64,
    ) -> Result<SessionRoleMediaRead> {
        if native.len() + telephone.len() > self.limits().connections
            || native.is_empty() && telephone.is_empty()
            || native
                .iter()
                .any(|n| n.runtime_successor_current().is_some() && n.session_active().is_none())
        {
            return Err(Error::forbidden());
        }
        // A Session-issued origin is never resolved from legacy metadata,
        // even during turnover. A mixed scene checks the other origins only.
        let legacy = !telephone.is_empty() || native.iter().any(|n| n.session_active().is_none());
        let database = legacy.then(|| self.try_connection()).transpose()?;
        let connection = || database.as_deref().ok_or_else(Error::forbidden);
        let mut required = Vec::new();
        for source in native {
            if let Some(active) = source.session_active() {
                current_owner(self, source)?;
                required.extend(active.facts()?.1);
            } else {
                required.extend(facts(self, connection()?, source)?.1);
            }
        }
        for source in telephone {
            required.extend(self.telephone_established_scopes(connection()?, source)?);
        }
        let held = self.try_acquire_authority(&AuthorityScope::merged(&required)?)?;
        let mut required = Vec::new();
        let mut seen = BTreeSet::new();
        let mut native_reads = BTreeMap::new();
        let mut telephone_reads = BTreeMap::new();
        let owner = self.require_runtime_owner()?;
        for source in native {
            if source.session_active().is_some() {
                let mut read = self.session_media_read(source, None, Some(&held))?;
                let view = read.target();
                if view.connection.state != "ready"
                    || view.connection.conversation_id != conversation
                    || view.connection.session_id != session
                    || view.connection.participant_id != participant
                    || view.connection.membership_epoch != epoch
                    || !seen.insert((
                        view.connection.connection_id.clone(),
                        view.connection.generation,
                    ))
                {
                    return Err(Error::forbidden());
                }
                read.expires_at = read.expires_at.min(crate::now() + 5);
                if native_reads
                    .insert(source.runtime_connection_id().to_owned(), read)
                    .is_some()
                {
                    return Err(Error::forbidden());
                }
                continue;
            }
            let c = connection()?;
            let (view, scopes, expires) = facts(self, c, source)?;
            if view.connection.conversation_id != conversation
                || view.connection.session_id != session
                || view.connection.participant_id != participant
                || view.connection.membership_epoch != epoch
                || !seen.insert((
                    view.connection.connection_id.clone(),
                    view.connection.generation,
                ))
            {
                return Err(Error::forbidden());
            }
            required.extend(scopes);
            let may_subscribe = subscription_permission(c, source)?;
            native_reads.insert(
                source.runtime_connection_id().into(),
                NativeMediaRead {
                    _live: None,
                    _source_live: None,
                    established: None,
                    target: view,
                    source: None,
                    _scopes: held.clone(),
                    owner: owner.clone(),
                    expires_at: expires.min(crate::now() + 5),
                    may_subscribe,
                },
            );
        }
        for source in telephone {
            let read = self.telephone_media_established_in(
                connection()?,
                source.clone(),
                held.clone(),
                crate::now() + 5,
            )?;
            let s = read.snapshot();
            if s.conversation_id != conversation
                || s.session_id != session
                || s.participant_id != participant
                || s.membership_epoch != epoch
                || !seen.insert((s.connection_id.clone(), s.generation))
            {
                return Err(Error::forbidden());
            }
            required.extend(self.telephone_established_scopes(connection()?, source)?);
            telephone_reads.insert(s.runtime_connection_id.clone(), read);
        }
        if native_reads.len() != native.len()
            || telephone_reads.len() != telephone.len()
            || native_reads
                .keys()
                .any(|id| telephone_reads.contains_key(id))
            || !self.authority_covers(&held, &required)
        {
            return Err(Error::forbidden());
        }
        let mut expected = if let Some(c) = database.as_deref() {
            self.legacy_role_sources(c, conversation, session, participant, epoch)?
        } else {
            BTreeSet::new()
        };
        // Never infer absence of an older adapter from the caller's
        // list. Enrollment and its invalidation fence travel together.
        let enrollment = native
            .iter()
            .any(|n| n.session_active().is_some())
            .then(|| {
                owner.memberships.enrollment(
                    conversation,
                    session,
                    participant,
                    epoch,
                    expected.len(),
                )
            })
            .transpose()?;
        let roster = self.check_role_roster(
            native,
            conversation,
            session,
            participant,
            epoch,
            &mut expected,
        )?;
        if expected != seen {
            return Err(Error::forbidden());
        }
        let read = SessionRoleMediaRead {
            roster,
            enrollment,
            native: native_reads,
            telephone: telephone_reads,
        };
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}
