//! Freeze the signed command admission inputs when the Session is transferred.
//! Peer identity and signature validation still precede the normal intent journal.
use super::*;
use crate::transitions::authority::{self, Sources};
use connect_protocol::{membership::ContentKind, transitions::TransitionRequest};

pub(super) struct AdmissionFacts {
    initiator: connect_protocol::membership::MemberView,
    resource_owner: String,
    topology: u64,
    endpoint_revisions: BTreeMap<String, u64>,
    original_members: BTreeSet<String>,
    established: BTreeSet<String>,
}

impl AdmissionFacts {
    pub(super) fn watch_initiator(&self, keys: &mut BTreeSet<Key>) {
        keys.insert(Key::new("identity", &self.initiator.identity_id, None));
        keys.insert(Key::new(
            "participant",
            &self.initiator.participant_id,
            None,
        ));
    }

    pub(super) fn capture(
        store: &Store,
        c: &Connection,
        sources: &[Arc<NativeMediaOrigin>],
        session: &str,
    ) -> Result<Self> {
        let conversation = sources
            .first()
            .ok_or_else(Error::forbidden)?
            .conversation_id();
        let session_view = crate::runtime_membership::adapters::ready(c, conversation, session)?;
        let initiator = &session_view.initiator_identity;
        let topology = session_view.session.topology_revision;
        let resource_owner =
            crate::audience::source_owner(c, conversation, ContentKind::Session, session)?
                .ok_or_else(Error::forbidden)?;
        let mut facts = Self {
            initiator: crate::audience::member(c, initiator, conversation, true)?,
            resource_owner,
            topology,
            endpoint_revisions: BTreeMap::new(),
            original_members: BTreeSet::new(),
            established: BTreeSet::new(),
        };
        for src in sources {
            let held = held_connection(c, session, src.connection_id())?;
            let issued = if held.is_none() {
                authority::issued_connection(c, src.connection_id(), store.runtime_epoch())?
            } else {
                None
            };
            let retained = issued.as_ref().map(|slot| slot.retained);
            let (identity, state) = match (&held, issued) {
                (Some(live), _) if live.origin().is_same_rtp_incarnation(src) => {
                    (live.identity()?.to_owned(), "active".to_owned())
                }
                (Some(_), _) => return Err(Error::forbidden()),
                (None, Some(slot)) => {
                    let person = crate::identity::directory::lookup(c, &slot.identity)?;
                    if slot.session != session
                        || slot.runtime.as_deref() != Some(store.runtime_epoch())
                        || slot.endpoint != src.endpoint_id
                        || slot.participant != src.participant_id()
                        || slot.generation != src.generation()
                        || slot.epoch != src.membership_epoch()
                        || person.tenant_id != slot.tenant
                        || person.revoked
                    {
                        return Err(Error::forbidden());
                    }
                    (slot.identity, slot.state)
                }
                (None, None) => c.query_row(
                "SELECT n.identity_id,n.state FROM current_native_connections n JOIN identities i ON i.id=n.identity_id AND i.tenant_id=n.tenant_id WHERE n.id=?1 AND n.session_id=?2 AND n.observed_runtime_id=?3 AND n.endpoint_id=?4 AND n.participant_id=?5 AND n.generation=?6 AND n.membership_epoch=?7 AND i.revoked=0",
                params![src.connection_id(), session, store.runtime_epoch(), src.endpoint_id, src.participant_id, src.generation, src.membership_epoch],
                |r| Ok((r.get::<_, String>(0)?,r.get::<_,String>(1)?)),
            ).optional().map_err(|_| Error::storage())?.ok_or_else(Error::forbidden)?,
            };
            let (revision, _) = authority::verified_endpoint(c, &src.endpoint_id, &identity)?;
            facts
                .endpoint_revisions
                .insert(src.endpoint_id.clone(), revision);
            if crate::audience::original_to_identity(
                c,
                &identity,
                conversation,
                ContentKind::Session,
                session,
            )? {
                facts.original_members.insert(identity);
            }
            let established = match retained {
                Some(ready) => ready,
                None => authority::retained_ready(c, src.connection_id(), &state, store)?,
            };
            if established {
                facts.established.insert(src.connection_id().to_owned());
            }
        }
        Ok(facts)
    }
}

impl NativeSessionOwner {
    pub(crate) fn matches_admission(
        &self,
        actor: &crate::Actor,
        request: &TransitionRequest,
    ) -> bool {
        matches!(&request.intent, TransitionIntent::Handoff {
            source_participant, target_participant, candidate_connid: Some(candidate),
            role_scope: RoleScope::Session, outgoing: OutgoingDisposition::Observe, retained_connid, ..
        } if self.conversation == request.conversation_id
            && self.outgoing.actor.identity_id == actor.identity_id
            && source_participant == self.outgoing.source.participant_id()
            && target_participant == self.incoming.source.participant_id()
            && candidate == self.incoming.source.connection_id()
            && retained_connid == self.retained.source.connection_id()
            && request.connection_id.as_deref() == Some(self.outgoing.source.connection_id())
            && request.payload_extensions.get("consultation_record_id").and_then(|v|v.as_str()) == Some(&self.consultation))
    }

    /// Produce exactly the source generations/epochs for the original journal.
    /// The enrolled profile covers a signed outgoing participant with an explicit
    /// incoming native connection in a completed private consultation.
    pub(crate) fn admit_sources(
        &self,
        actor: &crate::Actor,
        request: &TransitionRequest,
    ) -> Result<Sources> {
        let TransitionIntent::Handoff {
            source_participant,
            target_participant,
            retained_connid,
            candidate_connid,
            role_scope: RoleScope::Session,
            outgoing: OutgoingDisposition::Observe,
            ..
        } = &request.intent
        else {
            return Err(Error::forbidden());
        };
        let frozen = &self.admission;
        if !self.live()
            || self.conversation != request.conversation_id
            || self.session != request.session_id
            || self.outgoing.actor.identity_id != actor.identity_id
            || crate::now() >= actor.expires_at
            || !actor.permits("session.handoff")
            || !frozen.original_members.contains(&actor.identity_id)
            || !actor.permits_recipient(&frozen.resource_owner)
            || source_participant != self.outgoing.source.participant_id()
            || target_participant != self.incoming.source.participant_id()
            || retained_connid != self.retained.source.connection_id()
            || request.connection_id.as_deref() != Some(self.outgoing.source.connection_id())
            || candidate_connid.as_deref() != Some(self.incoming.source.connection_id())
            || !self.outgoing.view.session.present
            || !["ready", "active", "preparing"]
                .contains(&self.incoming.view.connection.state.as_str())
            || !frozen
                .established
                .contains(self.outgoing.source.connection_id())
            || !frozen
                .established
                .contains(self.retained.source.connection_id())
            || !actor.permits_recipient(&frozen.initiator.identity_id)
        {
            return Err(Error::forbidden());
        }
        let state = self.decisions.lock().map_err(|_| Error::storage())?;
        if state.revoked || state.published {
            return Err(Error::forbidden());
        }
        // The original Session initiator remains an operation reader even when
        // its physical attachment has been retired in an earlier handoff.
        let mut members = BTreeMap::from([(
            frozen.initiator.participant_id.clone(),
            (
                frozen.initiator.identity_id.clone(),
                frozen.initiator.membership_epoch,
            ),
        )]);
        let mut connections = BTreeMap::new();
        for endpoint in self.endpoints() {
            let source = &endpoint.source;
            let member = &endpoint.view.session.actor;
            if !member.active
                || !actor.permits_recipient(&member.identity_id)
                || member.identity_id != endpoint.actor.identity_id
                || member.participant_id != source.participant_id
                || member.membership_epoch != source.membership_epoch
            {
                return Err(Error::forbidden());
            }
            members.insert(
                member.participant_id.clone(),
                (member.identity_id.clone(), member.membership_epoch),
            );
            connections.insert(source.connection_id().to_owned(), source.generation);
        }
        // Whether the revision is current is the call's state: told only
        // after the caller was found to reach all three devices.
        if request.expected_revision != frozen.topology {
            return Err(Error::new("conflict", "Session topology changed"));
        }
        Ok(Sources::from_session_owner(
            members,
            connections,
            frozen.endpoint_revisions.clone(),
            self.incarnation(),
        ))
    }
}
