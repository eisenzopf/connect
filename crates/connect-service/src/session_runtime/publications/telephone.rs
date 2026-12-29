//! A SIP successor is observed with its own live route lifetime. A closed
//! line and a historical journal receipt cannot restore connection authority.
use super::*;
impl SessionRuntime {
    /// Called under the owner's exact publication turn after Core's commit.
    pub(crate) fn project_telephone_publication(
        &self,
        slot: SlotRef,
        s: &Session,
        previous: &PeerConnectionProjection,
        line: &Arc<Line>,
        target: ConnectionState,
        record: &str,
    ) -> bool {
        let old = &previous.connection;
        let v = &previous.session;
        let Some(bound) = self.attached(&target.connection_id) else {
            return false;
        };
        let Some(a) = s.attachment(&bound.runtime) else {
            return false;
        };
        if !line.covers(slot, &bound.runtime, a.generation, &target, record)
            || bound.slot != slot
            || bound.conversation.as_ref() != old.conversation_id
            || bound.conversation_k != Some(v.conversation_k)
            || bound.identity.as_ref() != v.actor.identity_id
            || bound.membership_epoch != Some(target.membership_epoch)
            || target.replaces.as_deref() != Some(old.connection_id.as_str())
            || target.session_id != old.session_id
            || target.participant_id != old.participant_id
            || target.membership_epoch != old.membership_epoch
            || old.generation.checked_add(1) != Some(target.generation)
            || target.state != "ready"
            || target.revision != 2
            || target
                .stream_revision
                .is_none_or(|r| !(3..=9_007_199_254_740_991).contains(&r))
            || a.participant.as_str() != target.participant_id
            || a.membership_epoch != target.membership_epoch
            || !matches!(a.state, connect_session_runtime::AttachmentState::Active)
            || s.conversation() != Some(old.conversation_id.as_str())
        {
            return false;
        }
        self.publications.stage(
            slot,
            v.conversation_k,
            &old.conversation_id,
            record,
            Observation {
                topology: s.topology_revision(),
                target,
                runtime: bound.runtime,
                generation: a.generation,
                stay: a.stay,
                identity: bound.identity,
                origin: Origin::Telephone(Arc::downgrade(line)),
                claimed_candidate: false,
            },
        )
    }
}
