//! A SIP successor is observed with its own live route lifetime. A closed
//! line and a historical journal receipt cannot restore connection authority.
use super::*;
impl SessionRuntime {
    /// Core can have switched the audio before the journal confirms the move.
    /// Only the exact committed attachment can become a source of new signals.
    pub(crate) async fn committed_telephone(
        &self,
        slot: SlotRef,
        record: &str,
        line: &Arc<Line>,
    ) -> Option<PublishedTelephone> {
        loop {
            let settled = self.publications.1.notified();
            tokio::pin!(settled);
            settled.as_mut().enable();
            let ready = {
                let published = self.publications.0.lock().ok()?;
                let sid = published.slots.get(&slot)?;
                let series = published.sessions.get(sid)?;
                (!series.pending.contains_key(record)).then(|| sid.clone())
            };
            if let Some(sid) = ready {
                return self
                    .published_telephones(&sid)
                    .ok()?
                    .into_iter()
                    .find(|p| Arc::ptr_eq(&p.line, line));
            }
            settled.await;
        }
    }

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
