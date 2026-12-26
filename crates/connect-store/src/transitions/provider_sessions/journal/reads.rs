use super::*;
use connect_protocol::events::{EventSource, JournalData, JournalEvent};

impl Call {
    fn direction(&self) -> ProviderCallDirection {
        if self.ingress.is_some() {
            ProviderCallDirection::Inbound
        } else {
            ProviderCallDirection::Outbound
        }
    }
    pub(in crate::transitions::provider_sessions) fn exact(
        &self,
        o: &ProviderSessionVoiceOrigin,
    ) -> Result<()> {
        let a = &self.admission;
        if self.id != o.id
            || o.credential != a.credential
            || o.source != a.source
            || o.policy != a.policy
            || o.expires != a.expires
            || o.direction != self.direction()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(in crate::transitions::provider_sessions) fn origin(
        &self,
        owner: &Arc<InstallationOwnership>,
        store: &Store,
    ) -> ProviderSessionVoiceOrigin {
        let a = &self.admission;
        ProviderSessionVoiceOrigin {
            owner: Arc::downgrade(owner),
            runtime: store.runtime_epoch().into(),
            credential: a.credential.clone(),
            id: self.id.clone(),
            source: a.source.clone(),
            policy: a.policy.clone(),
            expires: a.expires,
            direction: self.direction(),
        }
    }
    pub(in crate::transitions::provider_sessions) fn started(&self) -> (bool, bool) {
        (self.create.is_some(), self.end.is_some())
    }
    /// Another copy of this state accepted the call.
    pub(in crate::transitions::provider_sessions) fn foreign(&self, store: &Store) -> bool {
        self.admission.installation_copy.as_deref() != Some(store.authority.state_identity())
    }
    pub(in crate::transitions::provider_sessions) fn closed(&self) -> bool {
        self.closed.is_some()
    }
    pub(in crate::transitions::provider_sessions) fn source(&self) -> Source {
        self.admission.source.clone()
    }
    pub(in crate::transitions::provider_sessions) fn view(&self) -> ProviderSessionVoiceView {
        let s = &self.admission.source;
        let state = match self.projection.state {
            State::Voice(state) => state,
            State::Message(_) => VoiceState::Uncertain,
        };
        let private = [
            self.provider.as_ref(),
            self.control.as_ref(),
            self.quarantine.as_ref().and_then(|a| a.provider.as_ref()),
            self.quarantine.as_ref().and_then(|a| a.control.as_ref()),
        ];
        let ended_reason = self
            .reason
            .as_ref()
            .filter(|reason| {
                !reason.contains("://")
                    && !private
                        .into_iter()
                        .flatten()
                        .any(|v| !v.is_empty() && reason.contains(v.as_str()))
            })
            .cloned();
        ProviderSessionVoiceView {
            id: self.id.clone(),
            operation_id: s.request.operation_id.clone(),
            conversation_id: s.request.conversation_id.clone(),
            session_id: s.request.session_id.clone(),
            participant_id: s.target.participant_id.clone(),
            membership_epoch: s.target.membership_epoch,
            endpoint_id: s.endpoint_id.clone(),
            state: public_state(state),
            direction: self.direction(),
            remote_identity_verified: false,
            revision: self.revision,
            observed_at: self.observed,
            closed_at: self.closed,
            ended_reason,
            problem: if self.quarantine.is_some() && self.resolution.is_none() {
                Some("provider-binding-conflict".into())
            } else {
                self.refusal.clone()
            },
            local_media: false,
        }
    }
}

pub(crate) fn counts(c: &Connection) -> Result<(u64, u64)> {
    let Some(index) = installed(c) else {
        return Ok((0, 0));
    };
    let state = index.0.read().map_err(err)?;
    Ok((state.by_id.len() as u64, state.pending.len() as u64))
}
pub(crate) fn reserved(c: &Connection, record: &str, target: &str) -> Result<bool> {
    Ok(get(c, &name(record, target))?.is_some())
}
pub(crate) fn occupied(
    c: &Connection,
    policy: &ProviderSessionVoicePolicy,
    owner: &str,
    id: &str,
) -> Result<bool> {
    let Some(index) = installed(c) else {
        return Ok(false);
    };
    let state = index.0.read().map_err(err)?;
    let key = (
        policy.provider.clone(),
        policy.route_reference.clone(),
        owner.into(),
        id.into(),
    );
    Ok(state.resources.contains_key(&key) || state.historical.contains_key(&key))
}
impl Index {
    pub(crate) fn require_disjoint(
        &self,
        private: &crate::transitions::private_execution::Index,
    ) -> Result<()> {
        for call in self.0.read().map_err(err)?.by_id.values() {
            let s = &call.admission.source;
            if private.has_invitation(&s.invitation_record_id, &s.target.participant_id)? {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    pub(crate) fn releases(&self) -> Result<Vec<(String, String, String)>> {
        let state = self.0.read().map_err(err)?;
        let mut active = Vec::new();
        for id in &state.pending {
            let call = state.by_id.get(id).ok_or_else(Error::storage)?;
            if call.create.is_some() {
                let req = &call.admission.source.request;
                active.push((
                    req.conversation_id.clone(),
                    req.session_id.clone(),
                    format!("voice:{id}"),
                ));
            }
        }
        Ok(active)
    }
}
pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
) -> Result<Option<JournalEvent>> {
    if !actor.permits("session_get") || !member.active || member.identity_id != actor.identity_id {
        return Ok(None);
    }
    let index = installed(c).ok_or_else(Error::storage)?;
    let (value, observed_at) = {
        let state = index.0.read().map_err(err)?;
        let value = state
            .notices
            .get(&seq)
            .cloned()
            .ok_or_else(Error::storage)?;
        let at = state.times.get(&seq).copied().ok_or_else(Error::storage)?;
        (value, at)
    };
    if value.conversation_id != member.conversation_id {
        return Err(Error::storage());
    }
    match view_for_actor(c, actor, &value.id) {
        Ok(now)
            if now.conversation_id == value.conversation_id
                && now.participant_id == value.participant_id
                && now.membership_epoch == value.membership_epoch
                && now.direction == value.direction =>
        {
            ()
        }
        Ok(_) => return Err(Error::storage()),
        Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => return Ok(None),
        Err(e) => return Err(e),
    }
    let call = get(c, &value.id)?.ok_or_else(Error::storage)?;
    let event = serde_json::to_vec(&(
        "provider-voice/v1",
        seq,
        &value.id,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(err)?;
    Ok(Some(JournalEvent {
        event_id: format!("evt_{}", hex::encode(Sha256::digest(event))),
        cursor: String::new(),
        source: EventSource {
            kind: "connect-provider-voice".into(),
            correlation_id: value.id.clone(),
        },
        conversation_id: value.conversation_id.clone(),
        session_id: Some(value.session_id.clone()),
        connection_id: None,
        participant_id: Some(value.participant_id.clone()),
        operation_id: (actor.identity_id == call.admission.source.caller.identity_id)
            .then(|| value.operation_id.clone()),
        kind: "provider_voice".into(),
        revision: value.revision,
        observed_at,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::ProviderCall(value),
    }))
}
