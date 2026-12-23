//! Live admission and recovery apply exactly the same transition. Original
//! observations may be settled after expiry, but cannot supply another Start.
use super::*;
use ProviderSessionVoiceAction as Action;

impl Attempt {
    fn settle(&mut self, next: Status) -> Result<()> {
        if matches!(self.state, Status::Confirmed | Status::Failed) && self.state != next {
            return Err(conflict());
        }
        self.state = next;
        Ok(())
    }
}
impl Calls {
    pub(super) fn apply(&self, d: &Decision) -> Result<Option<(Call, bool)>> {
        if d.seq <= 0
            || d.actor <= 0
            || d.tenant <= 0
            || d.room <= 0
            || d.at <= 0
            || d.runtime.is_empty()
        {
            return Err(Error::storage());
        }
        if let Change::Prepare { admission: a } | Change::Import { admission: a, .. } = &d.change {
            let s = &a.source;
            a.policy.validate()?;
            if d.version != 1
                || d.previous.is_some()
                || self.by_id.contains_key(&d.id)
                || d.id != name(&s.invitation_record_id, &s.target.participant_id)
                || a.credential.is_empty()
                || a.expires <= d.at
                || a.policy.endpoint_id != s.endpoint_id
                || s.caller.identity_id == s.target.identity_id
                || s.caller.role == "observer"
                || s.target.role == "observer"
                || s.audience.len() != a.principals.len()
                || !s.audience.contains(&s.caller)
                || !s.audience.contains(&s.target)
                || s.audience
                    .iter()
                    .any(|m| !m.active || m.conversation_id != s.request.conversation_id)
            {
                return Err(conflict());
            }
            let mut call = Call {
                ingress: None,
                admission: Arc::new(a.as_ref().clone()),
                id: d.id.clone(),
                tenant: d.tenant,
                actor: d.actor,
                room: d.room,
                version: d.version,
                digest: [0; 32],
                projection: Projection::new(d.id.clone(), State::Voice(VoiceState::Starting))
                    .map_err(err)?,
                revision: 1,
                observed: None,
                closed: None,
                create: None,
                end: None,
                provider: None,
                control: None,
                reason: None,
                refusal: None,
                quarantine: None,
                resolution: None,
            };
            call.deliveries()?;
            if let Change::Import {
                ingress, answer, ..
            } = &d.change
            {
                let resource = answer.provider.as_deref().ok_or_else(invalid)?;
                if ingress.is_empty()
                    || resource.is_empty()
                    || answer.collision
                    || answer.ticket.is_some()
                    || answer.action != Action::Status
                    || self.resources.contains_key(&call.resource(resource))
                    || !matches!(
                        answer.observation.verification,
                        Verification::AuthenticatedResponse
                            | Verification::Reconciliation
                            | Verification::VerifiedCallback
                    )
                    || !matches!(answer.observation.state, State::Voice(_))
                {
                    return Err(conflict());
                }
                call.ingress = Some(ingress.clone());
                call.create = Some(Attempt {
                    runtime: d.runtime.clone(),
                    state: Status::Confirmed,
                });
                if call.observe(d, answer)? != Some(true)
                    || call.provider.as_deref() != Some(resource)
                {
                    return Err(invalid());
                }
                return Ok(Some((call, true)));
            }
            return Ok(Some((call, false)));
        }
        let previous = self.by_id.get(&d.id).ok_or_else(Error::storage)?;
        if previous.version.checked_add(1) != Some(d.version)
            || d.previous != Some(previous.digest)
            || (previous.tenant, previous.actor, previous.room) != (d.tenant, d.actor, d.room)
        {
            return Err(conflict());
        }
        let mut next = previous.as_ref().clone();
        let event = match &d.change {
            Change::Prepare { .. }
            | Change::Import { .. }
            | Change::Route { .. }
            | Change::Scanned { .. } => return Err(Error::storage()),
            Change::Start | Change::End => {
                if next.closed.is_some() {
                    return Ok(None);
                }
                let attempt = Attempt {
                    runtime: d.runtime.clone(),
                    state: Status::Submitting,
                };
                let (normal, total) = self
                    .effects
                    .get(&next.admission.source.invitation_record_id)
                    .copied()
                    .unwrap_or_default();
                if total >= 64 {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Provider effect capacity exhausted",
                    ));
                }
                if matches!(d.change, Change::Start) {
                    if next.create.is_some() {
                        return Ok(None);
                    }
                    if next.admission.expires <= d.at {
                        return Err(Error::forbidden());
                    }
                    if normal >= 32 {
                        return Err(Error::new(
                            "capacity-exceeded",
                            "Provider effect capacity exhausted",
                        ));
                    }
                    next.create = Some(attempt);
                } else {
                    if next.end.is_some() {
                        return Ok(None);
                    }
                    if next.create.is_none() || next.provider.is_none() {
                        return Err(Error::new(
                            "reconciliation-required",
                            "Unattributed creation cannot be ended",
                        ));
                    }
                    next.end = Some(attempt);
                }
                true
            }
            Change::Recover => {
                if !next.submitting() || next.closed.is_some() {
                    return Ok(None);
                }
                let interruption = Observation {
                    mutation_id: d.id.clone(),
                    external_id: next.projection.external_id.clone(),
                    event_id: format!("recovery:{}:{}:{}", d.id, d.runtime, d.version),
                    state: State::Voice(VoiceState::Uncertain),
                    verification: Verification::Reconciliation,
                };
                next.projection.apply(interruption, true).map_err(err)?;
                for attempt in [&mut next.create, &mut next.end].into_iter().flatten() {
                    if attempt.state == Status::Submitting {
                        attempt.state = Status::Unknown;
                    }
                }
                next.observed = Some(d.at);
                true
            }
            Change::Refuse { code } => {
                if next.create.is_some() || next.closed.is_some() {
                    return Ok(None);
                }
                if !matches!(
                    code.as_str(),
                    "not-started"
                        | "cancelled"
                        | "expired"
                        | "forbidden"
                        | "unauthorized"
                        | "unsupported-connector-operation"
                        | "unsupported-feature"
                        | crate::RESTORED_COPY
                ) {
                    return Err(invalid());
                }
                // The original may still dial it, so this is no known failure.
                let state = if code == crate::RESTORED_COPY {
                    VoiceState::Uncertain
                } else {
                    VoiceState::Failed
                };
                next.projection =
                    Projection::new(d.id.clone(), State::Voice(state)).map_err(err)?;
                next.refusal = Some(code.clone());
                next.closed = Some(d.at);
                next.observed = Some(d.at);
                true
            }
            Change::Observe { answer } => {
                if let Some(provider) = &answer.provider {
                    if !answer.collision
                        && self
                            .resources
                            .get(&next.resource(provider))
                            .is_some_and(|id| id != &next.id)
                    {
                        return Err(conflict());
                    }
                }
                let Some(notice) = next.observe(d, answer)? else {
                    return Ok(None);
                };
                notice
            }
        };
        next.version = d.version;
        if event {
            next.revision = next
                .revision
                .checked_add(1)
                .filter(|r| *r <= 9_007_199_254_740_991)
                .ok_or_else(Error::storage)?;
        }
        Ok(Some((next, event)))
    }
}
impl Call {
    pub(super) fn submitting(&self) -> bool {
        [&self.create, &self.end]
            .into_iter()
            .flatten()
            .any(|a| a.state == Status::Submitting)
    }
    pub(super) fn ticket(&self) -> Result<String> {
        let raw = self.quarantine.as_ref().ok_or_else(Error::forbidden)?;
        Ok(hex::encode(Sha256::digest(
            serde_json::to_vec(raw).map_err(err)?,
        )))
    }
    fn observe(&mut self, d: &Decision, a: &Answer) -> Result<Option<bool>> {
        let Some(create) = self.create.as_ref() else {
            return Err(Error::forbidden());
        };
        let resolving = a.action == Action::ResolveQuarantine;
        if (a.action == Action::Start && create.runtime != d.runtime)
            || (a.action == Action::End
                && !self.end.as_ref().is_some_and(|e| e.runtime == d.runtime))
            || self
                .provider
                .as_ref()
                .zip(a.provider.as_ref())
                .is_some_and(|(old, new)| old != new)
            || a.observation.mutation_id != self.id
            || a.provider.is_some() && a.provider != a.observation.external_id
            || a.control
                .as_ref()
                .is_some_and(|v| v.len() > 4096 || v.chars().any(char::is_control))
            || a.reason
                .as_ref()
                .is_some_and(|v| v.len() > 256 || v.chars().any(char::is_control))
        {
            return Err(Error::forbidden());
        }
        if matches!(a.action, Action::Reconcile | Action::ResolveQuarantine) && a.provider.is_none()
        {
            return Ok(None);
        }
        if resolving {
            if a.ticket.as_deref() != Some(self.ticket()?.as_str())
                || a.observation.verification != Verification::Reconciliation
            {
                return Err(Error::forbidden());
            }
            if let Some(old) = &self.resolution {
                if a.provider.as_ref() != Some(old) {
                    return Err(conflict());
                }
                return Ok(None);
            }
            if create.state != Status::Unknown || self.provider.is_some() || self.closed.is_some() {
                return Err(Error::forbidden());
            }
        } else if self.quarantine.is_some() && self.resolution.is_none() && !a.collision {
            return Err(Error::new(
                "reconciliation-required",
                "Original binding conflict requires explicit resolution",
            ));
        }
        if a.collision {
            if resolving {
                return Ok(None);
            }
            if let Some(previous) = &self.quarantine {
                if serde_json::to_vec(previous).map_err(err)?
                    != serde_json::to_vec(a).map_err(err)?
                {
                    return Err(conflict());
                }
                return Ok(None);
            }
            if self.projection.state != State::Voice(VoiceState::Uncertain) {
                self.projection
                    .apply(
                        Observation {
                            mutation_id: d.id.clone(),
                            external_id: None,
                            event_id: format!("binding-conflict:{}", d.id),
                            state: State::Voice(VoiceState::Uncertain),
                            verification: Verification::LocalAttempt,
                        },
                        true,
                    )
                    .map_err(err)?;
            }
            self.create
                .as_mut()
                .ok_or_else(Error::storage)?
                .settle(Status::Unknown)?;
            self.quarantine = Some(a.clone());
            self.observed = Some(d.at);
            return Ok(Some(true));
        }
        let applied = self
            .projection
            .apply(a.observation.clone(), true)
            .map_err(|_| {
                Error::new(
                    "reconciliation-required",
                    "Provider Session observation conflicts or requires reconciliation",
                )
            })?;
        if applied == Apply::Duplicate {
            return Ok(None);
        }
        if applied == Apply::Older {
            if a.action == Action::End {
                self.end
                    .as_mut()
                    .ok_or_else(Error::storage)?
                    .settle(Status::Unknown)?;
                return Ok(Some(true));
            }
            return Ok(Some(false));
        }
        if resolving {
            self.resolution = a.provider.clone();
        }
        let terminal = self.projection.state.terminal();
        if let Some(provider) = &a.provider {
            self.create
                .as_mut()
                .ok_or_else(Error::storage)?
                .settle(Status::Confirmed)?;
            self.provider = Some(provider.clone());
        } else if a.action == Action::Start {
            let status = if a.observation.state == State::Voice(VoiceState::Failed) {
                Status::Failed
            } else {
                Status::Unknown
            };
            self.create
                .as_mut()
                .ok_or_else(Error::storage)?
                .settle(status)?;
        }
        if terminal {
            if self.provider.is_some() {
                self.end
                    .get_or_insert(Attempt {
                        runtime: d.runtime.clone(),
                        state: Status::Confirmed,
                    })
                    .settle(Status::Confirmed)?;
            }
            self.closed.get_or_insert(d.at);
        } else if a.action == Action::End {
            self.end
                .as_mut()
                .ok_or_else(Error::storage)?
                .settle(Status::Unknown)?;
        }
        if let Some(control) = &a.control {
            self.control = Some(control.clone());
        }
        if let Some(reason) = &a.reason {
            self.reason = Some(reason.clone());
        }
        self.observed = Some(d.at);
        Ok(Some(true))
    }
}
