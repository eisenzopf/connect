//! The encrypted entry is authenticated by the provider journal. Check its
//! identities, derivations and predecessor here on both staging and recovery.
use super::*;
use connect_protocol::transitions::id;
use serde_json::json;

fn read_json<T: serde::de::DeserializeOwned + Serialize>(text: &str, max: usize) -> Result<T> {
    if text.len() > max {
        return Err(invalid());
    }
    let value = serde_json::from_str(text).map_err(|_| invalid())?;
    if encoded(&value)? != text {
        return Err(invalid());
    }
    Ok(value)
}

fn verify_observation(channel: IncomingContactKind, key: &str, hash: &str) -> Result<()> {
    // The digest also covers the provider's private control URL. The adapter
    // computes it once, without retaining that URL in the contact receipt.
    if !bounded(key, 256)
        || !bounded(hash, 128)
        || (channel == IncomingContactKind::Voice
            && (hash.len() != 64 || !hash.bytes().all(|v| matches!(v,b'0'..=b'9'|b'a'..=b'f'))))
    {
        return Err(invalid());
    }
    Ok(())
}

impl NewCapture {
    fn check(&self, event: &Event, prior: Option<&str>) -> Result<()> {
        if self.tenant != event.tenant
            || self.owner != event.owner
            || self.credential != event.credential
            || self.id != event.id
            || self.at != event.at
            || !bounded(&self.provider_id, 256)
            || self.candidates.is_empty()
            || self.candidates.len() > 64
            || self.candidates[0].view.conversation_id != event.room
            || self
                .candidates
                .windows(2)
                .any(|w| w[0].view.id >= w[1].view.id)
            || encoded(&self.candidates)?.len() > 262144
        {
            return Err(invalid());
        }
        let changed = prior.is_some_and(|p| p != self.content);
        let count = self.candidates.len();
        if !matches!(
            (self.reason.as_str(), changed, count),
            ("resource_conflict", true, _)
                | ("ambiguous_route", false, 2..=64)
                | ("historical_overlap" | "routed", false, 1)
                | ("ineligible", false, _)
        ) {
            return Err(conflict());
        }
        id(&self.provider)?;
        let source: Value = read_json(&self.binding, 32768)?;
        let account = source["account_reference"].as_str().ok_or_else(invalid)?;
        id(account)?;
        if source != json!({"route_owner_id":self.owner,"account_reference":account})
            || self.namespace
                != digest(
                    encoded(&(
                        self.channel,
                        &self.provider,
                        account,
                        &self.tenant,
                        &self.owner,
                    ))?
                    .as_bytes(),
                )
            || self.resource
                != format!(
                    "icr_{}",
                    digest(encoded(&(&self.namespace, &self.provider_id))?.as_bytes())
                )
            || self.content != digest(self.payload.as_bytes())
            || self.id
                != format!(
                    "ich_{}",
                    digest(encoded(&(&self.resource, &self.content))?.as_bytes())
                )
        {
            return Err(conflict());
        }
        let payload: Value = read_json(&self.payload, 65536)?;
        if self.channel == IncomingContactKind::Sms {
            return sms::validate(self, account, &payload);
        }
        let created = payload["created_at"]
            .as_i64()
            .filter(|t| *t >= 0)
            .ok_or_else(invalid)?;
        if payload.as_object().is_none_or(|m| m.len() != 6)
            || payload["kind"] != "voice"
            || payload["provider_id"] != self.provider_id
            || !payload["caller"].as_str().is_some_and(|s| bounded(s, 32))
        {
            return Err(invalid());
        }
        let mut routes = HashSet::new();
        for candidate in &self.candidates {
            let v = &candidate.view;
            for key in [
                &v.route_id,
                &v.conversation_id,
                &v.endpoint_id,
                &v.participant_id,
                &candidate.identity_id,
            ] {
                id(key)?;
            }
            if v.membership_epoch == 0
                || candidate.clone().seal()?.view.id != v.id
                || !routes.insert(&v.route_id)
                || encoded(candidate)?.len() > 32768
            {
                return Err(conflict());
            }
            let ingress: crate::ProviderVoiceIngressPolicy =
                serde_json::from_value(candidate.source["ingress"].clone())
                    .map_err(|_| invalid())?;
            let policy = &ingress.policy;
            policy.validate()?;
            let binding = &candidate.source["binding"];
            let target = &binding["target"];
            if ingress.id != v.route_id
                || ingress.conversation_id != v.conversation_id
                || policy.provider != self.provider
                || policy.route_reference != account
                || policy.endpoint_id != v.endpoint_id
                || payload["assistant_id"] != policy.assistant_id
                || payload["phone_number_id"] != policy.phone_number_id
                || binding["route_owner_id"] != self.owner
                || binding["endpoint"]["address"] != payload["caller"]
                || binding["endpoint"]["id"] != v.endpoint_id
                || binding["endpoint"]["identity_id"] != candidate.identity_id
                || binding["endpoint"]["tenant_id"] != self.tenant
                || target["active"] != true
                || target["identity_id"] != candidate.identity_id
                || target["conversation_id"] != v.conversation_id
                || target["participant_id"] != v.participant_id
                || target["membership_epoch"] != v.membership_epoch
                || candidate.source["since"]
                    .as_i64()
                    .is_none_or(|t| t < 0 || t > created)
            {
                return Err(conflict());
            }
        }
        Ok(())
    }
}

impl Hold {
    fn check_message(
        &self,
        event: &Event,
        operation: &str,
        command: &str,
        intent: &str,
        candidate_id: &str,
    ) -> Result<Hold> {
        id(operation)?;
        let candidate = self
            .candidates
            .iter()
            .find(|c| c.view.id == candidate_id)
            .ok_or_else(conflict)?;
        if self.channel != IncomingContactKind::Sms
            || self.decision.is_some()
            || event.owner != self.owner
            || event.tenant != self.tenant
            || event.room != candidate.view.conversation_id
            || intent != encoded(&(&self.id, 0, candidate_id))?
            || !matches!(
                self.reason.as_str(),
                "routed" | "ambiguous_route" | "historical_overlap"
            )
            || !candidate.source["consent"].is_string()
        {
            return Err(conflict());
        }
        match command {
            sms::RESOLVE => (),
            sms::AUTO
                if self.reason == "routed"
                    && operation == format!("icauto_{}", digest(self.id.as_bytes()))
                    && candidate.source["policy"]["account_credential_id"] == event.credential =>
            {
                ()
            }
            _ => return Err(conflict()),
        }
        let message = format!("icmsg_{}", digest(self.resource.as_bytes()));
        let mut next = self.clone();
        next.delivered = Some((candidate.clone(), message.clone()));
        next.decision = Some(IncomingContactDecision {
            operation_id: operation.into(),
            actor_identity_id: event.owner.clone(),
            actor_credential_id: event.credential.clone(),
            candidate_id: Some(candidate_id.into()),
            message_id: Some(message),
            session_id: None,
            created_at: event.at,
        });
        Ok(next)
    }
    fn check_decision(
        &self,
        e: &Event,
        operation: &str,
        command: &str,
        intent: &str,
        delivery: Option<&Binding>,
    ) -> Result<Hold> {
        if self.decision.is_some() || e.owner != self.owner || e.tenant != self.tenant {
            return Err(conflict());
        }
        id(operation)?;
        let mut next = self.clone();
        match delivery {
            None => {
                let (contact, revision, reason): (String, u64, String) = read_json(intent, 2048)?;
                if command != REJECT
                    || contact != e.id
                    || revision != 0
                    || !bounded(&reason, 256)
                    || e.room != self.room()?
                {
                    return Err(conflict());
                }
                next.rejected = true;
            }
            Some(d) => {
                if self.channel != IncomingContactKind::Voice {
                    return Err(conflict());
                }
                id(&d.call)?;
                let candidate = self
                    .candidates
                    .iter()
                    .find(|v| v.view.id == d.candidate)
                    .ok_or_else(conflict)?;
                let policy = &candidate.source["ingress"]["policy"];
                let account = policy["route_reference"].as_str().ok_or_else(conflict)?;
                let root = digest(
                    format!(
                        "{}\0{}\0{}\0{}\0{}",
                        d.route, self.provider, account, self.owner, self.provider_id
                    )
                    .as_bytes(),
                );
                if !matches!(
                    self.reason.as_str(),
                    "routed" | "ambiguous_route" | "historical_overlap"
                ) || d.provider_id != self.provider_id
                    || d.route != candidate.view.route_id
                    || e.room != candidate.view.conversation_id
                    || d.session != format!("pinsession_{root}")
                {
                    return Err(conflict());
                }
                let expected = match command {
                    RESOLVE => encoded(&(&self.id, 0, &d.candidate))?,
                    AUTO if self.reason == "routed"
                        && policy["route_credential_id"] == e.credential
                        && operation == format!("icvoice_{}", digest(self.id.as_bytes())) =>
                    {
                        encoded(
                            &json!({"contact_id":self.id,"expected_revision":0,"candidate_id":d.candidate}),
                        )?
                    }
                    _ => return Err(conflict()),
                };
                if intent != expected {
                    return Err(conflict());
                }
                next.delivered = Some((candidate.clone(), d.call.clone()));
            }
        }
        next.decision = Some(IncomingContactDecision {
            operation_id: operation.into(),
            actor_identity_id: e.owner.clone(),
            actor_credential_id: e.credential.clone(),
            candidate_id: delivery.map(|d| d.candidate.clone()),
            message_id: None,
            session_id: delivery.map(|d| d.session.clone()),
            created_at: e.at,
        });
        Ok(next)
    }
}

impl Delta {
    fn insert_receipt(
        &mut self,
        base: &State,
        channel: IncomingContactKind,
        namespace: &str,
        event_id: &str,
        event_digest: &str,
        hold: &str,
        extra: u64,
        limit: u64,
    ) -> Result<()> {
        verify_observation(channel, event_id, event_digest)?;
        if self
            .receipt(base, namespace, event_id, event_digest)?
            .is_some()
        {
            return Err(conflict());
        }
        // Updated holds already occupy an original slot. Only first captures
        // in this batch add a position and consume a new hold slot.
        let used = base.rows.custody()
            + self.changes.resources.len() as u64
            + self.positions.len() as u64
            + self.changes.receipts.len() as u64;
        if used.saturating_add(1 + extra) > limit {
            return Err(Error::new(
                "capacity-exceeded",
                "Incoming contact custody budget exhausted",
            ));
        }
        if channel == IncomingContactKind::Sms {
            self.changes.sms_events.insert(event_id.to_owned());
        }
        self.changes.receipts.insert(
            (namespace.into(), event_id.into()),
            (event_digest.into(), hold.into()),
        );
        Ok(())
    }
    pub(super) fn stage(&mut self, base: &State, event: &Event, limit: u64) -> Result<()> {
        for key in [
            &event.id,
            &event.owner,
            &event.tenant,
            &event.credential,
            &event.room,
        ] {
            id(key)?;
        }
        if event.at <= 0 {
            return Err(invalid());
        }
        match &event.change {
            Change::Capture { original: n } => {
                if self.current(base, &n.id).is_some() {
                    return Err(conflict());
                }
                let prior = self.content(base, &n.resource);
                n.check(event, prior.as_deref())?;
                let rank = POSITION_BASE
                    .checked_add(base.rows.holds.len() as i64)
                    .and_then(|v| v.checked_add(self.positions.len() as i64 + 1))
                    .ok_or_else(Error::storage)?;
                self.insert_receipt(
                    base,
                    n.channel,
                    &n.namespace,
                    &n.event_id,
                    &n.event_digest,
                    &n.id,
                    1 + u64::from(prior.is_none()),
                    limit,
                )?;
                if prior.is_none() {
                    self.changes
                        .resources
                        .insert(n.resource.clone(), n.content.clone());
                }
                self.positions
                    .push(((n.tenant.clone(), n.owner.clone()), (rank, n.id.clone())));
                self.changes.holds.insert(
                    n.id.clone(),
                    Hold {
                        channel: n.channel,
                        id: n.id.clone(),
                        resource: n.resource.clone(),
                        tenant: n.tenant.clone(),
                        owner: n.owner.clone(),
                        payload: n.payload.clone(),
                        reason: n.reason.clone(),
                        candidates: n.candidates.clone(),
                        rejected: false,
                        delivered: None,
                        namespace: n.namespace.clone(),
                        provider: n.provider.clone(),
                        provider_id: n.provider_id.clone(),
                        at: n.at,
                        decision: None,
                    },
                );
            }
            Change::Receipt {
                channel,
                namespace,
                event_id,
                event_digest,
            } => {
                let h = self.current(base, &event.id).ok_or_else(conflict)?;
                if h.owner != event.owner
                    || *channel != h.channel
                    || h.tenant != event.tenant
                    || h.room()? != event.room
                    || h.namespace != *namespace
                {
                    return Err(conflict());
                }
                self.insert_receipt(
                    base,
                    *channel,
                    namespace,
                    event_id,
                    event_digest,
                    &event.id,
                    0,
                    limit,
                )?;
            }
            Change::Decide {
                operation,
                command,
                intent,
                ..
            }
            | Change::Message {
                operation,
                command,
                intent,
                ..
            } => {
                let key = (event.tenant.clone(), event.owner.clone(), operation.clone());
                if self.changes.decisions.contains_key(&key)
                    || base.rows.decisions.contains_key(&key)
                {
                    return Err(conflict());
                }
                let original = self.current(base, &event.id).ok_or_else(conflict)?;
                let next = match &event.change {
                    Change::Decide { delivery, .. } => original.check_decision(
                        event,
                        operation,
                        command,
                        intent,
                        delivery.as_ref(),
                    )?,
                    Change::Message { candidate, .. } => {
                        original.check_message(event, operation, command, intent, candidate)?
                    }
                    _ => return Err(conflict()),
                };
                if (base.rows.decisions.len() as u64)
                    .saturating_add(self.changes.decisions.len() as u64)
                    >= limit
                {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Incoming decision receipt budget exhausted",
                    ));
                }
                if let Some((_, target)) = &next.delivered {
                    if self.changes.delivered.contains(&next.resource)
                        || base.rows.delivered.contains(&next.resource)
                        || self.changes.calls.contains(target)
                        || base.rows.calls.contains(target)
                    {
                        return Err(conflict());
                    }
                    self.changes.delivered.insert(next.resource.clone());
                    self.changes.calls.insert(target.clone());
                }
                self.changes
                    .decisions
                    .insert(key, (command.clone(), digest(intent.as_bytes())));
                self.changes.holds.insert(event.id.clone(), next);
            }
        }
        Ok(())
    }
}
