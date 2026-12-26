use super::*;
use crate::{
    runtime_membership::Generation, Actor, AuthorityMode, AuthorityScope, PeerAuthorityGuard,
    PeerOperationClaim,
};
use connect_protocol::transitions::{
    EffectState, IdempotencyMode, OperationAction, OperationEffect,
};

pub(crate) struct Claim {
    receipt: Arc<Receipt>,
    pub(crate) scopes: Vec<AuthorityScope>,
    pub(crate) membership: Generation,
}

impl Receipt {
    pub(crate) fn authorize(
        &self,
        c: &Connection,
        actor: &Actor,
    ) -> Result<(Vec<AuthorityScope>, Generation)> {
        let s = &self.source;
        let b = &s.binding;
        actor.require("connection.update")?;
        if actor.identity_id != b.owner
            || crate::transitions::authority::tenant(c, actor)? != b.tenant
            || s.resources.iter().any(|id| !actor.permits_recipient(id))
        {
            return Err(Error::forbidden());
        }
        let owner = crate::audience::session_runtime(c)?;
        let membership = owner.memberships.signal_issuer(
            actor,
            &b.conversation,
            &b.session,
            &s.participant,
            s.epoch,
        )?;
        let mut scopes = crate::authority_admission::conversation_scopes(
            c,
            &b.conversation,
            AuthorityMode::Read,
        )?;
        scopes.push(AuthorityScope::identity(&b.owner, AuthorityMode::Read)?);
        scopes.push(AuthorityScope::connection(
            &b.connection,
            AuthorityMode::Read,
        )?);
        for resource in &s.resources {
            scopes.push(AuthorityScope::identity(resource, AuthorityMode::Read)?);
        }
        Ok((AuthorityScope::merged(&scopes)?, membership))
    }
    pub(crate) fn record(&self, state: &State) -> Result<OperationRecord> {
        let s = &self.source;
        let b = &state.binding;
        let status = match state.status {
            OperationState::Accepted if crate::now() >= s.expires => OperationState::Interrupted,
            OperationState::Preparing if state.blocked || crate::now() >= s.expires => {
                OperationState::Unknown
            }
            _ => state.status,
        };
        let effects = if let Some(effect) = &b.effect {
            vec![OperationEffect {
                id: effect.clone(),
                provider: "native-stream".into(),
                correlation_key: b.record.clone(),
                idempotency: IdempotencyMode::None,
                state: match status {
                    OperationState::Preparing => EffectState::Submitting,
                    OperationState::Unknown => EffectState::Unknown,
                    OperationState::Completed => EffectState::Confirmed,
                    OperationState::Failed => EffectState::Failed,
                    _ => return Err(Error::storage()),
                },
                attempt: 1,
                compensates_effect_id: None,
                submission_generation: 1,
            }]
        } else {
            vec![]
        };
        let result = (status == OperationState::Completed).then(|| {
            json!({
                "connection_id":b.connection,"connection_generation":b.generation,
                "stream_revision":b.revision,"resources_changed":false,
                "action":"ice-restart","ice_generation":b.expected+1
            })
        });
        // Do not copy arbitrary adapter diagnostics or private SDP into status.
        let problem = match status {
            OperationState::Failed => {
                Some(json!({"code":"ice-restart-failed","message":"ICE restart had no effect"}))
            }
            OperationState::Interrupted => Some(
                json!({"code":"ice-restart-interrupted","message":"Original ICE custody ended before submission"}),
            ),
            OperationState::Unknown => Some(
                json!({"code":"reconciliation-required","message":"Original ICE result is uncertain"}),
            ),
            _ => None,
        };
        Ok(OperationRecord {
            operation_id: b.operation.clone(),
            record_id: b.record.clone(),
            command_type: "connection.update".into(),
            conversation_id: Some(b.conversation.clone()),
            session_id: Some(b.session.clone()),
            connection_id: Some(b.connection.clone()),
            expected_revision: Some(b.revision),
            subscription_record_id: None,
            state: status,
            revision: state.revision.try_into().map_err(io)?,
            expires_at: Some(s.expires),
            created_at: s.created,
            updated_at: state.updated,
            cancel_requested: state.cancelled,
            result,
            problem,
            effects,
            causal_event_ids: vec![],
            custody: None,
            events_omitted: 0,
        })
    }
    pub(crate) fn view(&self) -> Result<OperationRecord> {
        self.record(&*self.lock()?)
    }
}

fn target(action: &OperationAction) -> &str {
    match action {
        OperationAction::Get { operation_id } => operation_id,
        OperationAction::Cancel {
            target_operation_id,
            ..
        }
        | OperationAction::Reconcile {
            target_operation_id,
            ..
        } => target_operation_id,
    }
}

impl Store {
    pub(crate) fn ice_candidate(&self, operation: &str) -> Result<bool> {
        let owner = self.runtime_ownership.permit(&self.path)?;
        let Some(bound) = owner.as_ref().and_then(|o| o.session_writer.get()) else {
            return Ok(false);
        };
        let found = bound
            .sdp
            .ice
            .0
            .lock()
            .map_err(io)?
            .names
            .contains(operation);
        Ok(found)
    }
    pub(crate) fn ice_claim(
        &self,
        c: &Connection,
        actor: &Actor,
        claim: &PeerOperationClaim,
    ) -> Result<Option<Claim>> {
        let operation = target(&claim.action);
        if !self.ice_candidate(operation)? {
            return Ok(None);
        }
        let vault = self.ice_vault()?;
        let r = if let Some(receipt) = vault.ice.find(&actor.identity_id, operation)? {
            receipt
        } else if let Some((r, _, _)) = vault
            .ice
            .0
            .lock()
            .map_err(io)?
            .decisions
            .get(&(actor.identity_id.clone(), operation.to_owned()))
        {
            if !matches!(claim.action, OperationAction::Get { .. }) || claim.connection_id.is_some()
            {
                return Err(Error::forbidden());
            }
            actor.require("operation.cancel")?;
            r.clone()
        } else {
            return Ok(None);
        };
        let b = &r.source.binding;
        if claim
            .conversation_id
            .as_ref()
            .is_some_and(|v| v != &b.conversation)
            || claim.session_id.as_ref().is_some_and(|v| v != &b.session)
            || claim
                .connection_id
                .as_ref()
                .is_some_and(|v| v != &b.connection)
        {
            return Err(Error::forbidden());
        }
        actor.require(match &claim.action {
            OperationAction::Get { .. } => "operation.get",
            OperationAction::Cancel { .. } => "operation.cancel",
            OperationAction::Reconcile { .. } => return Err(conflict()),
        })?;
        let (scopes, membership) = r.authorize(c, actor)?;
        Ok(Some(Claim {
            receipt: r,
            scopes,
            membership,
        }))
    }

    pub(crate) fn ice_get(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        held: Option<&Arc<crate::AuthorityGuardSet>>,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<Option<OperationRecord>> {
        if !self.ice_candidate(target(&claim.action))? {
            return Ok(None);
        }
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let lookup = || -> Result<Option<(Claim, Actor)>> {
            let c = crate::transitions::OperationSql::snapshot(self, Some(&wait))?;
            let actor = crate::identity::actor_from_connection(&c, credential)?;
            let Some(source) = self.ice_claim(&c, &actor, claim)? else {
                return Ok(None);
            };
            if let Some(proof) = peer {
                self.require_peer_operation(&c, proof, credential, &claim.action)?;
            }
            Ok(Some((source, actor)))
        };
        let seen = self.seen();
        let Some((mut source, mut actor)) = lookup()? else {
            return Ok(None);
        };
        let owned;
        let held = if let Some(held) = held {
            held
        } else {
            owned = self.acquire_authority(&source.scopes, &wait)?;
            if !seen.is_some_and(|seen| seen.holds()) {
                let (fresh, current) = lookup()?.ok_or_else(Error::forbidden)?;
                if !Arc::ptr_eq(&fresh.receipt, &source.receipt) {
                    return Err(Error::forbidden());
                }
                actor = current;
                source = fresh;
            }
            &owned
        };
        let expires = peer.map_or(actor.expires_at, |p| p.expires_at().min(actor.expires_at));
        if !self.authority_covers(held, &source.scopes)
            || !source.membership.current()
            || crate::now() >= expires
            || peer.is_some_and(|p| !p.current())
        {
            return Err(Error::forbidden());
        }
        let r = source.receipt;
        let result = match &claim.action {
            OperationAction::Get { operation_id }
                if operation_id != &r.source.binding.operation =>
            {
                let vault = self.ice_vault()?;
                let maps = vault.ice.0.lock().map_err(io)?;
                let (_, d, _) = maps
                    .decisions
                    .get(&(actor.identity_id.clone(), operation_id.clone()))
                    .filter(|(p, _, _)| Arc::ptr_eq(p, &r))
                    .ok_or_else(Error::forbidden)?;
                d.record(&r.source)
            }
            OperationAction::Get { .. } => r.view()?,
            _ => r.cancel(self, &claim.action, source.membership.clone(), expires)?,
        };
        if !source.membership.current()
            || crate::now() >= expires
            || peer.is_some_and(|p| !p.current())
            || !self.require_runtime_owner()?.current()
        {
            return Err(Error::forbidden());
        }
        Ok(Some(result))
    }
}
