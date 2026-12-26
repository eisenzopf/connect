use super::*;
use crate::{
    runtime_membership::Generation, Actor, AuthorityMode, AuthorityScope, PeerAuthorityGuard,
    PeerOperationClaim,
};
use connect_protocol::transitions::{
    EffectState, IdempotencyMode, OperationAction, OperationEffect,
};
use rusqlite::Connection;

pub(crate) struct SignalClaim {
    receipt: Arc<Receipt>,
    pub(crate) scopes: Vec<AuthorityScope>,
    pub(crate) membership: Generation,
}

impl Receipt {
    pub(crate) fn record(&self) -> Result<OperationRecord> {
        let s = &self.source;
        let state = self.lock()?;
        let mut recipients = Vec::new();
        for (key, r) in &s.targets {
            let status = state.targets.get(key).ok_or_else(Error::storage)?;
            recipients.push(
                json!({"connection_id":r.connection,"participant_id":r.participant,
                "membership_epoch":r.epoch,"generation":r.generation,
                "disposition":status.outcome,"frame_id":status.attempt.as_ref().map(|v|&v.1)}),
            );
        }
        let mut summary = json!({"connection_id":s.connection,"resources_changed":false,
            "local_submission_only":true,"local_work_complete":state.done,"recipients":recipients});
        let provider = match &s.observation {
            Origin::Signed(obs) => {
                summary["signal_source"] = json!("uctp-native");
                summary["source_observation_id"] = json!(obs.envelope_id);
                summary["received_at"] = json!(obs.received_at);
                summary["stream_revision"] = json!(obs.stream_revision);
                "native-stream"
            }
            Origin::Telephone(obs) => {
                summary["signal_source"] = json!(obs.kind.as_str());
                summary["source_observation_id"] = json!(obs.observation_id);
                summary["received_at"] = json!(obs.received_at);
                summary["source_observation"] = json!(obs);
                "received-dtmf"
            }
            Origin::Refused => "native-stream",
        };
        let status = state.status(!self.permits_io());
        let (effect, problem, result) = match status {
            OperationState::Preparing => (EffectState::Submitting, None, None),
            OperationState::Interrupted => (
                EffectState::Failed,
                Some(json!({"code":"signal-interrupted",
                "message":"Original signal custody ended before dispatch","signal":summary})),
                None,
            ),
            OperationState::Unknown => (
                EffectState::Unknown,
                Some(json!({"code":"signal-outcome-unknown",
                "message":"Local submission is uncertain","signal":summary})),
                None,
            ),
            OperationState::Completed => (EffectState::Confirmed, None, Some(summary)),
            OperationState::Failed | OperationState::Cancelled => {
                let code = if s.targets.is_empty() {
                    "not-recipient"
                } else if state
                    .targets
                    .values()
                    .any(|t| t.outcome == Some(Disposition::LocalSubmitted))
                {
                    "partial-submission"
                } else {
                    "signal-not-submitted"
                };
                (
                    if status == OperationState::Cancelled {
                        EffectState::Cancelled
                    } else {
                        EffectState::Failed
                    },
                    Some(json!({"code":code,
                    "message":"Signal was not submitted to every intended recipient","signal":summary})),
                    None,
                )
            }
            _ => return Err(Error::storage()),
        };
        let effects = if s.targets.is_empty() {
            vec![]
        } else {
            vec![OperationEffect {
                id: format!("sig_{}", s.record),
                provider: provider.into(),
                correlation_key: s.record.clone(),
                idempotency: IdempotencyMode::None,
                state: effect,
                attempt: 1,
                compensates_effect_id: None,
                submission_generation: 1,
            }]
        };
        Ok(OperationRecord {
            operation_id: s.operation.clone(),
            record_id: s.record.clone(),
            command_type: "dtmf.send".into(),
            conversation_id: Some(s.conversation.clone()),
            session_id: Some(s.session.clone()),
            connection_id: Some(s.connection.clone()),
            expected_revision: s.expected,
            subscription_record_id: None,
            state: status,
            revision: state.revision,
            expires_at: Some(s.expires),
            created_at: self.created,
            updated_at: state.updated,
            cancel_requested: !self.permits_io(),
            result,
            problem,
            effects,
            causal_event_ids: vec![],
            custody: None,
            events_omitted: 0,
        })
    }

    // Rendering may wait behind the receipt's writer. Recheck the exact
    // membership and both deadlines at disclosure under the admitted fences.
    pub(crate) fn verify_return(
        &self,
        store: &Store,
        actor: &Actor,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        let s = &self.source;
        if actor.identity_id != s.owner
            || !owner.memberships.matches_original(
                &s.conversation,
                &s.session,
                &[(&s.participant, s.epoch, &s.owner)],
            )?
            || !owner.current()
            || crate::now() >= actor.expires_at
            || peer.is_some_and(|p| !p.current())
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn authorize(&self, c: &Connection, actor: &Actor) -> Result<Vec<AuthorityScope>> {
        self.authorize_pinned(c, actor).map(|(scopes, _)| scopes)
    }

    fn authorize_pinned(
        &self,
        c: &Connection,
        actor: &Actor,
    ) -> Result<(Vec<AuthorityScope>, Generation)> {
        let s = &self.source;
        actor.require("dtmf.send")?;
        if actor.identity_id != s.owner
            || crate::transitions::authority::tenant(c, actor)? != s.tenant
        {
            return Err(Error::forbidden());
        }
        let owner = crate::audience::session_runtime(c)?;
        let membership = owner.memberships.signal_issuer(
            actor,
            &s.conversation,
            &s.session,
            &s.participant,
            s.epoch,
        )?;
        let mut scopes = crate::authority_admission::conversation_scopes(
            c,
            &s.conversation,
            AuthorityMode::Read,
        )?;
        scopes.push(AuthorityScope::identity(&s.owner, AuthorityMode::Read)?);
        scopes.push(AuthorityScope::connection(
            &s.connection,
            AuthorityMode::Read,
        )?);
        if let Some(route) = &s.route_owner {
            scopes.push(AuthorityScope::identity(route, AuthorityMode::Read)?);
        }
        for t in s.targets.values() {
            if !actor.permits_recipient(&t.identity) {
                return Err(Error::forbidden());
            }
            scopes.push(AuthorityScope::identity(&t.identity, AuthorityMode::Read)?);
            if let Some(route) = &t.route_owner {
                scopes.push(AuthorityScope::identity(route, AuthorityMode::Read)?);
            }
        }
        Ok((AuthorityScope::merged(&scopes)?, membership))
    }
}

fn target_operation(action: &OperationAction) -> &str {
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
    pub(crate) fn signal_claim(
        &self,
        c: &Connection,
        actor: &Actor,
        claim: &PeerOperationClaim,
    ) -> Result<Option<SignalClaim>> {
        let Some(index) = self.signal_index()? else {
            return Ok(None);
        };
        let target = target_operation(&claim.action);
        let receipt = if let Some(r) = index.find_actor(&actor.identity_id, target)? {
            r
        } else if let Some((r, _, _)) = index
            .decisions
            .lock()
            .map_err(|_| Error::storage())?
            .get(&(actor.identity_id.clone(), target.to_owned()))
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
        let s = &receipt.source;
        if claim
            .conversation_id
            .as_ref()
            .is_some_and(|v| v != &s.conversation)
            || claim.session_id.as_ref().is_some_and(|v| v != &s.session)
            || claim
                .connection_id
                .as_ref()
                .is_some_and(|v| v != &s.connection)
        {
            return Err(Error::forbidden());
        }
        let (scopes, membership) = receipt.authorize_pinned(c, actor)?;
        actor.require(match &claim.action {
            OperationAction::Get { .. } => "operation.get",
            OperationAction::Cancel { .. } => "operation.cancel",
            OperationAction::Reconcile { .. } => "operation.reconcile",
        })?;
        if matches!(claim.action, OperationAction::Reconcile { .. }) {
            return Err(conflict());
        }
        Ok(Some(SignalClaim {
            receipt,
            scopes,
            membership,
        }))
    }

    /// A hint selects a read-only lane. Operation names are actor-scoped,
    /// so only signal_claim may resolve this to the caller's receipt.
    pub(crate) fn signal_candidate(&self, operation: &str) -> Result<Option<Arc<Index>>> {
        let Some(index) = self.signal_index()? else {
            return Ok(None);
        };
        let found = index
            .operations
            .read()
            .map_err(|_| Error::storage())?
            .contains(operation);
        Ok(found.then_some(index))
    }

    pub(crate) fn signal_get(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        held: Option<&Arc<crate::AuthorityGuardSet>>,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<Option<OperationRecord>> {
        let Some(index) = self.signal_candidate(target_operation(&claim.action))? else {
            return Ok(None);
        };
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let lookup = || -> Result<Option<(SignalClaim, Actor)>> {
            // A candidate may belong to a different principal. Resolve
            // ownership in the bounded reader pool. No command mutex is
            // held while rendering status, waiting for a guard or appending.
            let c = crate::transitions::OperationSql::snapshot(self, Some(&wait))?;
            let actor = crate::identity::actor_from_connection(&c, credential)?;
            let Some(source) = self.signal_claim(&c, &actor, claim)? else {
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
        let held = if let Some(scopes) = held {
            scopes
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
        if !self.authority_covers(held, &source.scopes)
            || !source.membership.current()
            || crate::now() >= actor.expires_at
            || peer.is_some_and(|p| !p.current())
        {
            return Err(Error::forbidden());
        }
        let r = source.receipt;
        let record = match &claim.action {
            OperationAction::Get { operation_id } if operation_id != &r.source.operation => index
                .decisions
                .lock()
                .map_err(|_| Error::storage())?
                .get(&(actor.identity_id.clone(), operation_id.clone()))
                .filter(|(p, _, _)| Arc::ptr_eq(p, &r))
                .map(|(_, d, _)| d.record(&r.source))
                .ok_or_else(Error::forbidden)?,
            OperationAction::Get { .. } => r.record()?,
            _ => r.cancel(
                self,
                &claim.action,
                source.membership,
                peer.map_or(actor.expires_at, |p| p.expires_at().min(actor.expires_at)),
            )?,
        };
        r.verify_return(self, &actor, peer)?;
        Ok(Some(record))
    }
}
