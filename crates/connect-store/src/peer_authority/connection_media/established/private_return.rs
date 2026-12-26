//! Exact ordinary audio prepared while the original private return owns its scene.
use super::handoff_cut::HandoffSeal;
use super::*;
use crate::NativeReturnRead;

pub(super) struct PrivateReturn {
    consultation: String,
    runtime: String,
    primary: String,
    /// The one attempt of somebody's return. The server's own end has none.
    attempt: Option<Attempt>,
}
struct Attempt {
    record: String,
    attempt: String,
    effect: String,
    plan: String,
}

impl PrivateReturn {
    fn applied(&self, store: &Store, c: &Connection) -> Result<bool> {
        if store.runtime_epoch() != self.runtime {
            return Err(Error::forbidden());
        }
        let Some(own) = &self.attempt else {
            return Ok(crate::transitions::private_execution::floor::server_end(
                c,
                &self.consultation,
            )?
            .is_some());
        };
        c.query_row(
            "SELECT n.applied_json IS NOT NULL FROM issued_native_returns n
             JOIN private_execution_operations o ON o.record_id=n.operation_record_id
             JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id
             WHERE n.operation_record_id=?1 AND n.consultation_record_id=?2 AND n.runtime_epoch=?3
               AND n.attempt_id=?4 AND n.effect_id=?5 AND n.plan_digest=?6 AND n.started=1
               AND o.connection_id=?7 AND e.provider='native-consultation-return'
               AND e.attempt=1 AND e.submission_generation=1
               AND ((n.applied_json IS NULL AND e.state IN ('submitting','unknown'))
                    OR (n.applied_json IS NOT NULL AND e.state='confirmed'))",
            params![own.record,self.consultation,self.runtime,own.attempt,own.effect,own.plan,self.primary],
            |row| row.get(0),
        ).optional().map_err(|_| Error::storage())?.ok_or_else(Error::forbidden)
    }

    /// Whether this primary asked in private after a completed handoff gave it
    /// the call. That handoff ended its own preparation and earlier private
    /// context. Only the predecessor named by the consultation counts.
    fn took_over(
        &self,
        store: &Store,
        c: &Connection,
        primary: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<bool> {
        let Some(selected) = crate::transitions::private_execution::floor::selection(
            c,
            &self.consultation,
            &self.runtime,
            true,
        )?
        else {
            return Ok(false);
        };
        let Some(handoff) = selected["predecessor_handoff_record"].as_str() else {
            return Ok(false);
        };
        let retained = selected["remote"]["connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        check_original_runtime(primary, owner)?;
        ConsultationPredecessor::settled(
            store,
            c,
            handoff,
            primary.session_id(),
            primary.connection_id(),
            retained,
        )?;
        Ok(true)
    }

    pub(super) fn checked_route(
        &self,
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        // Once the same physical pair is ordinarily authorized, eventual
        // removal of operation history has no effect on its installed grant.
        if let Ok(ordinary) = Capture::checked(store, c, target, source, owner) {
            return Ok(ordinary);
        }
        if self.applied(store, c)? {
            // A primary who took the call over is public by that handoff alone,
            // however its own connection was first offered.
            return HandoffSeal::settled(store, c, target, owner)?
                .ok_or_else(Error::forbidden)?
                .checked_route(store, c, target, source, owner);
        }
        let primary = crate::connection_control::private_consultation::replacement_lineage::primary_for_return(
            c, &self.consultation, &self.runtime,
        )?;
        if self.primary != primary
            || (target.connection_id() != primary
                && source.is_none_or(|source| source.connection_id() != primary))
        {
            return Err(Error::forbidden());
        }
        let physical = |origin: &NativeMediaOrigin| {
            check_original_runtime(origin, owner)?;
            if origin.connection_id() == primary {
                let (mut view, scopes, expires_at) = returns::closure_facts(store, c, origin)?;
                if self.took_over(store, c, origin, owner)? {
                    view = HandoffSeal::public_projection(&view);
                }
                if view.handoff_preparation
                    || view
                        .private_consultation
                        .as_deref()
                        .is_some_and(|record| record != self.consultation)
                {
                    return Err(Error::forbidden());
                }
                // The matched Return closes only its original private
                // context. Nobody else's pending preparation is reopened.
                view.private_consultation = None;
                Ok((view, scopes, expires_at))
            } else {
                if let Err(refused) = ordinary_origin(store, c, origin) {
                    // Someone else whom the same handoffs made public, such as
                    // an observer who once held the call.
                    let handoff = HandoffSeal::settled(store, c, origin, owner)?.ok_or(refused)?;
                    let (view, scopes, expires_at, _) =
                        handoff.physical(store, c, origin, owner)?;
                    return Ok((view, scopes, expires_at));
                }
                facts_for_with_runtime(store, c, origin, ReadPurpose::Media, Some(owner))
            }
        };
        let (target_view, mut scopes, mut expires_at) = physical(target)?;
        let may_subscribe = subscription_permission(c, target)?;
        let mut keys = BTreeSet::new();
        attach_keys(c, target, &target_view, &mut keys)?;
        let source_view = if let Some(source) = source {
            if !may_subscribe
                || target.session_id() != source.session_id()
                || target.conversation_id() != source.conversation_id()
            {
                return Err(Error::forbidden());
            }
            let (view, required, expiry) = physical(source)?;
            require_pair_recipient_ceilings(
                &subscription_actor(c, target)?,
                &subscription_actor(c, source)?,
                &target_view,
                &view,
            )?;
            attach_keys(c, source, &view, &mut keys)?;
            scopes.extend(required);
            expires_at = expires_at.min(expiry);
            Some(view)
        } else {
            None
        };
        Ok(CheckedFacts {
            captured: Capture {
                target: Rights::capture(&target_view)?,
                source: source_view.as_ref().map(Rights::capture).transpose()?,
                may_subscribe,
                expires_at,
            },
            target: target_view,
            source: source_view,
            scopes: AuthorityScope::merged(&scopes)?,
            keys,
            may_subscribe,
        })
    }
}

impl Store {
    /// Stage only exact routes from the current started Return proof. Host
    /// publication uses the same one-shot Core cut as the private exit.
    pub fn stage_native_private_return_rtp(
        &self,
        read: &NativeReturnRead,
        requests: Vec<NativeEstablishedRouteRequest>,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        if !read.current()
            || requests.is_empty()
            || requests.len() > crate::media_authorization::MAX_PUBLICATIONS
        {
            return Err(Error::forbidden());
        }
        let c = self.try_connection()?;
        let context = read.origin();
        let primary = context
            .request()
            .connection_id
            .clone()
            .ok_or_else(Error::forbidden)?;
        let attempt = if context.server() {
            None
        } else {
            let own = c
                .query_row(
                    "SELECT attempt_id,effect_id,plan_digest FROM issued_native_returns
             WHERE operation_record_id=?1 AND consultation_record_id=?2 AND runtime_epoch=?3
               AND original_digest=?4 AND started=1 AND applied_json IS NULL",
                    params![
                        context.record_id(),
                        context.consultation_record_id(),
                        self.runtime_epoch(),
                        context.command()?.1
                    ],
                    |row| {
                        Ok(Attempt {
                            record: context.record_id().to_owned(),
                            attempt: row.get(0)?,
                            effect: row.get(1)?,
                            plan: row.get(2)?,
                        })
                    },
                )
                .optional()
                .map_err(|_| Error::storage())?
                .ok_or_else(Error::forbidden)?;
            Some(own)
        };
        let returned = Arc::new(PrivateReturn {
            consultation: context.consultation_record_id().to_owned(),
            runtime: self.runtime_epoch().to_owned(),
            primary,
            attempt,
        });
        if returned.applied(self, &c)? {
            return Err(Error::forbidden());
        }
        let mut selected = BTreeSet::new();
        requests
            .into_iter()
            .map(|request| {
                let target = request.target.as_ref();
                let source = request.source.as_deref();
                let source_id = source.map(NativeMediaOrigin::connection_id);
                let held = read
                    .media(target.connection_id(), source_id)
                    .ok_or_else(Error::forbidden)?;
                if request.footprint.target.is_empty()
                    || request
                        .footprint
                        .source
                        .as_ref()
                        .is_some_and(BTreeSet::is_empty)
                    || request
                        .footprint
                        .target
                        .iter()
                        .chain(request.footprint.source.iter().flatten())
                        .any(|format| format.medium != "audio")
                    || !selected.insert((
                        target.connection_id().to_owned(),
                        source_id.map(str::to_owned),
                        request.footprint.clone(),
                    ))
                {
                    return Err(Error::forbidden());
                }
                let facts = returned.checked_route(self, &c, target, source, &held.owner)?;
                if !self.authority_covers(held.interval(), &facts.scopes)
                    || facts.target.runtime_connection_id != held.target().runtime_connection_id
                    || facts
                        .source
                        .as_ref()
                        .map(|view| &view.runtime_connection_id)
                        != held.source().map(|view| &view.runtime_connection_id)
                {
                    return Err(Error::forbidden());
                }
                let expires_at = facts.captured.expires_at;
                let seal = Seal {
                    captured: facts.captured,
                    target: target.clone(),
                    source: source.cloned(),
                    keys: facts.keys,
                    replacement: None,
                    private: None,
                    private_replacement: None,
                    private_return: Some(returned.clone()),
                    handoff: None,
                };
                let seal = seal.selected(&request.footprint)?;
                let route = self.build_established_route(seal.clone(), &held.owner)?;
                Ok(NativeEstablishedReplacementPermit {
                    route,
                    seal,
                    target: facts.target,
                    source: facts.source,
                    expires_at,
                    may_subscribe: facts.may_subscribe,
                })
            })
            .collect()
    }
}
