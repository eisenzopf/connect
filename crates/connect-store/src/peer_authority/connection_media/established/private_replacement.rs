//! Install a specific successor into an existing private audio pair.
use super::*;
use crate::connection_control::private_consultation::{active, replacement_lineage};

#[derive(Clone)]
pub(super) struct PrivateReplacement {
    previous: Arc<NativePrivateConsultationSeal>,
    activation: Arc<NativeReplacementActivation>,
    lineage: replacement_lineage::Successor,
    retained: String,
}

impl PrivateReplacement {
    pub(super) fn for_credential_refresh(
        &self,
        store: &Store,
        c: &Connection,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        dependencies: &[Arc<NativeMediaOrigin>],
    ) -> Result<Arc<Self>> {
        let mut next = self.clone();
        let owner = self.previous.installation_owner()?;
        next.previous =
            self.previous
                .for_credential_refresh(store, c, &owner, plan, attempt, dependencies)?;
        Ok(Arc::new(next))
    }

    pub(super) fn checked_route(
        &self,
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        self.previous.require_original(store, c, owner)?;
        let candidate = self.previous.credential_origin(self.activation.origin());
        let member = |origin: &NativeMediaOrigin| {
            origin.is_same_rtp_incarnation(candidate) || origin.connection_id() == self.retained
        };
        if !member(target)
            || source.is_some_and(|source| {
                !member(source) || source.connection_id() == target.connection_id()
            })
        {
            return Err(Error::forbidden());
        }
        let live: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM confirmed_private_lifetimes
             WHERE operation_record_id=?1 AND runtime_epoch=?2 AND restored_at IS NULL
               AND selection_json=?3 AND audience_json=?4)",
                params![
                    self.previous.record_id(),
                    store.runtime_epoch(),
                    self.previous.selection,
                    self.previous.audience
                ],
                |row| row.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !live {
            return Err(Error::forbidden());
        }

        let projected: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM native_replacement_lifetimes
                 WHERE operation_record_id=?1 AND generation=?2 AND attempt_runtime=?3)",
                params![
                    candidate.offer_record_id(),
                    candidate.generation(),
                    store.runtime_epoch()
                ],
                |row| row.get(0),
            )
            .map_err(|_| Error::storage())?;
        let pending = if projected {
            None
        } else {
            Some(replacement_cut::pending_candidate(
                store,
                c,
                &self.activation,
                owner,
            )?)
        };

        let mut scene = if let Some((view, scopes, expires_at)) = &pending {
            active::validate_installed_replacement(
                store,
                c,
                self.previous.record_id(),
                &self.previous.selection,
                &self.previous.audience,
                active::ProspectivePrimary {
                    lineage: &self.lineage,
                    view,
                    scopes,
                    expires_at: *expires_at,
                },
            )?
        } else {
            active::current_switched(store, c, self.previous.record_id())?
                .ok_or_else(Error::forbidden)?
        };
        active::require_provider(
            store,
            c,
            self.previous.record_id(),
            &self.previous.selection,
            &self.previous.audience,
            &mut scene,
        )?;
        if scene.primary != candidate.connection_id()
            || scene.candidate != self.retained
            || scene.session != target.session_id()
        {
            return Err(Error::forbidden());
        }

        let resolve = |origin: &NativeMediaOrigin| {
            check_original_runtime(origin, owner)?;
            if origin.is_same_rtp_incarnation(candidate) {
                if let Some(facts) = &pending {
                    return Ok(facts.clone());
                }
            }
            // The full private scene above already checks the current private
            // lifetime. Before Ready this independent physical check must
            // not re-enter the now-retiring predecessor's private context.
            returns::closure_facts(store, c, origin)
        };
        let (target_view, mut scopes, mut expires_at) = resolve(target)?;
        expires_at = expires_at.min(scene.expires_at);
        let mut keys = BTreeSet::from([Key::new(
            "private-consultation",
            self.previous.record_id(),
            None,
        )]);
        attach_keys(c, target, &target_view, &mut keys)?;
        let may_subscribe = subscription_permission(c, target)?;
        let source_view = if let Some(source) = source {
            if !may_subscribe {
                return Err(Error::forbidden());
            }
            let (view, source_scopes, expiry) = resolve(source)?;
            require_pair_recipient_ceilings(
                &subscription_actor(c, target)?,
                &subscription_actor(c, source)?,
                &target_view,
                &view,
            )?;
            attach_keys(c, source, &view, &mut keys)?;
            scopes.extend(source_scopes);
            expires_at = expires_at.min(expiry);
            Some(view)
        } else {
            None
        };
        // Current packet eligibility depends on the prospective primary even
        // for the retained participant's unary ingress.
        let (candidate_view, _, _) = resolve(candidate)?;
        attach_keys(c, candidate, &candidate_view, &mut keys)?;
        self.previous.attach_physical_dependencies(
            c,
            &mut keys,
            Some(self.lineage.original_primary()),
            scene.remote_checked,
        )?;
        scopes.extend(scene.scopes);
        Ok(CheckedFacts {
            captured: Capture {
                target: Rights::capture_selected(&target_view)?,
                source: source_view
                    .as_ref()
                    .map(Rights::capture_selected)
                    .transpose()?,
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
    pub(crate) fn build_native_private_replacement_rtp(
        &self,
        c: &Connection,
        read: &crate::NativeReplacementSceneRead,
        prior: Arc<NativePrivateConsultationSeal>,
        activation: Arc<NativeReplacementActivation>,
        lineage: replacement_lineage::Successor,
        requests: Vec<NativeEstablishedRouteRequest>,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        let scene = read.media().source().context();
        if lineage.consultation_record_id != prior.record_id()
            || !lineage.moves(
                &scene.source_connection_id,
                activation.origin().connection_id(),
            )
            || requests.len() != 4
        {
            return Err(Error::forbidden());
        }
        let replacement = Arc::new(PrivateReplacement {
            previous: prior,
            activation,
            lineage,
            retained: scene.retained_connection_id.clone(),
        });
        let mut unique = BTreeSet::new();
        requests
            .into_iter()
            .map(|request| {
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
                {
                    return Err(Error::forbidden());
                }
                let target = &request.target;
                let source = request.source.as_deref();
                let source_id = source.map(NativeMediaOrigin::runtime_connection_id);
                if !unique.insert((
                    target.runtime_connection_id().to_owned(),
                    source_id.map(str::to_owned),
                )) {
                    return Err(Error::forbidden());
                }
                let held = read
                    .existing(target.runtime_connection_id(), source_id)
                    .ok_or_else(Error::forbidden)?;
                let facts = replacement.checked_route(self, c, target, source, &held.owner)?;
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
                    target: target.as_ref().clone(),
                    source: source.cloned(),
                    keys: facts.keys,
                    replacement: None,
                    private: None,
                    private_replacement: Some(replacement.clone()),
                    private_return: None,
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
