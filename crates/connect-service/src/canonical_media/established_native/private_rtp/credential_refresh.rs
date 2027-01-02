//! Credential alternatives share the original private cut and physical owners.
use super::*;
use crate::canonical_media::credential_refresh::RtpCredentialOwner;
use connect_store::{
    NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan, PeerAuthorityGuard,
};

pub(super) struct SignedMember {
    original: crate::back_reference::BackRef<Connection>,
    credential: ArcSwapOption<RtpCredentialOwner>,
}
impl SignedMember {
    pub(super) fn new(entry: &Arc<Connection>) -> Self {
        Self {
            original: Arc::downgrade(entry).into(),
            credential: ArcSwapOption::empty(),
        }
    }
    pub(super) fn selected(&self) -> Option<Arc<Connection>> {
        match self.credential.load_full() {
            Some(owner) => owner.selected().ok(),
            None => self.original.upgrade(),
        }
    }
    pub(super) fn registered(&self, policy: &Policy, id: &ConnectionId) -> bool {
        let Some(selected) = self.selected() else {
            return false;
        };
        policy.entries.snapshot().is_ok_and(|entries| {
            entries.get(id).is_some_and(|live| {
                Arc::ptr_eq(live, &selected)
                    || self.credential.load().as_ref().is_some_and(|owner| {
                        owner.matches(&selected)
                            && (Arc::ptr_eq(live, &owner.previous)
                                || Arc::ptr_eq(live, &owner.successor))
                    })
            })
        })
    }
    fn stage(&self, owner: &Arc<RtpCredentialOwner>) -> ControlResult<()> {
        if !self
            .selected()
            .is_some_and(|entry| Arc::ptr_eq(&entry, &owner.previous))
            || !owner.previous_current()
        {
            return Err(StreamControlError::Authority);
        }
        self.credential.store(Some(owner.clone()));
        Ok(())
    }
}

fn fence(
    route: &PrivateRoute,
    owners: &[(ConnectionId, Arc<RtpCredentialOwner>)],
    choices: &BTreeMap<ConnectionId, Arc<Connection>>,
) -> ControlResult<()> {
    for (id, owner) in owners {
        let epoch = owner.epoch_for(choices.get(id).unwrap_or(&owner.previous))?;
        match route {
            PrivateRoute::Signed(route) => route
                .lease
                .epoch
                .credential
                .fence_dependency(id.as_str(), epoch)?,
            PrivateRoute::Sip(route) => route
                .packet
                .fence_credential_dependency(id.as_str(), epoch)?,
            PrivateRoute::Credentials(_) => unreachable!("stage selects one exact incumbent"),
        }
    }
    Ok(())
}
fn current(route: &PrivateRoute) -> Option<&PrivateRoute> {
    match route {
        PrivateRoute::Signed(selected)
            if selected.lease.epoch.live()
                && selected.lease.epoch.visible()
                && selected.authority.selected_binding().is_ok() =>
        {
            Some(route)
        }
        PrivateRoute::Sip(selected) if selected.packet.credential_current() => Some(route),
        PrivateRoute::Credentials(routes) => routes.iter().find_map(current),
        _ => None,
    }
}
pub(super) fn admit(
    route: &PrivateRoute,
    scope: &MediaScope<'_>,
    source: Option<&MediaSource>,
    transport: Transport,
    binding: &ReadyMediaBinding,
) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
    match route {
        PrivateRoute::Signed(route) => {
            let Ok(packet) = route.authority.admit() else {
                // A change of the Session is being saved. What was said in
                // private may wait for this private route and for no other.
                let waits = route.lease.epoch.paused()
                    && route
                        .authority
                        .paused_binding()
                        .is_some_and(|packet| packet.matches(transport, binding, source));
                return Err(if waits {
                    scope.paused_by(route.lease.epoch.clone())
                } else {
                    StreamControlError::Authority
                });
            };
            if !route.lease.epoch.current() || !packet.matches(transport, binding, source) {
                return Err(StreamControlError::Authority);
            }
            Ok(route.lease.clone())
        }
        PrivateRoute::Sip(route) => route.packet.admit(scope, source, transport, binding),
        PrivateRoute::Credentials(routes) => {
            let mut refusal = StreamControlError::Authority;
            for route in routes.iter() {
                match admit(route, scope, source, transport, binding) {
                    Err(StreamControlError::MetadataBusy) => {
                        refusal = StreamControlError::MetadataBusy;
                    }
                    Err(_) => {}
                    admitted => return admitted,
                }
            }
            Err(refusal)
        }
    }
}

pub(crate) struct StagedPrivateCredentials {
    owners: Vec<Arc<RtpCredentialOwner>>,
    created: Vec<PrivateRoute>,
}
impl StagedPrivateCredentials {
    pub(crate) fn is_ready(&self) -> bool {
        self.owners.iter().all(|owner| owner.previous_current())
            && self.created.iter().all(PrivateRoute::ready)
    }
    pub(crate) fn finish(self) {}
}
impl Drop for StagedPrivateCredentials {
    fn drop(&mut self) {
        // Before any actual Core cut, only new prepared grants are discarded.
        // A partial/uncertain cut is owned by the caller's physical retirement.
        if self.owners.iter().all(|owner| owner.previous_current()) {
            self.created.iter().for_each(PrivateRoute::retire);
        }
    }
}
impl Policy {
    /// A phone called for a private consultation has no ordinary route.
    /// `stage_private_credential_routes` stages its pair with the successor
    /// and withholds it when the successor lost a right. That covers only the
    /// two members of the selected pair. Any other route of such a phone is
    /// still refused.
    pub(in crate::canonical_media::established_native) fn staged_with_private_phone(
        &self,
        target: &ConnectionId,
        source: Option<&ConnectionId>,
    ) -> connect_protocol::Result<bool> {
        let mut phone = false;
        for id in std::iter::once(target).chain(source) {
            phone |= self
                .initial_target(id)
                .map_err(crate::canonical_media::sip_installed::packet_prepare_error)?
                .is_some_and(|leg| !leg.uses_installed_rtp());
        }
        Ok(phone
            && self.private_rtp.snapshot().groups().any(|group| {
                group.selected()
                    && group.members.contains_key(target)
                    && source.is_none_or(|source| group.members.contains_key(source))
            }))
    }

    pub(crate) fn stage_private_credential_routes(
        &self,
        owners: &BTreeMap<ConnectionId, Arc<RtpCredentialOwner>>,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
    ) -> ControlResult<StagedPrivateCredentials> {
        let mut staged = StagedPrivateCredentials {
            owners: owners.values().cloned().collect(),
            created: vec![],
        };
        let groups = self.private_rtp.snapshot();
        for group in groups.groups() {
            if !group.selected() {
                continue;
            }
            let applicable = owners
                .iter()
                .filter(|(_, owner)| {
                    group
                        .seal
                        .retains_remote_connection(owner.previous.origin.connection_id())
                        || group.members.values().any(|member| {
                            member
                                .native()
                                .is_some_and(|entry| Arc::ptr_eq(&entry, &owner.previous))
                        })
                })
                .map(|(id, owner)| (id.clone(), owner.clone()))
                .collect::<Vec<_>>();
            if applicable.is_empty() {
                continue;
            }
            // Seal capture and active scene validation require exactly two
            // distinct private members and one retained remote. Count only
            // those current physical owners, never Session size or historical
            // replaced primaries. Thus at most 2^3 exact choices are needed.
            if applicable.len() > 3 {
                return Err(StreamControlError::Authority);
            }
            let original = group.routes.snapshot().map_err(denied)?;
            let mut replacements = BTreeMap::new();
            for (pair, existing) in original.iter() {
                let existing = current(existing)
                    .ok_or(StreamControlError::Authority)?
                    .clone();
                fence(&existing, &applicable, &BTreeMap::new())?;
                let mut alternatives = vec![existing.clone()];
                for mask in 1..(1usize << applicable.len()) {
                    let choices = applicable
                        .iter()
                        .enumerate()
                        .map(|(bit, (id, owner))| {
                            (
                                id.clone(),
                                if mask & (1 << bit) == 0 {
                                    owner.previous.clone()
                                } else {
                                    owner.successor.clone()
                                },
                            )
                        })
                        .collect::<BTreeMap<_, _>>();
                    let origins = choices
                        .values()
                        .map(|entry| entry.origin.clone())
                        .collect::<Vec<_>>();
                    let replacement = match &existing {
                        PrivateRoute::Signed(route) => {
                            let selected = |id: &ConnectionId| {
                                choices
                                    .get(id)
                                    .cloned()
                                    .or_else(|| group.members.get(id).and_then(Member::native))
                                    .ok_or(StreamControlError::Authority)
                            };
                            let target = selected(&pair.0)?;
                            let source = pair.1.as_ref().map(selected).transpose()?;
                            let selection = route.selection.as_ref().clone();
                            let footprint =
                                selection.footprint().map_err(packet_authority_error)?;
                            let authority = self
                                .store
                                .stage_native_credential_selected_rtp_from(
                                    route.authority.as_ref(),
                                    plan,
                                    attempt,
                                    proof,
                                    &target.origin,
                                    source.as_ref().map(|entry| &entry.origin),
                                    &origins,
                                    &footprint,
                                    |facts| {
                                        private_payload(
                                            &target,
                                            source.as_deref(),
                                            selection,
                                            facts,
                                        )
                                    },
                                )
                                .map_err(packet_authority_error)?;
                            let Some(authority) = authority else {
                                continue;
                            };
                            PrivateRoute::Signed(
                                private_route(
                                    authority,
                                    &group.alive,
                                    &group.cut,
                                    &group.restoration,
                                )
                                .map_err(packet_authority_error)?,
                            )
                        }
                        PrivateRoute::Sip(route) => {
                            let Some(route) = route
                                .for_credential_refresh(
                                    &self.store,
                                    plan,
                                    attempt,
                                    proof,
                                    &group.seal,
                                    &origins,
                                    &choices,
                                )
                                .map_err(packet_authority_error)?
                            else {
                                continue;
                            };
                            PrivateRoute::Sip(route)
                        }
                        PrivateRoute::Credentials(_) => unreachable!(),
                    };
                    fence(&replacement, &applicable, &choices)?;
                    staged.created.push(replacement.clone());
                    alternatives.push(replacement);
                }
                replacements.insert(
                    pair.clone(),
                    PrivateRoute::Credentials(Arc::new(alternatives)),
                );
            }
            for (id, owner) in &applicable {
                if let Some(Member {
                    physical: Physical::Signed(member),
                    ..
                }) = group.members.get(id)
                {
                    member.stage(owner)?;
                }
            }
            let mut routes = group.routes.try_lock().map_err(metadata_contention)?;
            if !group.selected() || !group.alive.load(Ordering::Acquire) {
                return Err(StreamControlError::Authority);
            }
            *routes = replacements;
        }
        Ok(staged)
    }
}
