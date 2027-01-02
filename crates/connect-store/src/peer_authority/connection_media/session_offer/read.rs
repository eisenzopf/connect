//! Active public offers use their original fixed grants. Readers carry
//! negative liveness checks and must acquire the whole current interval.
use super::*;

#[derive(Clone, Default)]
pub struct SessionLifetime(
    pub(super) Option<Weak<Active>>,
    pub(super) Option<crate::runtime_membership::RoleGrant>,
);

impl PartialEq for SessionLifetime {
    fn eq(&self, other: &Self) -> bool {
        let offer = match (&self.0, &other.0) {
            (None, None) => true,
            (Some(a), Some(b)) => a.ptr_eq(b),
            _ => false,
        };
        offer
            && match (&self.1, &other.1) {
                (None, None) => true,
                (Some(a), Some(b)) => a.same(b),
                _ => false,
            }
    }
}

impl SessionLifetime {
    /// A connection admitted without a public offer, such as a private
    /// consultation leg, still ends with the role its media is granted under.
    pub(crate) fn role(grant: crate::runtime_membership::RoleGrant) -> Self {
        Self(None, Some(grant))
    }
    /// The same connection once a sealed cut has given its member `role`.
    pub(crate) fn given(&self, role: &str) -> Self {
        Self(
            self.0.clone(),
            self.1.as_ref().map(|grant| grant.given(role)),
        )
    }
    pub(crate) fn watch(&self, watch: &mut crate::media_authorization::Watch) {
        if let Some(role) = &self.1 {
            role.watch_media(watch);
        }
        if let Some(active) = self.0.as_ref().and_then(Weak::upgrade) {
            // Subscribe before sampling the phase. Active::current uses the
            // complete media credential even where signal custody is narrower.
            watch.listen(active.phase_changed.listen());
            watch.generation(&active.generation);
            if active.phase.load(Ordering::Acquire) == PENDING {
                watch.generation(&active.admission);
                watch.deadline(active.until);
                if let Some(controller) = active.pending_controller.clone() {
                    watch.listen(async move { controller.invalidated().await });
                }
            }
            let credentials = active.media_credential().clone();
            let endpoint = active.endpoint.clone();
            watch.listen(async move { credentials.invalidated().await });
            watch.listen(async move { endpoint.invalidated().await });
        }
    }
    pub(crate) fn current(&self) -> bool {
        self.valid_with(Active::current)
    }
    /// The same connection for a route that uses only these formats.
    pub(in crate::peer_authority::connection_media) fn selected(
        &self,
        formats: &std::collections::BTreeSet<EstablishedRtpFormat>,
    ) -> Result<Self> {
        let role = self.1.as_ref().map(|role| role.selected(formats));
        Ok(Self(self.0.clone(), role.transpose()?))
    }
    pub(in crate::peer_authority::connection_media) fn permits_data(&self) -> bool {
        self.1.as_ref().is_none_or(|role| role.permits_data())
    }
    pub(in crate::peer_authority::connection_media) fn signal_current(&self) -> bool {
        self.valid_with(Active::physical_current)
    }
    fn valid_with(&self, valid: fn(&Active) -> bool) -> bool {
        self.1.as_ref().is_none_or(|role| role.current())
            && self
                .0
                .as_ref()
                .is_none_or(|weak| weak.upgrade().is_some_and(|active| valid(&active)))
    }
    pub(crate) fn terminal(&self) -> bool {
        self.1.as_ref().is_some_and(|role| role.terminal())
            || self
                .0
                .as_ref()
                .is_some_and(|weak| weak.upgrade().is_none_or(|active| !active.current()))
    }
}

impl NativeMediaOrigin {
    /// Read a published offer only inside its original delivery interval.
    /// This observation does not retain the lease or confer media authority.
    /// `public` says that this person left their private consultation for the
    /// Session, so its two members are no longer the only readers. Whoever
    /// joined after the offer still does not see it, as for any other one.
    pub(crate) fn session_publication(
        &self,
        actor: &Actor,
        member: &connect_protocol::membership::MemberView,
        public: bool,
    ) -> Result<Option<connect_protocol::events::ConnectionState>> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        if actor.identity_id != member.identity_id
            || !actor.permits("session_get")
            || !actor.permits_recipient(&active.actor.identity_id)
            || !active.audience.offer().is_some_and(|audience| {
                audience.addressed_to(member) || (public && audience.addressed_once_public(member))
            })
            || !active.presence.active()
            || !active.current()
            || active.phase.load(Ordering::Acquire) != READY
        {
            return Ok(None);
        }
        Ok(Some(connect_protocol::events::ConnectionState {
            connection_id: self.connection_id().into(),
            session_id: self.session_id().into(),
            participant_id: self.participant_id().into(),
            membership_epoch: self.membership_epoch(),
            endpoint_id: active.view.connection.endpoint_id.clone(),
            device_id: active.view.device_id.clone(),
            generation: self.generation(),
            revision: 1,
            stream_revision: Some(active.revision()?),
            state: "ready".into(),
            replaces: None,
        }))
    }

    /// Whether a confirmed handoff used up the consultation that this leg was
    /// signed for. An ordinary leg never had such an audience.
    pub(crate) fn left_private_consultation(&self, c: &rusqlite::Connection) -> Result<bool> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        match active.view.private_consultation.as_deref() {
            Some(record) => crate::transitions::private_execution::links::media::consumed(
                c,
                self.session_id(),
                self.owner
                    .upgrade()
                    .ok_or_else(Error::forbidden)?
                    .runtime_epoch(),
                record,
            ),
            None => Ok(false),
        }
    }

    /// The current streams of a connection that the caller has already shown
    /// to this reader, with the control revision that they describe. Nothing
    /// is listed once the connection stopped or was replaced.
    pub(crate) fn published_streams(
        &self,
        parent: &mut connect_protocol::events::ConnectionState,
    ) -> Result<Vec<connect_protocol::events::StreamState>> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        if !active.data_ready()
            || self.connection_id() != parent.connection_id
            || self.session_id() != parent.session_id
            || self.generation() != parent.generation
            || self.participant_id() != parent.participant_id
            || self.membership_epoch() != parent.membership_epoch
        {
            return Ok(Vec::new());
        }
        let _control = active.control.lock().map_err(|_| Error::storage())?;
        let revision = active.revision()?;
        let streams = active.streams()?.current(revision, parent);
        parent.stream_revision = Some(revision);
        Ok(streams)
    }

    /// What this live Session connection was admitted with. Reading its media
    /// needs all of it, whoever sent the command.
    pub(in crate::peer_authority) fn session_scopes(&self) -> Option<&[AuthorityScope]> {
        self.session_active().map(|active| active.lifetime().0)
    }

    pub(in crate::peer_authority::connection_media) fn session_active(
        &self,
    ) -> Option<&Arc<Active>> {
        match &self.attempt {
            NativeMediaAdmission::Session(active) => Some(active),
            NativeMediaAdmission::Runtime(runtime) => runtime.activated.published(),
            _ => None,
        }
    }
}

impl Active {
    /// Still negotiating, for a member who will see the connection.
    pub(in crate::peer_authority::connection_media) fn unlisted(
        &self,
        member: &connect_protocol::membership::MemberView,
    ) -> bool {
        self.phase.load(Ordering::Acquire) == PENDING
            && self
                .audience
                .offer()
                .is_some_and(|audience| audience.addressed_to(member))
    }

    pub(in crate::peer_authority::connection_media) fn require_peer(
        &self,
        store: &Store,
        target: &NativeMediaOrigin,
        proof: &PeerAuthorityGuard,
    ) -> Result<()> {
        self.require_sender(store, target, proof)?;
        if !matches!(&proof.request.command,PeerCommand::NativeConnectionOffer(i) if i==&target.intent)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    fn require_sender(
        &self,
        store: &Store,
        target: &NativeMediaOrigin,
        proof: &PeerAuthorityGuard,
    ) -> Result<()> {
        let issuer = proof.offer_issuer.as_deref().ok_or_else(Error::forbidden)?;
        let witness = proof.runtime_offer_witness().ok_or_else(Error::forbidden)?;
        if !self.current()
            || !witness.current_in(store)
            || !target.owner.ptr_eq(&Arc::downgrade(&proof._owner))
            || !proof.current()
            || proof.native_member() != Some((target.participant_id(), target.membership_epoch()))
            || target.binding.credentials.last() != proof.request.credentials.last()
            || issuer.actor.identity_id != self.actor.identity_id
            || issuer.actor.credential_id != self.actor.credential_id
            || proof.request.key_id != target.binding.key_id
            || proof.request.device != target.binding.device
            || proof.request.algorithm != target.binding.algorithm
            || !target.credential_matches()
            || proof.replacement_record().is_some()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl Store {
    pub(in crate::peer_authority::connection_media) fn session_media_read(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<NativeMediaRead> {
        let active = target.session_active().ok_or_else(Error::forbidden)?;
        let publishing = source
            .map(|source| source.session_active().ok_or_else(Error::forbidden))
            .transpose()?;
        self.offered_media_read((target, active), source.zip(publishing), held, |owner| {
            source.map_or(Ok(()), |source| {
                require_private_scope(owner, target, source)
            })
        })
    }

    /// The right that a prepared device and one other person have to one
    /// direction of audio, before the switch publishes that device. Exactly one
    /// of `target` and `source` is the prepared device. It is read from the
    /// device's own signed admission, never from `previous`, the device it
    /// replaces. `previous` only says where a private talk would exclude the
    /// two. This read is a proof for the switch and admits no packet.
    pub fn try_prepared_successor_read(
        &self,
        previous: &NativeMediaOrigin,
        target: &NativeMediaOrigin,
        source: &NativeMediaOrigin,
    ) -> Result<NativeMediaRead> {
        let receiving = matches!(&target.attempt, NativeMediaAdmission::Runtime(runtime)
            if runtime.activated.published().is_none());
        let (prepared, other) = if receiving {
            (target, source)
        } else {
            (source, target)
        };
        let NativeMediaAdmission::Runtime(runtime) = &prepared.attempt else {
            return Err(Error::forbidden());
        };
        if runtime.private.is_some()
            || runtime.activated.published().is_some()
            || runtime.activated.predecessor() != previous.connection_id()
            || prepared.runtime_successor_current() != Some(true)
            || other.connection_id() == previous.connection_id()
        {
            return Err(Error::forbidden());
        }
        let staged = runtime.activated.active();
        let current = other.session_active().ok_or_else(Error::forbidden)?;
        let (to, from) = if receiving {
            (staged, current)
        } else {
            (current, staged)
        };
        let read = self.offered_media_read((target, to), Some((source, from)), None, |owner| {
            if receiving {
                require_private_scope(owner, previous, source)
            } else {
                require_private_scope(owner, target, previous)
            }
        })?;
        if !read.permits_subscriptions()
            || !read.source().is_some_and(|view| {
                connect_protocol::session_control::role_permits_rtp_source(&view.presence_role)
            })
        {
            return Err(Error::forbidden());
        }
        Ok(read)
    }

    fn offered_media_read(
        &self,
        (target, active): (&NativeMediaOrigin, &Arc<Active>),
        source: Option<(&NativeMediaOrigin, &Arc<Active>)>,
        held: Option<&Arc<AuthorityGuardSet>>,
        private_scope: impl FnOnce(&InstallationOwnership) -> Result<()>,
    ) -> Result<NativeMediaRead> {
        let owner = current_owner(self, target)?;
        if !target.credential_matches() || target.rtp_credential_projection.is_some() {
            return Err(Error::forbidden());
        }
        let (view, mut scopes, mut expires_at) = active.facts()?;
        let source_view = if let Some((source, publishing)) = source {
            current_owner(self, source)?;
            if target.session_id() != source.session_id()
                || target.conversation_id() != source.conversation_id()
                || !source.credential_matches()
                || source.rtp_credential_projection.is_some()
            {
                return Err(Error::forbidden());
            }
            let (source_view, dependencies, until) = publishing.facts()?;
            require_pair_recipient_ceilings(&active.actor, &publishing.actor, &view, &source_view)?;
            scopes.extend(dependencies);
            expires_at = expires_at.min(until);
            Some(source_view)
        } else {
            None
        };
        let scopes = AuthorityScope::merged(&scopes)?;
        let guard = match held {
            Some(guard) if self.authority_covers(guard, &scopes) => guard.clone(),
            Some(_) => return Err(Error::forbidden()),
            None => self.try_acquire_authority(&scopes)?,
        };
        // Consult and return may change the private pair while acquiring
        // the merged interval. Inspect it only with both scopes held.
        private_scope(&owner)?;
        let read = NativeMediaRead {
            _live: None,
            _source_live: None,
            established: None,
            target: view,
            source: source_view,
            _scopes: guard,
            owner,
            expires_at,
            may_subscribe: active.actor.permits("stream.subscribe"),
        };
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}

impl NativeMediaOrigin {
    /// The person's current credential positively lacks the right to media,
    /// as after a step-up whose consent covers signals only. The connection
    /// and its signals live on. An ended or changing one answers `false`: a
    /// missing observation is never taken for a settled absence.
    pub fn signals_only(&self) -> bool {
        self.session_active()
            .is_some_and(|active| active.current() && !active.actor.permits("connection.offer"))
    }
}

impl Store {
    /// The connection as a role change sees it. A connection left with signals
    /// only still has a role, so this asks for no media right and grants none.
    pub fn try_session_role_view(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<PeerConnectionProjection> {
        current_owner(self, origin)?;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        if !origin.credential_matches() || origin.rtp_credential_projection.is_some() {
            return Err(Error::forbidden());
        }
        Ok(active.presence_facts()?.0)
    }

    /// The same view inside the interval of one role change. It is no media
    /// read: it names no source and permits no subscription.
    pub(in crate::peer_authority::connection_media) fn session_role_read(
        &self,
        origin: &NativeMediaOrigin,
        held: &Arc<AuthorityGuardSet>,
    ) -> Result<NativeMediaRead> {
        let owner = current_owner(self, origin)?;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        if !origin.credential_matches() || origin.rtp_credential_projection.is_some() {
            return Err(Error::forbidden());
        }
        let (target, scopes, expires_at) = active.presence_facts()?;
        if !self.authority_covers(held, &AuthorityScope::merged(&scopes)?) {
            return Err(Error::forbidden());
        }
        let read = NativeMediaRead {
            _live: None,
            _source_live: None,
            established: None,
            target,
            source: None,
            _scopes: held.clone(),
            owner,
            expires_at,
            may_subscribe: false,
        };
        read.current().then_some(read).ok_or_else(Error::forbidden)
    }

    /// Re-enter only the original signed activation. The thread blocks on
    /// authority release, with no transaction or polling metadata loop.
    pub fn resume_session_offer(
        &self,
        credential: &str,
        attempt: &SessionOfferLease,
        wait: &AuthorityWait,
    ) -> Result<NativeMediaRead> {
        let origin = attempt.origin();
        current_owner(self, origin)?;
        if origin.binding.credentials.last().map(String::as_str) != Some(credential)
            || !attempt.current()
            || attempt.active.phase.load(Ordering::Acquire) != PENDING
        {
            return Err(Error::forbidden());
        }
        let mut scopes = attempt.active.scopes.to_vec();
        scopes.extend(native_offer_activation_scopes(&origin.intent)?);
        let scopes = AuthorityScope::merged(&scopes)?;
        let held = self.acquire_authority(&scopes, wait)?;
        let read = self.session_media_read(origin, None, Some(&held))?;
        if !read.session_activation_for(origin) {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}

impl NativeMediaRead {
    /// A new reader for the same public connection ID cannot authorize an
    /// earlier physical invocation. Require exact origin and Write custody.
    pub fn session_activation_for(&self, origin: &NativeMediaOrigin) -> bool {
        let Some(original) = origin.session_active() else {
            return false;
        };
        self.source.is_none()
            && self.current()
            && self
                .target
                .session_lifetime
                .0
                .as_ref()
                .is_some_and(|live| Weak::ptr_eq(&Arc::downgrade(original), live))
            && self.target.runtime_connection_id == origin.runtime_connection_id()
            && original.phase.load(Ordering::Acquire) == PENDING
            && native_offer_activation_scopes(&origin.intent)
                .is_ok_and(|held| self._scopes.covers(&held))
    }
}

impl SessionOfferLease {
    pub fn check_replay(
        &self,
        store: &Store,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<()> {
        let origin = self.origin();
        if !self.current()
            || self.active.phase.load(Ordering::Acquire) != PENDING
            || origin.binding.credentials.last().map(String::as_str) != Some(credential)
            || !store.authority_covers(&proof._scopes, &self.active.scopes)
        {
            return Err(Error::forbidden());
        }
        self.active.require_sender(store, origin, proof)?;
        let PeerCommand::NativeConnectionOffer(retry) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let original = &origin.intent;
        if retry.operation_id != original.operation_id
            || retry.connection_id != original.connection_id
            || retry.session_id != original.session_id
            || retry.conversation_id != original.conversation_id
        {
            return Err(Error::forbidden());
        }
        if retry != original {
            return Err(Error::new(
                "conflict",
                "Different intent for the same pending offer",
            ));
        }
        Ok(())
    }
}

impl NativeMediaOrigin {
    /// Signal custody uses the exact currently published sender. A media
    /// subscription and the original offer grant confer no tone permission.
    pub(in crate::peer_authority) fn session_signal_projection(
        &self,
        store: &Store,
        actor: &Actor,
        device: &str,
        key: &str,
    ) -> Result<crate::NativeStreamProjection> {
        current_owner(store, self)?;
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        self.checked_projection(actor, device, key, active.view()?)
    }

    pub(in crate::peer_authority) fn session_dtmf_projection(
        &self,
        store: &Store,
        actor: &Actor,
        device: &str,
        key: &str,
    ) -> Result<crate::NativeStreamProjection> {
        signal_owner(store, self)?;
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        // A newly granted signal direction cannot revive an old listener.
        active.actor.require("dtmf.send")?;
        actor.require("dtmf.send")?;
        if active.actor.scope.recipients != actor.scope.recipients {
            return Err(Error::forbidden());
        }
        self.checked_projection(actor, device, key, active.signal_facts()?.0)
    }

    fn checked_projection(
        &self,
        actor: &Actor,
        device: &str,
        key: &str,
        connection: PeerConnectionProjection,
    ) -> Result<crate::NativeStreamProjection> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        if !self.credential_matches()
            || self.rtp_credential_projection.is_some()
            || active.phase.load(Ordering::Acquire) != READY
            || self.binding.device.id != device
            || self.binding.key_id != key
            || active.actor.identity_id != actor.identity_id
            || active.actor.credential_id != actor.credential_id
        {
            return Err(Error::forbidden());
        }
        if connection.connection.connection_id != self.connection_id()
            || connection.connection.membership_epoch != self.membership_epoch()
            || connection.connection.participant_id != self.participant_id()
            || connection.connection.generation != self.generation()
        {
            return Err(Error::forbidden());
        }
        Ok(crate::NativeStreamProjection {
            parent_record_id: self.offer_record_id().into(),
            parent_operation_id: self.intent.operation_id.clone(),
            stream_revision: active.revision()?,
            connection,
        })
    }
}

impl NativeMediaOrigin {
    pub(in crate::peer_authority) fn held_signal_projection(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
        wire: &connect_protocol::native_streams::Intent,
    ) -> Result<crate::NativeStreamProjection> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        let actor = active.actor();
        actor.require("dtmf.send")?;
        if wire.conversation_id != self.conversation_id()
            || wire.session_id != self.session_id()
            || wire.connection_id != self.connection_id()
            || wire
                .by_participant
                .as_deref()
                .is_some_and(|pid| pid != self.participant_id())
            || proof.request.credentials.last() != self.binding.credentials.last()
            || proof.request.algorithm != self.binding.algorithm
            || proof.request.device != self.binding.device
            || actor.identity_id != proof.metadata.actor.identity_id
            || actor.credential_id != proof.metadata.actor.credential_id
            || !store.authority_covers(Store::peer_scopes(proof), active.lifetime().0)
        {
            return Err(Error::forbidden());
        }
        self.session_dtmf_projection(
            store,
            &proof.metadata.actor,
            &proof.request.device.id,
            &proof.request.key_id,
        )
    }
}

impl SessionLifetime {
    /// Labels come from the committed connection observation. An offered
    /// label alone cannot authorize a Data publication.
    pub(crate) fn data_stream(&self, label: &str, revision: u64) -> Result<Option<bool>> {
        let Some(weak) = &self.0 else { return Ok(None) };
        let active = weak.upgrade().ok_or_else(Error::forbidden)?;
        Ok(Some(
            self.current()
                && active.data_ready()
                && active.revision()? == revision
                && active
                    .ready_streams
                    .get()
                    .is_some_and(|ids| ids.iter().any(|id| id == label)),
        ))
    }
    /// Pin the dependencies of this exact projected source for Data admission.
    /// A replacement has additional readers (including its original record).
    /// The scope names alone grant no authority to publish or deliver.
    pub(in crate::peer_authority) fn extend_data_scopes(
        &self,
        scopes: &mut Vec<AuthorityScope>,
    ) -> Result<()> {
        let Some(weak) = &self.0 else { return Ok(()) };
        let active = weak.upgrade().ok_or_else(Error::forbidden)?;
        if !self.current() || active.phase.load(Ordering::Acquire) != READY {
            return Err(Error::forbidden());
        }
        scopes.extend_from_slice(active.lifetime().0);
        Ok(())
    }

    /// A private ICE attempt shares the physical connection's control slot.
    /// It does not change the stream revision or the active routing selector.
    pub(crate) fn ice_parent(&self) -> Result<Option<(Vec<String>, i64)>> {
        let Some(weak) = &self.0 else { return Ok(None) };
        let active = weak.upgrade().ok_or_else(Error::forbidden)?;
        if !self.current() || active.phase.load(Ordering::Acquire) != READY {
            return Err(Error::forbidden());
        }
        let audience = active.control_audience()?;
        Ok(Some((
            audience.recipients.to_vec(),
            active.credentials.deadline(),
        )))
    }
    pub(crate) fn reserve_ice(&self, record: &str, revision: u64, until: i64) -> Result<()> {
        let Some(weak) = &self.0 else { return Ok(()) };
        let active = weak.upgrade().ok_or_else(Error::forbidden)?;
        let mut control = active.control.lock().map_err(|_| Error::storage())?;
        if !self.current()
            || active.phase.load(Ordering::Acquire) != READY
            || active.revision()? != revision
            || control.open()
        {
            return Err(Error::new(
                "conflict",
                "Original connection control is occupied or retired",
            ));
        }
        control.ice = Some(control_slot::IceSlot {
            record: record.into(),
            until,
            lost: false,
        });
        Ok(())
    }
    pub(crate) fn ice_current(&self) -> bool {
        self.current()
    }
    /// Nobody can say what this restart did. It keeps the connection closed to
    /// everything but its end, until its outcome is known after all.
    pub(crate) fn lose_ice(&self, record: &str) {
        if let Some(active) = self.0.as_ref().and_then(Weak::upgrade) {
            if let Ok(mut control) = active.control.lock() {
                if let Some(ice) = control.ice.as_mut().filter(|ice| ice.record == record) {
                    ice.lost = true;
                }
            }
        }
    }
    pub(crate) fn release_ice(&self, record: &str) {
        if let Some(active) = self.0.as_ref().and_then(Weak::upgrade) {
            if let Ok(mut control) = active.control.lock() {
                if control.ice.as_ref().is_some_and(|ice| ice.record == record) {
                    control.ice = None;
                    active.settle(&mut control);
                }
            }
        }
    }
}
