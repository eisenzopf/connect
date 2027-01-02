//! Prepare a *dormant* role projection from the signed target. Only a
//! committed replacement may put it into the active Session roster.
use super::*;
use crate::runtime_membership::Generation;
use connect_protocol::connection_control::PreparedConnection;
mod publication;

#[derive(Clone)]
pub(in crate::peer_authority::connection_media) struct SignedRole {
    actor: Actor,
    tenant: String,
    scopes: Arc<[AuthorityScope]>,
    original: Original,
}

#[derive(Clone)]
struct Original {
    owner: (i64, i64),
    operation: String,
    old: String,
    retained: String,
}

pub(in crate::peer_authority::connection_media) struct Successor {
    active: Arc<Active>,
    original: Original,
    /// The routes that were refused while this device was not yet in the call.
    media: Weak<crate::media_authorization::Registry>,
}

impl SignedRole {
    pub(in crate::peer_authority::connection_media) fn retained(&self) -> &str {
        &self.original.retained
    }

    pub(in crate::peer_authority::connection_media) fn capture(
        replacement: &RuntimeReplacement,
        metadata: &CredentialMetadata,
        guard: &AuthorityGuardSet,
    ) -> Self {
        Self {
            actor: metadata.actor.clone(),
            tenant: metadata.tenant_id.clone(),
            scopes: guard.read_scopes().into(),
            original: Original {
                owner: replacement.durable_keys,
                operation: replacement.operation.clone(),
                old: replacement.source.clone(),
                retained: replacement.retained.clone(),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::peer_authority::connection_media) fn prepare(
        &self,
        owner: &Arc<InstallationOwnership>,
        intent: &OfferIntent,
        connection: &PreparedConnection,
        endpoint: Arc<VerifiedEndpoint>,
        credentials: RuntimeCredentialWitness,
        admission: &Generation,
        runtime: &str,
        record: &str,
        media: Weak<crate::media_authorization::Registry>,
    ) -> Result<Successor> {
        let member = owner.memberships.prepare_offer(
            &self.actor,
            &self.tenant,
            intent,
            &connection.participant_id,
            connection.membership_epoch,
        )?;
        if !member.roster.same(admission) || endpoint.identity != self.actor.identity_id {
            return Err(Error::forbidden());
        }
        let mut connection = connection.clone();
        connection.revision = connection
            .revision
            .checked_add(1)
            .ok_or_else(Error::forbidden)?;
        let view = PeerConnectionProjection {
            session_lifetime: Default::default(),
            session: member.session,
            connection,
            runtime_connection_id: runtime.into(),
            device_id: endpoint.device.clone(),
            endpoint_address: endpoint.address.clone(),
            endpoint_transport: endpoint.transport.clone(),
            endpoint_capabilities: endpoint.capabilities.clone(),
            accepted_capabilities: member.accepted.as_ref().clone(),
            presence_role: member.presence_role,
            offer: intent.offer.clone(),
            private_consultation: None,
            handoff_preparation: false,
            publication_suspended: false,
        };
        let mut slot = vec![
            view.connection.connection_id.clone(),
            self.original.old.clone(),
        ];
        let mut joined = None;
        if let Some(previous) = owner
            .session_offers
            .lookup(&intent.session_id, &self.original.old)?
            .as_ref()
            .and_then(|origin| origin.session_active())
        {
            slot.extend(previous.slot.iter().skip(1).cloned());
            // A private leg was never offered to the others of the call.
            let of = &previous.view.connection;
            if previous.view.private_consultation.is_none()
                && of.participant_id == view.connection.participant_id
                && of.membership_epoch == view.connection.membership_epoch
            {
                joined = previous.joined;
            }
        }
        let active = Arc::new(Active {
            installation: Arc::downgrade(owner),
            record: record.into(),
            slot: slot.into(),
            ready_sequence: Default::default(),
            ready_streams: Default::default(),
            actor: self.actor.clone(),
            signed: None,
            view,
            endpoint,
            until: credentials.deadline(),
            credentials,
            generation: member.presence.life.clone(),
            presence: member.presence,
            scopes: self.scopes.clone(),
            phase: Arc::new(AtomicU8::new(PENDING)),
            phase_changed: Arc::new(event_listener::Event::new()),
            credential_epoch: 0,
            credential_phase: AtomicU8::new(READY),
            renewed_physical: Default::default(),
            admission: member.roster,
            pending_controller: None,
            stream_revision: Default::default(),
            revision_changed: Default::default(),
            catalog: Default::default(),
            control: Default::default(),
            streams: Default::default(),
            // A replacement's public snapshot is decoded by its own history.
            audience: Audience::Successor {
                conversation: intent.conversation_id.clone(),
                keys: self.original.owner,
                subjects: member.subjects.into(),
                epochs: member.memberships,
            },
            joined,
            topology_floor: Default::default(),
            first_flow: Default::default(),
        });
        Ok(Successor {
            active,
            original: self.original.clone(),
            media,
        })
    }
}

impl Successor {
    /// The same published move under the next signer of this device.
    pub(in crate::peer_authority::connection_media) fn renewed(&self, active: Arc<Active>) -> Self {
        Self {
            active,
            original: self.original.clone(),
            media: self.media.clone(),
        }
    }
    /// Also before its publication, unlike [`Self::published`].
    pub(super) fn active(&self) -> &Arc<Active> {
        &self.active
    }
    pub(super) fn predecessor(&self) -> &str {
        &self.original.old
    }
    pub(in crate::peer_authority::connection_media) fn current(&self) -> bool {
        self.active.current()
    }
    pub(in crate::peer_authority::connection_media) fn published(&self) -> Option<&Arc<Active>> {
        (self.active.phase.load(Ordering::Acquire) != PENDING).then_some(&self.active)
    }
}

impl NativeMediaOrigin {
    /// Check the signed replacement offer's exact recipient and role before
    /// retaining a previously established, reciprocal SIP subscription. The
    /// caller must also hold both selected incumbent ports and the same call.
    pub fn retained_sip_direction(
        &self,
        predecessor: &str,
        identity: &str,
        participant: &str,
        epoch: u64,
    ) -> Result<SessionLifetime> {
        let NativeMediaAdmission::Runtime(runtime) = &self.attempt else {
            return Err(Error::forbidden());
        };
        let active = &runtime.activated.active;
        let audience = active.control_audience()?;
        if runtime.private.is_some()
            || runtime.activated.predecessor() != predecessor
            || self.runtime_successor_current() != Some(true)
            || !active.actor.permits("connection.offer")
            || !active.actor.permits("stream.subscribe")
            || !active.actor.permits_recipient(identity)
            || !audience.recipients.iter().zip(audience.epochs.iter()).any(
                |(recipient, (pid, incarnation))| {
                    recipient == identity && pid == participant && *incarnation == epoch
                },
            )
        {
            return Err(Error::forbidden());
        }
        self.capture_publication_direction()?
            .ok_or_else(Error::forbidden)
    }

    /// A negative source-direction witness for a staged pair. It cannot
    /// authorize an unpublished connection or mint a new route.
    pub fn capture_publication_direction(&self) -> Result<Option<SessionLifetime>> {
        let active = match &self.attempt {
            NativeMediaAdmission::Session(active) => active,
            NativeMediaAdmission::Runtime(runtime) => &runtime.activated.active,
            _ => return Ok(None),
        };
        let view = active.view()?;
        if !connect_protocol::session_control::role_permits_rtp_source(&view.presence_role) {
            return Err(Error::forbidden());
        }
        Ok(Some(view.session_lifetime))
    }

    /// The activation receipt fixes the starting revision. Only exact
    /// committed controls on this physical origin can advance it.
    pub fn successor_stream_revision(&self) -> Option<u64> {
        let active = self.session_active()?;
        let revision = active.revision().ok()?;
        (self.runtime_successor_current() == Some(true)
            && active.phase.load(Ordering::Acquire) == READY)
            .then_some(revision)
    }

    /// Keep the streams that the physical cut installed until its journaled
    /// receipt confirms the same revision. Nobody can read them before that.
    pub fn prepare_successor_streams(
        &self,
        revision: u64,
        bindings: &[connect_protocol::native_streams::CodecBinding],
        gates: &[connect_protocol::native_audience::AudienceStreamState],
    ) -> Result<()> {
        let NativeMediaAdmission::Runtime(runtime) = &self.attempt else {
            return Err(Error::forbidden());
        };
        let active = &runtime.activated.active;
        let _control = active.control.lock().map_err(|_| Error::storage())?;
        if active.phase.load(Ordering::Acquire) != PENDING {
            return Err(Error::forbidden());
        }
        let mut streams = active.streams()?;
        streams.start(revision, self.generation(), bindings);
        streams.audience(revision, revision, gates);
        Ok(())
    }

    pub fn retire_runtime_successor(self: &Arc<Self>) {
        let NativeMediaAdmission::Runtime(runtime) = &self.attempt else {
            return;
        };
        let active = &runtime.activated.active;
        let mut changed = false;
        let mut retire = || changed = active.phase.swap(RETIRED, Ordering::AcqRel) != RETIRED;
        if let Some(owner) = self.owner.upgrade() {
            owner.session_offers.remove(self, retire);
        } else {
            retire();
        }
        if changed {
            active.phase_changed.notify(usize::MAX);
        }
    }

    /// This wait does not keep a grant or Store handle alive. Arm before
    /// checking readiness to cover a fast COMMIT or close before first poll.
    pub fn runtime_successor_change(
        &self,
    ) -> Option<(i64, impl std::future::Future<Output = ()> + Send + 'static)> {
        let NativeMediaAdmission::Runtime(runtime) = &self.attempt else {
            return None;
        };
        Some(runtime.activated.active.lifetime_signal())
    }
}

impl SessionLifetime {
    pub fn publication_direction_current(&self) -> bool {
        self.publication_direction(crate::Reading::InForce)
    }

    pub fn publication_direction(&self, reading: crate::Reading) -> bool {
        self.0.is_some()
            && self.1.is_some()
            && match reading {
                crate::Reading::InForce => self.current(),
                crate::Reading::MayResume => !self.terminal(),
            }
    }
}
