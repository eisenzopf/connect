//! An ordinary Session control needs the exact published physical origin. An original
//! receipt only authorizes observation under today's caller permissions.
use super::*;
mod reconciliation;
mod session_policy;
use crate::peer_authority::OfferAccess;
use crate::runtime_membership::{Access, ConnectionScope, Generation};
use connect_protocol::native_streams::{Command, Intent};
pub use session_policy::RuntimeCodecTarget;

fn intent(request: &PeerAuthorityRequest) -> Result<&Intent> {
    let PeerCommand::NativeStream(intent) = &request.command else {
        return Err(Error::forbidden());
    };
    if !matches!(
        intent.command,
        Command::End | Command::Advertise | Command::Subscribe | Command::Unsubscribe
    ) && !intent.local_update()
        && !intent.codec_update()
    {
        return Err(Error::forbidden());
    }
    intent.validate()?;
    Ok(intent)
}

fn digest(wire: &Intent) -> Result<[u8; 32]> {
    let (hash, _) =
        crate::transitions::digest(&serde_json::to_value(wire).map_err(|_| Error::storage())?)?;
    let mut bytes = [0; 32];
    hex::decode_to_slice(hash, &mut bytes).map_err(|_| Error::storage())?;
    Ok(bytes)
}

impl RuntimeOffer {
    pub fn require_control(&self, wire: &Intent) -> Result<()> {
        let original = match (self.command, wire.command) {
            (RuntimeConnectionCommand::Update(hash), Command::Update)
                if wire.local_update() || wire.codec_update() =>
            {
                hash
            }
            (RuntimeConnectionCommand::End(hash), Command::End)
            | (RuntimeConnectionCommand::Advertise(hash), Command::Advertise)
            | (RuntimeConnectionCommand::Subscribe(hash), Command::Subscribe)
            | (RuntimeConnectionCommand::Unsubscribe(hash), Command::Unsubscribe) => hash,
            _ => return Err(Error::forbidden()),
        };
        if wire.operation_id != self.operation
            || wire
                .by_participant
                .as_ref()
                .is_some_and(|p| p != &self.participant)
        {
            return Err(Error::forbidden());
        }
        wire.validate()?;
        if wire.session_id != self.session
            || wire.conversation_id != self.conversation
            || wire.connection_id != self.source
            || digest(wire)? != original
        {
            return Err(Error::new(
                "conflict",
                "Operation ID already names a different intent",
            ));
        }
        Ok(())
    }
}

impl NativeMediaOrigin {
    fn control_source(
        &self,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<&Active> {
        let wire = intent(request)?;
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        meta.actor.require("connection.offer")?;
        meta.actor.require(wire.command.required_scope())?;
        if !active.current()
            || active.phase.load(Ordering::Acquire) != READY
            || !session_owned(&active.view.endpoint_transport)
            || !active.control_audience()?.matches_principal(meta)
            || !self.credential_matches()
            || self.rtp_credential_projection.is_some()
            || meta.actor.credential_id != active.actor.credential_id
            || request.credentials.last() != self.binding.credentials.last()
            || request.device != self.binding.device
            || request.key_id != self.binding.key_id
            || request.algorithm != self.binding.algorithm
            || wire.conversation_id != self.conversation_id()
            || wire.session_id != self.session_id()
            || wire.connection_id != self.connection_id()
            || wire
                .by_participant
                .as_deref()
                .is_some_and(|pid| pid != self.participant_id())
        {
            return Err(Error::forbidden());
        }
        Ok(active)
    }

    pub(in crate::peer_authority) fn control_grant(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let owner = current_owner(store, self)?;
        let active = self.control_source(meta, request)?;
        let generation = owner.memberships.connection_control(
            &meta.actor,
            ConnectionScope {
                tenant: &meta.tenant_id,
                conversation: self.conversation_id(),
                session: self.session_id(),
                participant: self.participant_id(),
                epoch: self.membership_epoch(),
                subjects: active.control_audience()?.recipients,
                epochs: if matches!(
                    intent(request)?.command,
                    Command::Advertise | Command::Subscribe | Command::Unsubscribe
                ) {
                    Some(active.control_audience()?.epochs)
                } else {
                    None
                },
            },
            match intent(request)? {
                wire if wire.command == Command::End => Access::End,
                wire if connect_protocol::native_gates::is_gate(&wire.payload) => Access::Gate,
                _ => Access::Roster,
            },
        )?;
        Ok((
            self.control_scopes()?,
            active.credentials.deadline(),
            Some(generation),
        ))
    }

    /// Resource names only. The live origin and caller are checked under
    /// these readers before a selection can resume.
    pub(in crate::peer_authority) fn control_scopes(&self) -> Result<Vec<AuthorityScope>> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        let mut scopes = active.scopes.to_vec();
        scopes.push(AuthorityScope::identity(
            &active.actor.identity_id,
            AuthorityMode::Read,
        )?);
        scopes.push(AuthorityScope::connection(
            self.connection_id(),
            AuthorityMode::Read,
        )?);
        scopes.push(AuthorityScope::record(&active.record, AuthorityMode::Read)?);
        Ok(scopes)
    }
}

impl Store {
    /// Only absence from both the scoped operation owner and the active
    /// registry permits the caller to consider a different connection owner.
    pub fn admit_session_control_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        retained: Option<&RuntimeOffer>,
    ) -> Result<Option<PeerAuthorityGuard>> {
        let wire = intent(request)?;
        let mode = PeerAdmissionMode::Read;
        if let Some(prior) = retained {
            return self
                .admit_peer_scoped(
                    request,
                    wait,
                    mode,
                    Some(runtime_replacement::Subject::Offer(prior)),
                )
                .map(Some);
        }
        let owner = self.require_runtime_owner()?;
        let Some(origin) = owner
            .session_offers
            .lookup(&wire.session_id, &wire.connection_id)?
        else {
            return Ok(None);
        };
        // The direct grant waits on the same shared lock as the scoped
        // admission, so the test-only observer of that wait belongs here too.
        #[cfg(feature = "test-support")]
        let observed_wait = self.peer_read_waits.wait(request, wait)?;
        #[cfg(feature = "test-support")]
        let wait = &observed_wait;
        if let Some(proof) = origin.direct_control(self, request, wait)? {
            return Ok(Some(proof));
        }
        self.admit_peer_scoped(
            request,
            wait,
            mode,
            Some(runtime_replacement::Subject::Control(&origin)),
        )
        .map(Some)
    }

    /// A changed-intent refusal is an application reply only after the
    /// physical sender and the original receipt have both been authenticated.
    pub fn admit_session_control_conflict(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        prior: &RuntimeOffer,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(runtime_replacement::Subject::ControlConflict(prior)),
        )
    }

    pub fn prepare_session_control(&self, proof: &PeerAuthorityGuard) -> Result<PreparedControl> {
        if proof.rejected_session_control() {
            return Err(Error::forbidden());
        }
        let wire = intent(&proof.request)?;
        let owner = self.require_runtime_owner()?;
        let origin = owner
            .session_offers
            .lookup(&wire.session_id, &wire.connection_id)?
            .ok_or_else(Error::forbidden)?;
        let active = origin.control_source(&proof.metadata, &proof.request)?;
        let digest = digest(wire)?;
        let command = match wire.command {
            Command::End => RuntimeConnectionCommand::End(digest),
            Command::Update if wire.local_update() || wire.codec_update() => {
                RuntimeConnectionCommand::Update(digest)
            }
            Command::Advertise => RuntimeConnectionCommand::Advertise(digest),
            Command::Subscribe => RuntimeConnectionCommand::Subscribe(digest),
            Command::Unsubscribe => RuntimeConnectionCommand::Unsubscribe(digest),
            _ => return Err(Error::forbidden()),
        };
        let control = PreparedControl {
            stream_revision: active.revision()?,
            conversation: active.view.session.conversation_k,
            tenant: proof.metadata.tenant_id.clone(),
            owner: active.actor.identity_id.clone(),
            keys: proof.metadata.durable_keys.ok_or_else(Error::forbidden)?,
            audience: active.control_audience()?.control(
                &owner,
                &wire.operation_id,
                digest,
                command,
                &origin,
                proof.membership.as_ref().ok_or_else(Error::forbidden)?,
            ),
            wire: wire.clone(),
            until: proof
                .expires_at()
                .min(active.credentials.deadline())
                .min(crate::now() + 30),
            origin,
        };
        control.check(self, proof)?;
        Ok(control)
    }
}

pub struct PreparedControl {
    origin: Arc<NativeMediaOrigin>,
    audience: Arc<OfferAudience>,
    wire: Intent,
    owner: String,
    tenant: String,
    conversation: i64,
    keys: (i64, i64),
    stream_revision: u64,
    until: i64,
}

impl PreparedControl {
    pub fn intent(&self) -> &Intent {
        &self.wire
    }
    pub fn origin(&self) -> &Arc<NativeMediaOrigin> {
        &self.origin
    }
    pub fn audience(&self) -> &Arc<OfferAudience> {
        &self.audience
    }
    pub fn owner(&self) -> &str {
        &self.owner
    }
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    pub fn conversation_key(&self) -> i64 {
        self.conversation
    }
    pub fn keys(&self) -> (i64, i64) {
        self.keys
    }
    pub fn expires_at(&self) -> i64 {
        self.until
    }
    pub fn stream_revision(&self) -> u64 {
        self.stream_revision
    }
    /// Whether this command may still act on a connection at `revision`. An
    /// end that names no revision asks for none. One that was let past an
    /// unsaved result keeps its place when that result is saved meanwhile.
    pub(super) fn rests_on(&self, active: &Active) -> Result<bool> {
        if active.revision()? == self.stream_revision {
            return Ok(true);
        }
        if self.wire.command != Command::End {
            return Ok(false);
        }
        let control = active.control.lock().map_err(|_| Error::storage())?;
        Ok(self.wire.expected_revision.is_none()
            || control
                .ending
                .as_ref()
                .is_some_and(|own| own.ptr_eq(&Arc::downgrade(&self.audience))))
    }
    pub fn revision_matches(&self) -> bool {
        self.wire
            .expected_revision
            .is_none_or(|rev| rev == self.stream_revision)
    }

    pub fn check(&self, store: &Store, proof: &PeerAuthorityGuard) -> Result<()> {
        if !matches!(&proof.offer_access, Some(OfferAccess::Fresh(origin))
            if Arc::ptr_eq(origin, &self.origin))
        {
            return Err(Error::forbidden());
        }
        self.verify(store, proof, self.origin.offer_record_id())
    }

    /// Reacquire only the existing in-flight selection's media fences.
    /// Replayed commands cannot use this as a new control admission.
    pub fn check_resumed(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
        original: &RuntimeOffer,
    ) -> Result<()> {
        if !matches!(self.wire.command, Command::Subscribe | Command::Unsubscribe)
            || original
                .audience
                .as_ref()
                .is_none_or(|held| !Arc::ptr_eq(held, &self.audience))
            || !self.audience.installed(&proof._owner, original)
            || original.durable_keys != self.keys
            || original.tenant != self.tenant
            || !matches!(&proof.offer_access,
                Some(OfferAccess::Receipt { audience: Some(held), .. })
                    if held.ptr_eq(&Arc::downgrade(&self.audience)))
            || self.origin.session_active().is_none_or(|active| {
                !active.control.lock().is_ok_and(|slot| {
                    slot.held
                        .as_ref()
                        .is_some_and(|held| held.ptr_eq(&Arc::downgrade(&self.audience)))
                })
            })
        {
            return Err(Error::forbidden());
        }
        original.require_control(&self.wire)?;
        self.verify(store, proof, &original.record)
    }

    fn verify(&self, store: &Store, proof: &PeerAuthorityGuard, record: &str) -> Result<()> {
        let origin = &self.origin;
        let owner = current_owner(store, origin)?;
        let active = origin.control_source(&proof.metadata, &proof.request)?;
        if !proof.current()
            || !Arc::ptr_eq(&owner, &proof._owner)
            || proof.membership.is_none()
            || proof.offer_record() != Some(record)
            || proof.native_member() != Some((origin.participant_id(), origin.membership_epoch()))
            || intent(&proof.request)? != &self.wire
            || self.until <= crate::now()
            || self.until > proof.expires_at()
            || !store.authority_covers(&proof._scopes, &active.scopes)
        {
            return Err(Error::forbidden());
        }
        // Somebody else's step took the revision this command was made for.
        // Its sender lost no right, and may ask again at the next one.
        if !self.rests_on(active)? {
            return Err(Error::new("conflict", "The stream revision has changed"));
        }
        Ok(())
    }
}
