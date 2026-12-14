//! A physical codec child has two independent principals. The Session
//! manager owns the policy. The enrolled offer owns the device signal,
//! selected sources, revision and physical adapter response.
use super::*;
use crate::{NativeSessionCodecRead, RuntimeCredentialWitness, RuntimeSessionAdmission};
use connect_protocol::session_control::Action;

pub struct RuntimeCodecTarget {
    origin: Arc<NativeMediaOrigin>,
    preferences: Vec<String>,
    expires_at: i64,
    manager: RuntimeCredentialWitness,
    policy: Generation,
    operation: String,
}

impl RuntimeCodecTarget {
    pub fn origin(&self) -> &Arc<NativeMediaOrigin> {
        &self.origin
    }
    pub fn operation(&self) -> &str {
        &self.operation
    }
    pub fn preferences(&self) -> &[String] {
        &self.preferences
    }
    pub fn current(&self) -> bool {
        self.manager.current()
            && self.policy.current()
            && crate::now() < self.expires_at
            && self.origin.session_offer_live() == Some(true)
    }
}

impl Store {
    pub fn runtime_codec_targets(
        &self,
        admission: &RuntimeSessionAdmission,
    ) -> Result<Vec<RuntimeCodecTarget>> {
        let (request, actor, witness) = admission.codec_issuer()?;
        if !witness.current_in(self) {
            return Err(Error::forbidden());
        }
        let Action::Renegotiate { codec_preferences } = &request.action else {
            return Err(Error::forbidden());
        };
        let owner = self.require_runtime_owner()?;
        let policy = owner.memberships.codec_generation(actor, request)?;
        let origins = self.session_origins(&request.conversation_id, &request.session_id)?;
        let expires_at = admission
            .expires_at
            .min(witness.deadline())
            .min(crate::now() + 30);
        let (batch, _) =
            crate::transitions::digest(&serde_json::json!([actor.identity_id, request]))?;
        let mut jobs = Vec::new();
        for origin in origins {
            let active = origin.session_active().ok_or_else(Error::forbidden)?;
            if !matches!(
                active.view.endpoint_transport,
                EndpointTransport::Quic | EndpointTransport::Webtransport
            ) || active.phase.load(Ordering::Acquire) != READY
            {
                continue;
            }
            if !actor.permits_recipient(&active.actor.identity_id) {
                return Err(Error::forbidden());
            }
            let (child, _) = crate::transitions::digest(&serde_json::json!([
                batch,
                origin.connection_id(),
                origin.generation(),
                origin.offer_record_id()
            ]))?;
            jobs.push(RuntimeCodecTarget {
                preferences: codec_preferences.clone(),
                expires_at,
                operation: format!("scodec_child_{child}"),
                origin,
                policy: policy.clone(),
                manager: witness.clone(),
            });
        }
        Ok(jobs)
    }

    pub fn read_runtime_codec(&self, job: &RuntimeCodecTarget) -> Result<NativeSessionCodecRead> {
        if !job.current() || !job.manager.current_in(self) {
            return Err(Error::forbidden());
        }
        let origin = &job.origin;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        let owner = current_owner(self, origin)?;
        let mut scopes = active.scopes.to_vec();
        scopes.extend([
            AuthorityScope::identity(&active.actor.identity_id, AuthorityMode::Read)?,
            AuthorityScope::connection(origin.connection_id(), AuthorityMode::Read)?,
            AuthorityScope::record(&active.record, AuthorityMode::Read)?,
        ]);
        let guard = self.try_acquire_authority(&AuthorityScope::merged(&scopes)?)?;
        let media = self.session_media_read(origin, None, Some(&guard))?;
        let (metadata, signing_key) = origin.current_selector_signer(self)?;
        metadata.actor.require("connection.offer")?;
        let audience = active.control_audience()?;
        if !audience.matches_principal(&metadata)
            || metadata.actor.credential_id != active.actor.credential_id
            || signing_key.public_key != origin.public_key
            || !owner
                .session_offers
                .lookup(origin.session_id(), origin.connection_id())?
                .is_some_and(|live| Arc::ptr_eq(&live, origin))
        {
            return Err(Error::forbidden());
        }
        owner.memberships.connection(
            &metadata.actor,
            ConnectionScope {
                tenant: &metadata.tenant_id,
                conversation: origin.conversation_id(),
                session: origin.session_id(),
                participant: origin.participant_id(),
                epoch: origin.membership_epoch(),
                subjects: audience.recipients,
                epochs: Some(audience.epochs),
            },
        )?;
        let media = self.seal_session_selection(origin, None, media)?;
        let read = NativeSessionCodecRead {
            policy_generation: job.policy.clone(),
            manager: job.manager.clone(),
            origin: origin.as_ref().clone(),
            operation: job.operation.clone(),
            preferences: job.preferences.clone(),
            key: origin.binding.key_id.clone(),
            revision: active.revision()?,
            expires_at: job
                .expires_at
                .min(media.expires_at)
                .min(metadata.actor.expires_at)
                .min(signing_key.expires_at),
            metadata,
            signing_key,
            peer_device: origin.binding.device.clone(),
            media,
        };
        read.require(self)?;
        Ok(read)
    }

    pub fn prepare_runtime_codec(
        &self,
        job: &RuntimeCodecTarget,
        source: &NativeSessionCodecRead,
    ) -> Result<(PreparedControl, ControlSlot)> {
        source.require(self)?;
        let origin = &job.origin;
        let owner = current_owner(self, origin)?;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        if !source
            .origin
            .session_active()
            .is_some_and(|s| Arc::ptr_eq(s, active))
            || !job.current()
            || source.operation != job.operation
            || !source.policy_generation.same(&job.policy)
        {
            return Err(Error::forbidden());
        }
        let wire = Intent {
            operation_id: job.operation.clone(),
            conversation_id: origin.conversation_id().into(),
            session_id: origin.session_id().into(),
            connection_id: origin.connection_id().into(),
            expected_revision: Some(source.stream_revision()),
            by_participant: None,
            command: Command::Update,
            payload: serde_json::json!({"action":"codec-renegotiate","codec_preferences":job.preferences()}),
        };
        wire.validate()?;
        let digest = digest(&wire)?;
        let audience = active.control_audience()?;
        let prepared = PreparedControl {
            owner: active.actor.identity_id.clone(),
            tenant: source.credential_metadata().tenant_id.clone(),
            conversation: active.view.session.conversation_k,
            keys: audience.keys,
            stream_revision: source.revision,
            until: source.expires_at,
            origin: origin.clone(),
            audience: audience.control(
                &owner,
                &job.operation,
                digest,
                RuntimeConnectionCommand::Update(digest),
                origin,
            ),
            wire,
        };
        let slot = prepared.reserve_current(None)?;
        prepared.check_runtime_codec(self, source)?;
        Ok((prepared, slot))
    }
}

impl PreparedControl {
    pub fn check_runtime_codec(
        &self,
        store: &Store,
        source: &NativeSessionCodecRead,
    ) -> Result<()> {
        source.require(store)?;
        if !self.wire.codec_update()
            || !self
                .origin
                .session_active()
                .zip(source.origin.session_active())
                .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
            || !self.revision_matches()
            || self.wire.operation_id != source.operation
            || source.revision != self.stream_revision
            || source.expires_at < self.until
            || self.wire.payload["codec_preferences"] != serde_json::json!(source.preferences)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
