//! Shared operation authorization for signed and HTTP connection.offer
//! observations. An address from the durable worker is never itself a grant.
use super::*;
use crate::runtime_journal::offer::Acceptance;

/// The command selects the current permission and the form of replay.
/// A retry of End must carry the exact normalized original intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeConnectionCommand {
    Offer,
    End([u8; 32]),
    Update([u8; 32]),
    Subscribe([u8; 32]),
    Unsubscribe([u8; 32]),
    Reconcile([u8; 32]),
    Advertise([u8; 32]),
}

impl RuntimeConnectionCommand {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Offer => "connection.offer",
            Self::End(_) => "connection.end",
            Self::Update(_) => "connection.update",
            Self::Subscribe(_) => "stream.subscribe",
            Self::Unsubscribe(_) => "stream.unsubscribe",
            Self::Reconcile(_) => "stream.reconcile",
            Self::Advertise(_) => "capability.advertise",
        }
    }
}

#[derive(Clone)]
pub struct RuntimeOffer {
    /// A successful stored selection must come from the original generation.
    pub observed_generation: Option<u64>,
    pub command: RuntimeConnectionCommand,
    pub tenant: String,
    pub owner: String,
    pub durable_keys: (i64, i64),
    pub operation: String,
    pub record: String,
    pub conversation: String,
    pub session: String,
    pub source: String,
    pub participant: String,
    pub epoch: u64,
    pub accepted_revision: u64,
    pub audience: Option<Arc<OfferAudience>>,
}

impl RuntimeOffer {
    pub fn operation(&self, claim: &PeerOperationClaim) -> Result<&'static str> {
        id(&self.operation)?;
        if self.record.is_empty()
            || self.epoch == 0
            || self.accepted_revision == 0
            || claim
                .conversation_id
                .as_ref()
                .is_some_and(|id| id != &self.conversation)
            || claim
                .session_id
                .as_ref()
                .is_some_and(|id| id != &self.session)
            || claim
                .connection_id
                .as_ref()
                .is_some_and(|id| id != &self.source)
        {
            return Err(Error::forbidden());
        }
        match &claim.action {
            OperationAction::Get { operation_id } if operation_id == &self.operation => {
                Ok("operation.get")
            }
            OperationAction::Cancel {
                operation_id,
                target_operation_id,
                reason,
            } if target_operation_id == &self.operation
                && operation_id != target_operation_id
                && reason
                    .as_ref()
                    .is_none_or(|s| s.len() <= 512 && !s.chars().any(char::is_control)) =>
            {
                id(operation_id)?;
                Ok("operation.cancel")
            }
            _ => Err(Error::forbidden()),
        }
    }

    pub(super) fn scopes(&self, claim: &PeerOperationClaim) -> Result<Vec<AuthorityScope>> {
        if self.operation(claim)? != "operation.cancel" {
            return self.scopes_in(AuthorityMode::Read);
        }
        if self.audience.is_some() && matches!(self.command, RuntimeConnectionCommand::Reconcile(_))
        {
            // The pending signed request already protects the issuing identity,
            // conversation and physical origin. Cancellation writes only its
            // own child record. Requiring an exclusive conversation here
            // would wait on the very exchange the caller wants to withdraw.
            return Ok(vec![
                AuthorityScope::identity(&self.owner, AuthorityMode::Read)?,
                AuthorityScope::conversation(&self.conversation, AuthorityMode::Read)?,
                AuthorityScope::connection(&self.source, AuthorityMode::Read)?,
                AuthorityScope::record(&self.record, AuthorityMode::Write)?,
            ]);
        }
        self.scopes_in(AuthorityMode::Write)
    }

    pub(super) fn scopes_in(&self, mode: AuthorityMode) -> Result<Vec<AuthorityScope>> {
        Ok(vec![
            AuthorityScope::identity(&self.owner, mode)?,
            AuthorityScope::conversation(&self.conversation, mode)?,
            AuthorityScope::record(&self.record, mode)?,
            AuthorityScope::connection(&self.source, AuthorityMode::Read)?,
        ])
    }

    pub(super) fn control_scopes(&self) -> Result<Vec<AuthorityScope>> {
        let mut scopes = self.scopes_in(AuthorityMode::Read)?;
        if matches!(
            self.command,
            RuntimeConnectionCommand::Subscribe(_) | RuntimeConnectionCommand::Unsubscribe(_)
        ) {
            if let Some(origin) = self
                .audience
                .as_deref()
                .and_then(OfferAudience::control_origin)
            {
                if let Ok(active) = origin.control_scopes() {
                    scopes.extend(active);
                }
            }
        }
        Ok(scopes)
    }

    pub(super) fn check(
        &self,
        store: &Store,
        c: AudienceRead<'_>,
        meta: &CredentialMetadata,
        claim: &PeerOperationClaim,
    ) -> Result<Option<Generation>> {
        meta.actor.require(self.operation(claim)?)?;
        self.access(
            store,
            c,
            meta,
            None,
            matches!(claim.action, OperationAction::Get { .. }),
        )
    }

    fn current(
        &self,
        store: &Store,
        c: AudienceRead<'_>,
        meta: &CredentialMetadata,
        wire: Option<&connect_protocol::native_streams::Intent>,
    ) -> Result<Option<Generation>> {
        self.access(store, c, meta, wire, false)
    }

    fn access(
        &self,
        store: &Store,
        c: AudienceRead<'_>,
        meta: &CredentialMetadata,
        wire: Option<&connect_protocol::native_streams::Intent>,
        status: bool,
    ) -> Result<Option<Generation>> {
        let actor = &meta.actor;
        if actor.identity_id != self.owner
            || meta.tenant_id != self.tenant
            || meta.durable_keys != Some(self.durable_keys)
        {
            return Err(Error::forbidden());
        }
        if let Some(audience) = &self.audience {
            actor.require(crate::runtime_journal::offer::permission(
                self.command.name(),
            ))?;
            let installation = store.require_runtime_owner()?;
            if !audience.installed(&installation, self) {
                return Err(Error::forbidden());
            }
            let generation =
                installation
                    .memberships
                    .offer(actor, self, audience.recipients(), status)?;
            if let Some(wire) = wire {
                self.require_control(wire)?;
            }
            return Ok(Some(generation));
        }
        let reference = Acceptance {
            command: self.command.name(),
            conversation: &self.conversation,
            session: &self.session,
            connection: Some(&self.source),
            operation: &self.operation,
            record: &self.record,
            participant: &self.participant,
            epoch: self.epoch,
            accepted_revision: self.accepted_revision,
        };
        if !c.read(|db| reference.permits(db, actor, Some(self), wire))? {
            return Err(Error::forbidden());
        }
        Ok(None)
    }

    /// Only an authorized conflict may reach the peer. Changed verbs need
    /// both the original receipt audience and the requested live control.
    pub(super) fn conflict(
        &self,
        store: &Store,
        c: AudienceRead<'_>,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let PeerCommand::NativeStream(intent) = &request.command else {
            return Err(Error::forbidden());
        };
        if self.command.name() != intent.command.name() {
            if matches!(self.command, RuntimeConnectionCommand::Reconcile(_))
                || intent.operation_id != self.operation
                || intent.conversation_id != self.conversation
                || intent.session_id != self.session
                || intent.connection_id != self.source
            {
                return Err(Error::forbidden());
            }
            // The audience of an offer was made before its connection was
            // published, so it names no origin. The exact published owner of
            // this connection is compared below all the same.
            let offered = self.command == RuntimeConnectionCommand::Offer;
            // A settled operation may no longer have a registered worker.
            // Its acceptance still has to pass the usual audience checks.
            let generation = self.current(store, c, meta, None)?;
            let origin = store
                .require_runtime_owner()?
                .session_offers
                .lookup(&self.session, &self.source)?
                .ok_or_else(Error::forbidden)?;
            if origin.participant_id() != self.participant
                || origin.membership_epoch() != self.epoch
                || self
                    .observed_generation
                    .is_some_and(|g| g != origin.generation())
                || !offered
                    && self.audience.as_ref().is_some_and(|a| {
                        a.control_origin().is_none_or(|o| !Arc::ptr_eq(&o, &origin))
                    })
            {
                return Err(Error::forbidden());
            }
            let (needed, until, live) = origin.control_grant(store, meta, request)?;
            if !live.as_ref().is_some_and(Generation::current) {
                return Err(Error::forbidden());
            }
            let mut scopes = self.scopes_in(AuthorityMode::Read)?;
            // The refusal of a control under an offer's name rests on the
            // offer's own receipt: nothing of the connection is changed or told.
            if !offered {
                scopes.extend(needed);
            }
            return Ok((
                scopes,
                until.min(meta.actor.expires_at),
                generation.or(live),
            ));
        }
        if !matches!(self.current(store, c, meta, Some(intent)), Err(e) if e.code == "conflict") {
            return Err(Error::forbidden());
        }
        // A live observation must keep the exact in-memory generation. Cold
        // comparisons already checked the sealed acceptance in this snapshot.
        let generation = if self.audience.is_some() {
            self.current(store, c, meta, None)?
        } else {
            None
        };
        Ok((
            self.scopes_in(AuthorityMode::Read)?,
            meta.actor.expires_at,
            generation,
        ))
    }

    pub(super) fn peer(
        &self,
        store: &Store,
        c: AudienceRead<'_>,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        if let PeerCommand::NativeStream(intent) = &request.command {
            if self.command == RuntimeConnectionCommand::Offer {
                return Err(Error::forbidden());
            }
            let generation = self.current(store, c, meta, Some(intent))?;
            let mut scopes = self.scopes_in(AuthorityMode::Read)?;
            // A separate resource activation can only resume a live
            // selection. Retained metadata stays readable after release.
            if matches!(
                self.command,
                RuntimeConnectionCommand::Subscribe(_) | RuntimeConnectionCommand::Unsubscribe(_)
            ) {
                if let Some(origin) = self
                    .audience
                    .as_deref()
                    .and_then(OfferAudience::control_origin)
                {
                    if let Ok((needed, _, _)) = origin.control_grant(store, meta, request) {
                        scopes.extend(needed);
                    }
                }
            }
            return Ok((scopes, meta.actor.expires_at, generation));
        }
        let PeerCommand::Operation(claim) = &request.command else {
            return Err(Error::forbidden());
        };
        let generation = self.check(store, c, meta, claim)?;
        Ok((self.scopes(claim)?, meta.actor.expires_at, generation))
    }
}

impl Store {
    pub fn admit_runtime_offer_operation(
        &self,
        credential: &str,
        expires_at: i64,
        claim: &PeerOperationClaim,
        offer: &RuntimeOffer,
        wait: &AuthorityWait,
    ) -> Result<RuntimeOperationGuard> {
        self.authorize_operation_scope(
            credential,
            expires_at,
            wait,
            GuardScope {
                record: &offer.record,
                kind: RecordKind::Offer,
                resources: offer.scopes(claim)?,
            },
            |c, meta| offer.check(self, c, meta, claim),
        )
    }

    pub fn admit_runtime_offer_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        offer: &RuntimeOffer,
    ) -> Result<PeerAuthorityGuard> {
        let PeerCommand::Operation(_) = &request.command else {
            return Err(Error::forbidden());
        };
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(Subject::Offer(offer)),
        )
    }
}
