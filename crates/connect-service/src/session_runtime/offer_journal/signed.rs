//! Capture only checked fields from the signed preparation. In particular,
//! a Session guest owns their own offer. A Session initiator does not gain
//! access to the guest's operation by starting the Session.
use super::{durable, Admission};
use connect_protocol::{Error, Result};
use connect_store::PreparedOffer;

impl Admission {
    pub(crate) fn from_signed(prepared: &PreparedOffer, until: i64) -> Result<Self> {
        let wire = prepared.intent();
        let view = prepared.view();
        let session = &view.session;
        let actor = &session.actor;
        let (tenant, principal) = prepared.keys().ok_or_else(Error::forbidden)?;
        if tenant <= 0
            || principal <= 0
            || session.conversation_k <= 0
            || view.private_consultation.is_some()
            || view.handoff_preparation
            || wire.offer.get("replacement_preparation").is_some()
            || view.connection.participant_id != actor.participant_id
            || view.connection.membership_epoch != actor.membership_epoch
            || view.connection.connection_id != wire.connection_id
            || view.connection.session_id != wire.session_id
            || view.connection.conversation_id != wire.conversation_id
            || until > prepared.expires_at()
        {
            return Err(Error::forbidden());
        }
        let audience = prepared.audience()?;
        let digest = audience.request_digest();
        Ok(Self {
            owner: durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal),
            identity: actor.identity_id.clone(),
            operation: wire.operation_id.clone(),
            digest,
            ready: Some(super::ready::Scope::capture(view)?),
            parent: None,
            source: durable::OperationSource {
                conversation_id: wire.conversation_id.clone(),
                session_id: wire.session_id.clone(),
                connection_id: Some(wire.connection_id.clone()),
                expected_revision: wire.expected_revision,
                authority: Some(durable::OperationAuthority::Offer(
                    durable::OfferAuthority {
                        actor_participant_id: actor.participant_id.clone(),
                        actor_epoch: actor.membership_epoch,
                        initiator_identity: actor.identity_id.clone(),
                    },
                )),
            },
            subjects: prepared.recipients().to_vec(),
            audience: Some(audience),
            conversation: session.conversation_k,
            until: until.checked_mul(1000).ok_or_else(Error::forbidden)?,
        })
    }

    pub(crate) fn matches_lease(&self, lease: &connect_store::NativeOfferLease) -> bool {
        self.source.connection_id.as_deref() == Some(lease.connection_id())
            && self.operation == lease.operation_id()
            && lease
                .acceptance()
                .is_some_and(|(hash, _)| hash == hex::encode(self.digest))
            && lease.expires_at().checked_mul(1000) == Some(self.until)
    }

    pub(crate) fn original(&self) -> Result<connect_session_runtime::OriginalId> {
        crate::session_runtime::durable_sink::offer_id(
            self.owner.tenant().get(),
            self.owner.get(),
            &self.operation,
        )
        .ok_or_else(Error::forbidden)
    }

    pub(crate) fn scoped_digest(&self) -> String {
        hex::encode(super::audience_digest(&self.digest, &self.subjects))
    }

    /// A normalized wire digest alone does not include the actor epoch or
    /// conversation address. Validate every immutable field on a cold replay.
    pub(crate) fn matches_record(&self, row: &durable::OperationRecord) -> bool {
        self.command().is_ok_and(|command| row.command == command)
            && row.owner == self.owner
            && row.operation_id == self.operation.as_bytes()
            && row.source.as_deref() == Some(&self.source)
            && row.journal == Some(self.conversation)
            && self
                .record_digest()
                .is_ok_and(|digest| row.digest == digest)
    }
}
