//! A terminal Connection observation belongs to the issuer's original
//! public offer. A later participant may never inherit an old delivery.
use super::{OfferAudience, PreparedOffer, PreparedSource};
use crate::RuntimeJournalEntry;
use connect_durable::{Command, IdCodec, OperationRecord, Status};
use connect_protocol::{events::ConnectionState, Error, Result};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(super) struct Delivery {
    pub(super) memberships: Arc<[(String, u64)]>,
    once_public: Arc<[(String, u64)]>,
    generation: crate::runtime_membership::Generation,
    credentials: crate::RuntimeCredentialWitness,
    controller: Option<crate::RuntimeCredentialWitness>,
    verified: std::sync::Weak<crate::VerifiedEndpoint>,
    reconnect_deadline: Option<i64>,
    endpoint: String,
    device: String,
    conversation: i64,
    expected_revision: Option<u64>,
    digest: [u8; 32],
}

impl Delivery {
    pub(super) fn capture(offer: &PreparedOffer, request: [u8; 32]) -> Result<Option<Self>> {
        let PreparedSource::Session(plan) = &offer.preparation else {
            return Ok(None);
        };
        if offer.recipients.len() != plan.memberships.len() {
            return Err(Error::forbidden());
        }
        Ok(Some(Self {
            memberships: plan.memberships.clone(),
            once_public: plan.once_public.clone(),
            generation: plan.generation.clone(),
            credentials: plan.credentials.clone(),
            controller: plan.controller.clone(),
            verified: Arc::downgrade(&plan.endpoint),
            reconnect_deadline: plan.reconnect_deadline,
            endpoint: offer.view.connection.endpoint_id.clone(),
            device: offer.view.device_id.clone(),
            conversation: offer.view.session.conversation_k,
            expected_revision: offer.intent.expected_revision,
            digest: connect_durable::offer_audience_digest(&request, &offer.recipients),
        }))
    }
}

impl OfferAudience {
    /// Negative fences for the original admission and its one device issue.
    /// Never consult a later directory or acquire a media lock inside COMMIT.
    /// A result or retirement records facts and must survive withdrawal.
    pub fn issuance_current(&self) -> bool {
        if let Some(admission) = &self.delivery {
            return admission.generation.current()
                && admission.credentials.current()
                && admission
                    .controller
                    .as_ref()
                    .is_none_or(crate::RuntimeCredentialWitness::current)
                && admission.verified.upgrade().is_some_and(|e| !e.withdrawn())
                && !admission
                    .reconnect_deadline
                    .is_some_and(crate::session_reconnect::expired);
        }
        self.control_generation
            .as_ref()
            .is_some_and(|g| g.current())
            && self
                .control_origin()
                .is_some_and(|origin| origin.session_offer_live() == Some(true))
    }

    /// Resolve only the already captured addresses. The signed admission
    /// still owns its fences. Never discover an audience at settlement.
    pub fn journal_recipients(&self) -> Result<Vec<connect_durable::device_ledger::Recipient>> {
        use connect_durable::{device_ledger::Recipient, PrincipalKey, TenantKey};
        let owner = self.installation.upgrade().ok_or_else(Error::forbidden)?;
        let delivery = self.delivery.as_ref().ok_or_else(Error::forbidden)?;
        let directory = owner
            .session_directories
            .live(&self.conversation)?
            .ok_or_else(Error::forbidden)?;
        if !owner.current()
            || directory.tenant_k != self.keys.0
            || directory.conversation_k != delivery.conversation
            || directory.closed
            || delivery.memberships.len() != self.recipients.len()
        {
            return Err(Error::forbidden());
        }
        let mut recipients = Vec::with_capacity(self.recipients.len());
        for (identity, (participant, epoch)) in
            self.recipients.iter().zip(delivery.memberships.iter())
        {
            let member = directory.resolve(identity)?;
            if !member.member.active
                || member.member.identity_id != *identity
                || member.member.participant_id != *participant
                || member.member.membership_epoch != *epoch
                || (identity == &self.owner
                    && (member.principal_k != self.keys.1
                        || participant != &self.participant
                        || *epoch != self.epoch))
            {
                return Err(Error::forbidden());
            }
            recipients.push(Recipient {
                identity: identity.clone(),
                principal: PrincipalKey::new(
                    TenantKey::new(directory.tenant_k),
                    member.principal_k,
                ),
                participant: participant.clone(),
                epoch: *epoch,
            });
        }
        if !directory.current() {
            return Err(Error::forbidden());
        }
        Ok(recipients)
    }

    pub(crate) fn addressed_to(&self, member: &connect_protocol::membership::MemberView) -> bool {
        member.active
            && self.conversation == member.conversation_id
            && self
                .recipients
                .binary_search(&member.identity_id)
                .ok()
                .and_then(|i| self.delivery.as_ref()?.memberships.get(i))
                .is_some_and(|(id, epoch)| {
                    id == &member.participant_id && *epoch == member.membership_epoch
                })
    }

    /// The same rule once a handoff made this private leg public: only those
    /// whom an ordinary offer would have addressed when this one was made.
    /// Whoever joined later sees neither.
    pub(crate) fn addressed_once_public(
        &self,
        member: &connect_protocol::membership::MemberView,
    ) -> bool {
        member.active
            && self.conversation == member.conversation_id
            && self.delivery.as_ref().is_some_and(|delivery| {
                delivery.once_public.iter().any(|(id, epoch)| {
                    id == &member.participant_id && *epoch == member.membership_epoch
                })
            })
    }

    fn check<'a>(&'a self, record: &OperationRecord) -> Result<&'a Delivery> {
        let delivery = self.delivery.as_ref().ok_or_else(Error::forbidden)?;
        let source = record.source.as_deref().ok_or_else(Error::forbidden)?;
        let actor = source.offer().ok_or_else(Error::forbidden)?;
        if record.command != Command::ConnectionOffer
            || record.operation_id != self.operation.as_bytes()
            || (record.tenant().get(), record.owner.get()) != self.keys
            || record.digest != delivery.digest
            || record.journal != Some(delivery.conversation)
            || source.conversation_id != self.conversation
            || source.session_id != self.session
            || source.connection_id.as_ref() != Some(&self.connection)
            || source.expected_revision != delivery.expected_revision
            || actor.initiator_identity != self.owner
            || actor.actor_participant_id != self.participant
            || actor.actor_epoch != self.epoch
            || record.revision <= record.accepted_revision
        {
            return Err(Error::forbidden());
        }
        Ok(delivery)
    }

    /// At settlement `retired` is absent. A subsequent observed release of
    /// a ready or uncertain lifetime carries its actual generation and revision.
    pub fn connection_events(
        &self,
        ids: &IdCodec,
        record: &OperationRecord,
        retired: Option<(u64, u64)>,
    ) -> Result<Vec<RuntimeJournalEntry>> {
        let delivery = self.check(record)?;
        render(
            ids,
            record,
            retired,
            &delivery.endpoint,
            &delivery.device,
            self.recipients
                .iter()
                .zip(delivery.memberships.iter())
                .map(|(name, (participant, epoch))| (name.as_str(), participant.as_str(), *epoch)),
        )
    }

    /// Only a lost registration in the prior writer's verified journal
    /// can supply this address set. Never resolve a successor membership.
    pub fn recovered_connection_events(
        ids: &IdCodec,
        prior: &connect_durable::device_ledger::PriorLifetime,
    ) -> Result<Vec<RuntimeJournalEntry>> {
        let (endpoint, device) = prior.endpoint_and_device();
        render(
            ids,
            prior.record(),
            Some(prior.release()),
            endpoint,
            device,
            prior.recipients(),
        )
    }
}

fn render<'a>(
    ids: &IdCodec,
    record: &OperationRecord,
    retired: Option<(u64, u64)>,
    endpoint: &str,
    device: &str,
    recipients: impl ExactSizeIterator<Item = (&'a str, &'a str, u64)>,
) -> Result<Vec<RuntimeJournalEntry>> {
    const MAX: u64 = 9_007_199_254_740_991;
    let source = record.source.as_deref().ok_or_else(Error::forbidden)?;
    let actor = source.offer().ok_or_else(Error::forbidden)?;
    let connection = source
        .connection_id
        .as_deref()
        .ok_or_else(Error::forbidden)?;
    let operation = std::str::from_utf8(&record.operation_id).map_err(|_| Error::storage())?;
    let status = record.status().map_err(|_| Error::storage())?;
    let (state, generation, revision, stream_revision) = match (status, retired) {
        (Status::Succeeded, None) => {
            let body: serde_json::Value =
                serde_json::from_slice(record.outcome.as_deref().ok_or_else(Error::storage)?)
                    .map_err(|_| Error::storage())?;
            let revision = body["stream_revision"]
                .as_u64()
                .filter(|v| (1..=MAX).contains(v))
                .ok_or_else(Error::storage)?;
            ("ready", 1, 1, Some(revision))
        }
        (Status::Cancelled | Status::Failed(_) | Status::Expired, None) => ("retired", 2, 1, None),
        (Status::Unknown, None) => return Ok(Vec::new()),
        (Status::Succeeded | Status::Unknown, Some((generation @ 2..=MAX, revision @ 2..=MAX))) => {
            ("retired", generation, revision, None)
        }
        _ => return Err(Error::forbidden()),
    };
    let fact = ConnectionState {
        connection_id: connection.to_owned(),
        session_id: source.session_id.clone(),
        participant_id: actor.actor_participant_id.clone(),
        membership_epoch: actor.actor_epoch,
        endpoint_id: endpoint.to_owned(),
        device_id: device.to_owned(),
        generation,
        revision,
        stream_revision,
        state: state.into(),
        replaces: None,
    };
    let mut data = json!({
        "source_kind":"session", "source_id":source.session_id, "session_id":source.session_id,
        "connection_id":connection, "participant_id":actor.actor_participant_id,
        "identity_id":actor.initiator_identity, "connection":fact
    });
    let public = data.to_string();
    data["operation_id"] = json!(operation);
    let owner = data.to_string();
    let provenance =
        json!({"kind":"connect-native-runtime", "correlation_id":connection}).to_string();
    let record_id = ids.encode(record.op);
    let kind = format!("connection_{state}");
    let mut rows = Vec::with_capacity(recipients.len());
    for (position, (recipient, participant, epoch)) in recipients.enumerate() {
        let payload = if recipient == actor.initiator_identity {
            &owner
        } else {
            &public
        };
        // Recipients must not learn the issuer's private record ID or
        // their position in the original audience from the event ID.
        let digest = Sha256::new()
            .chain_update(b"connect:offer:delivery:v1\0")
            .chain_update(record_id.as_bytes())
            .chain_update(state.as_bytes())
            .chain_update((position as u64).to_be_bytes())
            .finalize();
        let id = format!("evt_{}", hex::encode(&digest[..16]));
        rows.push(
            RuntimeJournalEntry::operation(
                id,
                recipient.to_owned(),
                source.conversation_id.clone(),
                kind.clone(),
                payload.clone(),
                revision,
                Some((participant.to_owned(), epoch)),
            )
            .connection(provenance.clone()),
        );
    }
    Ok(rows)
}
