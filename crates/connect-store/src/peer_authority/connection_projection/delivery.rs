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
            endpoint: offer.view.connection.endpoint_id.clone(),
            device: offer.view.device_id.clone(),
            conversation: offer.view.session.conversation_k,
            expected_revision: offer.intent.expected_revision,
            digest: connect_durable::offer_audience_digest(&request, &offer.recipients),
        }))
    }
}

impl OfferAudience {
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
        const MAX: u64 = 9_007_199_254_740_991;
        let delivery = self.check(record)?;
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
            (Status::Cancelled | Status::Failed(_) | Status::Expired, None) => {
                ("retired", 2, 1, None)
            }
            (Status::Unknown, None) => return Ok(Vec::new()),
            (
                Status::Succeeded | Status::Unknown,
                Some((generation @ 2..=MAX, revision @ 2..=MAX)),
            ) => ("retired", generation, revision, None),
            _ => return Err(Error::forbidden()),
        };
        let fact = ConnectionState {
            connection_id: self.connection.clone(),
            session_id: self.session.clone(),
            participant_id: self.participant.clone(),
            membership_epoch: self.epoch,
            endpoint_id: delivery.endpoint.clone(),
            device_id: delivery.device.clone(),
            generation,
            revision,
            stream_revision,
            state: state.into(),
            replaces: None,
        };
        let mut data = json!({
            "source_kind":"session", "source_id":self.session, "session_id":self.session,
            "connection_id":self.connection, "participant_id":self.participant,
            "identity_id":self.owner, "connection":fact
        });
        let public = data.to_string();
        data["operation_id"] = json!(self.operation);
        let owner = data.to_string();
        let provenance =
            json!({"kind":"connect-native-runtime", "correlation_id":self.connection}).to_string();
        let record_id = ids.encode(record.op);
        let kind = format!("connection_{state}");
        let mut rows = Vec::with_capacity(self.recipients.len());
        for (position, (recipient, address)) in self
            .recipients
            .iter()
            .zip(delivery.memberships.iter())
            .enumerate()
        {
            let payload = if recipient == &self.owner {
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
                    recipient.clone(),
                    self.conversation.clone(),
                    kind.clone(),
                    payload.clone(),
                    revision,
                    Some(address.clone()),
                )
                .connection(provenance.clone()),
            );
        }
        Ok(rows)
    }
}
