//! Bind each setup step to the same Session attachment. Core's private
//! connection generation and the public Session generation can differ.
use super::*;
use crate::session_runtime::durable_sink::AcceptedRef;
use connect_durable::movement_ledger::{Setup, Step};
use connect_protocol::{connection_control::OfferIntent, provisioning::EndpointTransport};
use sha2::{Digest, Sha256};

impl NativeMove {
    pub(crate) fn native_setup(&self) -> bool {
        matches!(
            self.endpoint.transport,
            EndpointTransport::Quic | EndpointTransport::Webtransport
        )
    }

    /// Capture once, from this plan's accepted receipt. Looking up the
    /// current receipt by public ID could give stale work a newer revision.
    pub(crate) fn bind_setup(&self, accepted: &AcceptedRef) -> Result<()> {
        if accepted.key.replacement_id().as_ref() != Some(&self.original)
            || accepted.key.operation != self.operation
            || accepted.record_id.is_empty()
            || accepted.accepted_revision == 0
        {
            return Err(Error::forbidden());
        }
        let (record, revision) = self
            .setup_admission
            .get_or_init(|| (accepted.record_id.clone(), accepted.accepted_revision));
        if record != &accepted.record_id || *revision != accepted.accepted_revision {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn setup_revision(&self, record: &str) -> Result<u64> {
        self.setup_admission
            .get()
            .filter(|(id, _)| id == record)
            .map(|(_, revision)| *revision)
            .ok_or_else(Error::forbidden)
    }

    pub(crate) fn setup_generation(&self) -> Result<u64> {
        let runtime = self.current()?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let candidate = connect_session_runtime::ConnectionId::new(self.candidate.as_str())
            .map_err(|_| Error::forbidden())?;
        owner
            .read(self.slot, |s| {
                if !matches!(
                    s.phase(&self.original),
                    Some(connect_session_runtime::MovePhase::Preparing)
                ) {
                    return None;
                }
                let target = s.attachment(&candidate)?;
                let permit = s.permit_of(&target.participant)?;
                (target.participant.as_str() == self.source.origin.participant_id()
                    && permit.epoch == self.source.origin.membership_epoch())
                .then_some(target.generation)
            })
            .ok()
            .flatten()
            .ok_or_else(Error::forbidden)
    }

    pub(crate) fn check_setup_generation(&self, expected: u64) -> Result<()> {
        if self.setup_generation()? != expected {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn setup_request(
        &self,
        step: Step,
        record: &str,
        generation: u64,
        signed: Option<(u64, &OfferIntent)>,
    ) -> Result<Setup> {
        // A consumed provisional target keeps its public name. The new
        // private incarnation remains bound by the digest and generation.
        let target = self.provisional.as_ref().map_or_else(
            || self.candidate.as_str(),
            |p| p.offer.origin().connection_id(),
        );
        let binding = signed.map(|(id, _)| id);
        let metadata = serde_json::to_vec(&(
            "connect/native-setup/v2",
            step,
            record,
            self.setup_revision(record)?,
            self.operation.as_str(),
            self.candidate.as_str(),
            target,
            generation,
            &self.endpoint.id,
            &self.endpoint.device,
            signed,
        ))
        .map_err(|_| Error::storage())?;
        Ok(Setup {
            step,
            target: target.to_owned(),
            generation,
            endpoint: self.endpoint.id.clone(),
            device: self.endpoint.device.clone(),
            binding,
            request: Sha256::digest(&metadata).into(),
        })
    }
}
