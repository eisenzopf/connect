//! Sealed Session sender, with no legacy operation or mutable effect row.
use super::*;
use crate::session_signal::{Origin, Receipt, Recipient, Source as Signal};
use std::collections::BTreeMap;

impl Store {
    pub fn session_signal_record(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<OperationRecord>> {
        let wire = intent(proof)?;
        if wire.command != Command::Dtmf || !proof.current() {
            return Err(Error::forbidden());
        }
        let actor = &proof.metadata.actor;
        let tenant = &proof.metadata.tenant_id;
        let Some(receipt) = self
            .signals()?
            .find(tenant, &actor.identity_id, &wire.operation_id)?
        else {
            return Ok(None);
        };
        let c = self.connection()?;
        let issuer = self.signal_issuer(&c, proof, credential)?;
        let scopes = receipt.authorize(&c, &issuer.actor)?;
        drop(c);
        if !self.authority_covers(Store::peer_scopes(proof), &scopes) {
            return Err(Error::forbidden());
        }
        receipt.require_digest(&witness::signed(
            witness::writer(self)?.ids(),
            tenant,
            &actor.identity_id,
            wire,
        )?)?;
        let record = receipt.record()?;
        receipt.verify_return(self, &issuer.actor, Some(proof))?;
        Ok(Some(record))
    }

    /// This ephemeral handle grants no IO. Capture appends the accepted
    /// observation and exact audience together after the Core guard succeeds.
    pub fn prepare_session_signal(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeStreamLease> {
        let wire = intent(proof)?;
        if wire.command != Command::Dtmf || !proof.current() {
            return Err(Error::forbidden());
        }
        let view = self.project_native_stream_with_peer(credential, proof)?;
        if wire
            .expected_revision
            .is_some_and(|r| r != view.stream_revision)
        {
            return Err(conflict());
        }
        self.require_open_session_turn(&wire.session_id)?;
        let record = format!("opr_{}", uuid::Uuid::new_v4());
        let hash = witness::signed(
            witness::writer(self)?.ids(),
            &proof.metadata.tenant_id,
            &proof.metadata.actor.identity_id,
            wire,
        )?;
        Ok(NativeStreamLease {
            attempt: hash,
            effect: format!("sig_{record}"),
            record,
            runtime: self.runtime_epoch().into(),
            parent: view.parent_record_id,
            connection: wire.connection_id.clone(),
            core_connection: view.connection.runtime_connection_id,
            generation: view.connection.connection.generation,
            expected_revision: view.stream_revision,
            expires_at: proof.expires_at().min(crate::now() + 40),
            command: wire.command,
            requested_revision: wire.expected_revision,
            data_message: None,
            quality_interval_ms: None,
            gate_payload: None,
            capability_payload: None,
            ice_restart: None,
        })
    }

    pub(in crate::transitions::native_streams) fn signal_attempt(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        lease: &NativeStreamLease,
    ) -> Result<crate::NativeStreamProjection> {
        let wire = intent(proof)?;
        if !proof.current()
            || lease.command != Command::Dtmf
            || wire.command != Command::Dtmf
            || lease.expires_at <= crate::now()
            || lease.runtime != self.runtime_epoch()
            || lease.attempt
                != witness::signed(
                    witness::writer(self)?.ids(),
                    &proof.metadata.tenant_id,
                    &proof.metadata.actor.identity_id,
                    wire,
                )?
        {
            return Err(Error::forbidden());
        }
        let p = self.project_native_stream_with_peer(credential, proof)?;
        if lease.parent != p.parent_record_id
            || lease.expected_revision != p.stream_revision
            || lease.connection != wire.connection_id
            || lease.core_connection != p.connection.runtime_connection_id
            || lease.generation != p.connection.connection.generation
        {
            return Err(Error::forbidden());
        }
        Ok(p)
    }

    pub fn refuse_session_signal(
        &self,
        lease: &NativeStreamLease,
        origin: &NativeMediaOrigin,
        proof: &PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        self.validate_native_dtmf_source_with_peer(origin, proof, lease, Self::try_connection)?;
        let receipt = self.open_signal(lease, origin, proof, Origin::Refused, BTreeMap::new())?;
        let record = receipt.finished()?;
        receipt.verify_return(self, &proof.metadata.actor, Some(proof))?;
        Ok(record)
    }

    pub(super) fn open_signal(
        &self,
        lease: &NativeStreamLease,
        origin: &NativeMediaOrigin,
        proof: &PeerAuthorityGuard,
        observation: Origin,
        targets: BTreeMap<String, Recipient>,
    ) -> Result<Arc<Receipt>> {
        let wire = intent(proof)?;
        if !proof.current()
            || proof.metadata.durable_keys.is_none()
            || wire.command != Command::Dtmf
            || origin.offer_record_id() != lease.parent
            || wire.connection_id != origin.connection_id()
        {
            return Err(Error::forbidden());
        }
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let issuer = {
            let c = self.connection()?;
            self.signal_issuer(&c, proof, credential)?
        };
        self.require_open_session_turn(&wire.session_id)?;
        self.signals()?.admit(
            self,
            Signal {
                record: lease.record.clone(),
                operation: wire.operation_id.clone(),
                owner: issuer.actor.identity_id,
                binding: None,
                route_owner: None,
                tenant: issuer.tenant_id,
                conversation: wire.conversation_id.clone(),
                session: wire.session_id.clone(),
                connection: wire.connection_id.clone(),
                expected: wire.expected_revision,
                participant: origin.participant_id().into(),
                epoch: origin.membership_epoch(),
                parent: lease.parent.clone(),
                expires: lease.expires_at,
                observation,
                targets,
            },
            &lease.attempt,
        )
    }
}
