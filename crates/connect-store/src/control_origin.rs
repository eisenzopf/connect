//! Immutable facts of the physical parent named by a control. These fields
//! are for receipt correlation only. They confer no permission to act.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlOrigin {
    pub record_id: String,
    pub connection_id: String,
    pub generation: u64,
    pub revision: u64,
    pub endpoint_id: String,
    pub device_id: String,
    pub predecessor: Option<String>,
    pub participant_id: String,
    pub membership_epoch: u64,
}

use connect_protocol::{transitions::id, Error, Result};
use sha2::{Digest, Sha256};

impl ControlOrigin {
    pub fn validate(&self) -> Result<()> {
        const MAX: u64 = 9_007_199_254_740_991;
        for name in [
            &self.record_id,
            &self.connection_id,
            &self.endpoint_id,
            &self.device_id,
            &self.participant_id,
        ] {
            id(name)?;
        }
        if !(1..=MAX).contains(&self.membership_epoch) || self.generation > MAX {
            return Err(Error::forbidden());
        }
        match &self.predecessor {
            None if self.generation == 1 && self.revision == 1 => Ok(()),
            Some(old)
                if old != &self.connection_id && self.generation > 1 && self.revision == 2 =>
            {
                id(old)
            }
            _ => Err(Error::forbidden()),
        }
    }
}

/// Stored only on the immutable owner acceptance. The durable operation
/// holds the digest of the typed fields and the complete original audience.
/// Historical status needs no connection lookup or additional table.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlBinding {
    pub origin: ControlOrigin,
    request_digest: String,
    // Only the original owner's acceptance carries this exact server plan.
    // Journal projections expose the operation reference, never this payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconciliation: Option<Box<connect_protocol::native_streams::Intent>>,
}

impl ControlBinding {
    pub fn matches_request(&self, digest: &[u8; 32]) -> bool {
        self.request().is_ok_and(|original| original == *digest)
    }
    pub fn new(origin: ControlOrigin, digest: [u8; 32]) -> Result<Self> {
        origin.validate()?;
        Ok(Self {
            origin,
            request_digest: hex::encode(digest),
            reconciliation: None,
        })
    }

    pub(crate) fn bind_reconciliation(
        &mut self,
        intent: &connect_protocol::native_streams::Intent,
    ) -> Result<()> {
        self.validate_reconciliation(intent, &intent.operation_id)?;
        self.reconciliation = Some(Box::new(intent.clone()));
        Ok(())
    }

    fn validate_reconciliation(
        &self,
        intent: &connect_protocol::native_streams::Intent,
        operation: &str,
    ) -> Result<()> {
        intent.validate()?;
        let (digest, _) = crate::transitions::digest(
            &serde_json::to_value(intent).map_err(|_| Error::storage())?,
        )?;
        if intent.command != connect_protocol::native_streams::Command::Reconcile
            || intent.operation_id != operation
            || intent.connection_id != self.origin.connection_id
            || intent.by_participant.is_some()
            || intent.expected_revision.is_none()
            || digest != self.request_digest
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn request(&self) -> Result<[u8; 32]> {
        let mut raw = [0; 32];
        hex::decode_to_slice(&self.request_digest, &mut raw).map_err(|_| Error::forbidden())?;
        Ok(raw)
    }

    pub fn seal(
        &self,
        command: &str,
        operation: &str,
        subjects: &[String],
        epochs: Option<&[(String, u64)]>,
    ) -> Result<[u8; 32]> {
        self.origin.validate()?;
        id(operation)?;
        match (command, self.reconciliation.as_deref()) {
            ("stream.reconcile", Some(intent)) => {
                self.validate_reconciliation(intent, operation)?
            }
            ("stream.reconcile", None) | (_, Some(_)) => return Err(Error::forbidden()),
            _ => (),
        }
        let valid = match command {
            "connection.end" | "connection.update" => epochs.is_none(),
            "stream.subscribe"
            | "stream.unsubscribe"
            | "stream.reconcile"
            | "capability.advertise" => epochs.is_some_and(|epochs| epochs.len() == subjects.len()),
            _ => false,
        };
        if !valid
            || subjects.is_empty()
            || subjects.len() > 256
            || !subjects.windows(2).all(|p| p[0] < p[1])
        {
            return Err(Error::forbidden());
        }
        let mut hash = Sha256::new();
        hash.update(b"connect/session/control/parent/v1\0");
        serde_json::to_writer(&mut hash, &(command, operation, self, subjects, epochs))
            .map_err(|_| Error::storage())?;
        Ok(hash.finalize().into())
    }
}
