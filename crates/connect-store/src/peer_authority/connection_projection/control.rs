//! A child control inherits the listener ceiling of the exact physical
//! admission. Neither a moved target nor its controls emit a new offer.
use super::*;

pub(in crate::peer_authority) struct ControlAudience<'a> {
    pub owner: &'a str,
    pub keys: (i64, i64),
    pub recipients: &'a Arc<[String]>,
    pub epochs: &'a Arc<[(String, u64)]>,
}

impl OfferAudience {
    pub(in crate::peer_authority) fn control_audience(&self) -> Result<ControlAudience<'_>> {
        Ok(ControlAudience {
            owner: &self.owner,
            keys: self.keys,
            recipients: &self.recipients,
            epochs: &self
                .delivery
                .as_ref()
                .ok_or_else(Error::forbidden)?
                .memberships,
        })
    }
}

impl ControlAudience<'_> {
    pub(in crate::peer_authority) fn matches_principal(&self, meta: &CredentialMetadata) -> bool {
        Some(self.keys) == meta.durable_keys && self.owner == meta.actor.identity_id
    }

    pub(in crate::peer_authority) fn control(
        &self,
        installation: &Arc<InstallationOwnership>,
        operation: &str,
        digest: [u8; 32],
        command: RuntimeConnectionCommand,
        origin: &Arc<crate::NativeMediaOrigin>,
        generation: &crate::runtime_membership::Generation,
    ) -> Arc<OfferAudience> {
        Arc::new(OfferAudience {
            command,
            control_origin: Arc::downgrade(origin),
            control_generation: Some(generation.clone()),
            installation: Arc::downgrade(installation),
            owner: self.owner.to_owned(),
            operation: operation.to_owned(),
            connection: origin.connection_id().into(),
            conversation: origin.conversation_id().into(),
            session: origin.session_id().into(),
            participant: origin.participant_id().into(),
            epoch: origin.membership_epoch(),
            keys: self.keys,
            recipients: self.recipients.clone(),
            control_memberships: matches!(
                command,
                RuntimeConnectionCommand::Advertise(_)
                    | RuntimeConnectionCommand::Subscribe(_)
                    | RuntimeConnectionCommand::Unsubscribe(_)
                    | RuntimeConnectionCommand::Reconcile(_)
            )
            .then(|| self.epochs.clone()),
            request_digest: digest,
            delivery: None,
        })
    }
}
