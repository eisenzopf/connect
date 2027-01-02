//! Contact pairing between two identities over the application HTTP operations.
//! One request for one call. The pairing answer holds a one-use challenge:
//! keep it out of logs.
use super::*;
use connect_protocol::{
    contacts::{ContactState, Pairing},
    Operation as ApplicationCommand, Outcome,
};

fn pairing(outcome: Outcome) -> Option<Pairing> {
    match outcome {
        Outcome::ContactPairing(value) => Some(value),
        _ => None,
    }
}

impl Client {
    pub async fn start_contact_pairing(
        &self,
        peer_identity_id: IdentityId,
        expires_at: i64,
        options: MutationOptions,
    ) -> Result<Pairing> {
        self.application_change(
            options,
            |request_id| ApplicationCommand::ContactPairingStart {
                request_id,
                peer_identity_id: peer_identity_id.into(),
                expires_at,
            },
            pairing,
        )
        .await
    }
    pub async fn complete_contact_pairing(
        &self,
        pairing_id: &str,
        challenge: &str,
        options: MutationOptions,
    ) -> Result<Pairing> {
        self.application_change(
            options,
            |request_id| ApplicationCommand::ContactPairingComplete {
                request_id,
                pairing_id: pairing_id.into(),
                challenge: challenge.into(),
            },
            pairing,
        )
        .await
    }
    pub async fn revoke_contact_pairing(
        &self,
        pairing_id: &str,
        options: MutationOptions,
    ) -> Result<Pairing> {
        self.application_change(
            options,
            |request_id| ApplicationCommand::ContactPairingRevoke {
                request_id,
                pairing_id: pairing_id.into(),
            },
            pairing,
        )
        .await
    }
    pub async fn contact_state(
        &self,
        peer_identity_id: IdentityId,
        options: RequestOptions,
    ) -> Result<ContactState> {
        let operation = ApplicationCommand::ContactState {
            peer_identity_id: peer_identity_id.into(),
        };
        self.application_read(operation, options, |outcome| match outcome {
            Outcome::Contact(value) => Some(value),
            _ => None,
        })
        .await
    }
}
