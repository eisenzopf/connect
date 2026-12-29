//! A transport can exchange only the preparation selected by the signed
//! dispatcher. In particular a failed Session attempt never falls back to
//! preparing or reporting a second offer through the ledger.
use super::*;
use connect_protocol::transitions::OperationRecord;
use connect_store::{PeerAuthorityGuard, PreparedOffer};
use rvoip_uctp::v2::native_negotiation::NativeMediaProfile;

pub(super) enum Setup {
    Replay(Reply),
    Issue(OperationRecord, Box<PreparedOffer>),
}

impl Owned {
    pub(super) async fn start(
        &mut self,
        runtime: &Arc<Runtime>,
        a: &Arc<AuthorizedEnvelope>,
        physical: &Physical,
        credential: &str,
        proof: &PeerAuthorityGuard,
        base: &NativeMediaProfile,
        stop: &CancellationToken,
    ) -> Result<Setup> {
        use crate::canonical_native::OfferDecision;
        match runtime
            .start_attempt(a, physical, credential, base, None, stop.clone())
            .await?
        {
            OfferDecision::Replay(reply) => Ok(Setup::Replay(reply)),
            OfferDecision::Reject => Err(Error::forbidden()),
            OfferDecision::Issue(lease, prepared) => {
                // Acquire custody before any other fallible operation.
                let OfferAttempt::Session(operation) = self.lease.insert(lease) else {
                    return Err(Error::forbidden());
                };
                let record = operation.replay(&runtime.media.store, credential, proof)?;
                Ok(Setup::Issue(record, prepared))
            }
        }
    }

    pub(super) fn register_offer(
        &mut self,
        runtime: &Runtime,
        physical: &Physical,
        prepared: Box<PreparedOffer>,
        read: &connect_store::NativeMediaRead,
    ) -> Result<()> {
        let Some(lease @ OfferAttempt::Session(operation)) = self.lease.as_ref() else {
            return Err(Error::forbidden());
        };
        let entry = self.entry.as_ref().ok_or_else(Error::forbidden)?;
        self.transport = OfferTransport::start(
            runtime,
            entry,
            lease,
            &prepared,
            physical,
            self.deadline.ok_or_else(Error::forbidden)?,
        )?;
        if self.transport.is_none() {
            return Err(Error::forbidden());
        }
        operation.registered()?;
        self.target_preparation = crate::canonical_native::TargetPreparation::start(
            runtime, entry, lease, &prepared, read, physical,
        )?;
        Ok(())
    }
}
