//! A transport can exchange only the preparation selected by the signed
//! dispatcher. In particular a failed Session attempt never falls back to
//! preparing or reporting a second offer through the ledger.
use super::*;
use connect_protocol::transitions::OperationRecord;
use connect_store::{PeerAuthorityGuard, PreparedOffer};
use rvoip_uctp::v2::native_negotiation::NativeMediaProfile;

pub(super) enum Setup {
    Replay(Reply),
    Issue(OperationRecord, Option<Box<PreparedOffer>>),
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
        let store = &runtime.media.store;
        if proof.admitted_session_offer() {
            use crate::canonical_native::OfferDecision;
            return match runtime
                .start_attempt(a, physical, credential, base, stop.clone())
                .await?
            {
                OfferDecision::Replay(reply) => Ok(Setup::Replay(reply)),
                OfferDecision::Reject => Err(Error::forbidden()),
                OfferDecision::Issue(lease, prepared) => {
                    // Acquire custody before any other fallible operation.
                    let OfferAttempt::Session(operation) = self.lease.insert(lease) else {
                        return Err(Error::forbidden());
                    };
                    let record = operation.replay(store, credential, proof)?;
                    Ok(Setup::Issue(record, Some(prepared)))
                }
            };
        }
        // This path has its own ledger, so a name that a device move keeps is
        // checked here too. Without a transport the Store only looks up the
        // exact original offer: it replays, and any other one conflicts.
        if runtime.reserved_for_move(a)? {
            return match store.prepare_native_offer_with_peer(credential, proof, None) {
                Ok(record) => Ok(Setup::Replay(Reply {
                    record,
                    answered: false,
                })),
                Err(error) if error.code == "unsupported-media-profile" => {
                    Err(Error::new("conflict", "Connection name is in use"))
                }
                Err(error) => Err(error),
            };
        }
        let status = || {
            store.prepare_native_offer_with_peer(credential, proof, Some(EndpointTransport::Webrtc))
        };
        let record = status()?;
        if record.state != OperationState::Accepted {
            return Ok(Setup::Replay(Reply {
                record,
                answered: false,
            }));
        }
        let Some((lease, record)) = store.begin_native_offer_with_peer(credential, proof)? else {
            return Ok(Setup::Replay(Reply {
                record: status()?,
                answered: false,
            }));
        };
        self.lease = Some(OfferAttempt::Private(Arc::new(lease)));
        Ok(Setup::Issue(record, None))
    }

    pub(super) fn register_offer(
        &mut self,
        runtime: &Runtime,
        physical: &Physical,
        prepared: Option<Box<PreparedOffer>>,
    ) -> Result<()> {
        match (self.lease.as_ref(), prepared) {
            (Some(lease @ OfferAttempt::Session(operation)), Some(prepared)) => {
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
                operation.registered()
            }
            (Some(OfferAttempt::Private(_)), None) => Ok(()),
            _ => Err(Error::forbidden()),
        }
    }
}
