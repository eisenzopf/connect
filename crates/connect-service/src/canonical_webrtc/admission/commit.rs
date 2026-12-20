//! The activated RTC observation and current proof must bind one writer.
//! Keep original Session reservations and private handoffs disjoint.
use super::*;
use crate::canonical_webrtc::recovery;
use connect_store::NativeRecoveryWait;

impl Ready {
    pub(super) async fn commit(
        &self,
        credential: &str,
        invocation: &RtcInvocation,
        lease: &OfferAttempt,
        transport: Option<&OfferTransport>,
    ) -> Result<()> {
        match (lease, transport) {
            (OfferAttempt::Session(operation), Some(offer)) => {
                invocation.check(&self.runtime.media).map_err(denied)?;
                let codecs = self.bindings()?;
                offer.ready(&self.runtime, &self.controller, &self.expected)?;
                invocation.check(&self.runtime.media).map_err(denied)?;
                operation
                    .ready(&self.runtime, &self.expected, &codecs)
                    .await?;
            }
            (OfferAttempt::Private(lease), None) => {
                // Retry only the same sealed observation and original effect; no
                // media preparation, participant mutation or SDP is repeated here.
                recovery::retry(
                    &[&invocation.cancel],
                    invocation.deadline,
                    Error::forbidden(),
                    // Contention records its release. Unavailable storage has
                    // none: it ends this attempt, and the caller may repeat
                    // the original request ID.
                    |_| false,
                    || {
                        let attempt = || {
                            invocation.check(&self.runtime.media).map_err(denied)?;
                            let proof = invocation.proof.as_deref().ok_or_else(Error::forbidden)?;
                            let mut wake = NativeRecoveryWait::default();
                            let result = self
                                .runtime
                                .media
                                .store
                                .complete_native_offer_with_peer_recovering(
                                    credential, lease, proof, self, &mut wake,
                                );
                            Ok((result, wake))
                        };
                        std::future::ready(
                            attempt().unwrap_or_else(|e| (Err(e), NativeRecoveryWait::default())),
                        )
                    },
                )
                .await
                .inspect_err(
                    |e| tracing::debug!(code=%e.code, "RTC initial receipt persistence refused"),
                )?;
            }
            _ => return Err(Error::forbidden()),
        }
        Ok(())
    }
}
