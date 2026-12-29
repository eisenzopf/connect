//! Ordinary public offers and private preparations share the physical
//! exchange. Each uses exactly its originating command owner for settlement.
use super::*;
use connect_store::{NativeMediaOrigin, NativeMediaRead, PeerAuthorityGuard, PreparedOffer};
use running::Running;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) enum Attempt {
    Session(Arc<Running>),
    Private(Arc<NativeOfferLease>),
}

pub(crate) enum Decision {
    Replay(Reply),
    Reject,
    Issue(Attempt, Box<PreparedOffer>),
}

/// A refused read may release its metadata lock before the owner can
/// park. Preserve the original proof even in that immediate retry.
fn private_observation<P, T>(
    held: &mut Option<P>,
    acquire: impl FnOnce() -> Result<P>,
    read: impl FnOnce(&P) -> Result<T>,
) -> Result<T> {
    if held.is_none() {
        *held = Some(acquire()?);
    }
    read(held.as_ref().ok_or_else(Error::forbidden)?)
}

pub(super) fn ordinary(a: &AuthorizedEnvelope) -> bool {
    let payload = &a.envelope().original()["payload"];
    [
        "private_consultation",
        "handoff_preparation",
        "replacement_preparation",
    ]
    .iter()
    .all(|name| payload.get(*name).is_none())
}

/// WebSocket carries RTC signaling only. Do not advertise it as a generic
/// native media transport. The Session owner must have admitted the offer.
pub(super) fn offer_transport(
    physical: &Physical,
    grant: &PeerAuthorityGuard,
) -> Result<connect_protocol::provisioning::EndpointTransport> {
    if physical.binding.transport() == rvoip_core::Transport::WebSocket {
        if !grant.admitted_session_offer() {
            return Err(Error::forbidden());
        }
        return Ok(connect_protocol::provisioning::EndpointTransport::Webrtc);
    }
    crate::canonical_runtime::endpoint_transport(physical.binding.transport())
}

impl Runtime {
    /// Whether a live device move keeps the connection name of this offer.
    pub(crate) fn reserved_for_move(&self, a: &AuthorizedEnvelope) -> Result<bool> {
        let name = a
            .envelope()
            .scope(Scope::Connection)
            .ok_or_else(Error::forbidden)?;
        Ok(self
            .replacer
            .get()
            .is_some_and(|replacer| replacer.reserves_connection(name)))
    }

    pub(crate) async fn start_attempt(
        self: &Arc<Self>,
        a: &Arc<AuthorizedEnvelope>,
        physical: &Physical,
        credential: &str,
        base: &NativeMediaProfile,
        registration: Option<&workers::Registration>,
        stop: CancellationToken,
    ) -> Result<Decision> {
        let store = &self.media.store;
        let proof = proof(a)?;
        let transport = offer_transport(physical, proof)?;
        let rtc = physical.binding.transport() == rvoip_core::Transport::WebSocket;
        if rtc && self.webrtc.get().is_none() {
            return Err(Error::forbidden());
        }
        if proof.admitted_session_offer() || ordinary(a) {
            let name = a
                .envelope()
                .scope(Scope::Connection)
                .ok_or_else(Error::forbidden)?;
            // A name that a device move keeps answers like one in use: the
            // original offer is replayed and any other offer conflicts. The
            // move's own target never comes here.
            if self
                .session_owner
                .get()
                .ok_or_else(Error::forbidden)?
                .attached(name)
                .is_some()
                || self.reserved_for_move(a)?
            {
                return Running::closed_replay(self, a, physical, credential)
                    .await
                    .map(Decision::Replay);
            }
            let prepared = on_its_transport(store, a, &transport, credential, proof)?;
            if (!rtc && physical.binding.media().is_none())
                || prepared.view().endpoint_transport != transport
            {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "No matching physical media transport",
                ));
            }
            crate::canonical_media::offer_plan(prepared.view(), base, a.principal()).map_err(
                |_| {
                    Error::new(
                        "unsupported-media-profile",
                        "No matching native media profile",
                    )
                },
            )?;
            // Everything that can refuse this offer has been asked. Only now
            // may it take the one place of a private consultation.
            if prepared.view().private_consultation.is_some() {
                self.answer_consultation(a, registration).await?;
            }
            return Ok(match Running::start(self, proof, &prepared, stop).await? {
                running::Start::New(lease) => {
                    Decision::Issue(Attempt::Session(lease), Box::new(prepared))
                }
                running::Start::Replay(reply) => Decision::Replay(reply),
            });
        }
        let status = || {
            store.prepare_native_offer_with_peer(
                credential,
                proof,
                physical.binding.media().map(|_| transport.clone()),
            )
        };
        let record = status()?;
        if record.state != OperationState::Accepted {
            return Ok(Decision::Replay(Reply {
                record,
                answered: false,
            }));
        }
        let prepared = store.project_offer_with_peer(credential, proof)?;
        let view = prepared.view();
        if physical.binding.media().is_none()
            || view.endpoint_transport != transport
            || (view.private_consultation.is_none() && !view.handoff_preparation)
        {
            return Err(Error::forbidden());
        }
        if crate::canonical_media::offer_plan(view, base, a.principal()).is_err() {
            return Ok(Decision::Reject);
        }
        Ok(
            match store.begin_native_offer_with_peer(credential, proof)? {
                Some((lease, _)) => {
                    Decision::Issue(Attempt::Private(Arc::new(lease)), Box::new(prepared))
                }
                None => Decision::Replay(Reply {
                    record: status()?,
                    answered: false,
                }),
            },
        )
    }
}

impl Attempt {
    pub(super) fn runtime_id(&self) -> &str {
        match self {
            Self::Session(r) => r.lease.origin().runtime_connection_id(),
            Self::Private(l) => l.runtime_connection_id(),
        }
    }
    pub(crate) fn matches_origin(&self, origin: &Arc<NativeMediaOrigin>) -> bool {
        match self {
            Self::Session(r) => Arc::ptr_eq(r.lease.origin(), origin) && r.lease.current(),
            Self::Private(l) => origin.matches_original_offer(l),
        }
    }
    pub(crate) fn operation_id(&self) -> &str {
        match self {
            Self::Session(r) => r.lease.operation_id(),
            Self::Private(l) => l.operation_id(),
        }
    }
    pub(crate) fn expires_at(&self) -> i64 {
        match self {
            Self::Session(r) => r.lease.expires_at(),
            Self::Private(l) => l.expires_at(),
        }
    }
    pub(crate) fn origin(
        &self,
        store: &connect_store::Store,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Arc<NativeMediaOrigin>> {
        match self {
            Self::Session(r) => Ok(r.lease.origin().clone()),
            Self::Private(l) => store.native_media_origin_with_peer(credential, proof, l),
        }
    }
    /// One bounded authority interval across activation and its commit. A
    /// private observation may park on a Store release, but once the proof
    /// exists only its read may resume. Never acquire another proof for it.
    pub(crate) async fn resume(
        &self,
        runtime: &Runtime,
        credential: &str,
        origin: &Arc<NativeMediaOrigin>,
        until: Instant,
        cancel: &CancellationToken,
        lifetime: &CancellationToken,
    ) -> Result<(Option<Arc<PeerAuthorityGuard>>, Arc<NativeMediaRead>)> {
        use crate::canonical_webrtc::recovery;
        let stops = [&runtime.stop, cancel, lifetime];
        let wait =
            connect_store::AuthorityWait::new(until.saturating_duration_since(Instant::now()));
        let mut pending = None;
        loop {
            if stops.iter().any(|s| s.is_cancelled()) || Instant::now() >= until {
                return Err(Error::forbidden());
            }
            let store = runtime.media.store.clone();
            let lease = self.clone();
            let origin = origin.clone();
            let credential = credential.to_owned();
            let wait = wait.clone();
            let signals = stops.map(Clone::clone);
            // Join the original call even on cancellation. No worker that
            // could still acquire the Write proof may be detached.
            let (read, mut wake, held) = runtime
                .owned_store_call(move || {
                    if signals.iter().any(|s| s.is_cancelled()) || Instant::now() >= until {
                        return Err(Error::forbidden());
                    }
                    let mut wake = connect_store::NativeRecoveryWait::default();
                    let read = match lease {
                        Self::Session(r) => {
                            let read = store.resume_session_offer(&credential, &r.lease, &wait)?;
                            if !read.session_activation_for(&origin) {
                                return Err(Error::forbidden());
                            }
                            Ok((None, read))
                        }
                        Self::Private(l) => wake.recording(|| {
                            private_observation(
                                &mut pending,
                                || store.begin_offer_activation(&credential, origin, l, &wait),
                                |activation| {
                                    activation
                                        .observe(&store)
                                        .map(|(proof, read)| (Some(proof), read))
                                },
                            )
                        }),
                    };
                    Ok((read, wake, pending))
                })
                .await?;
            if stops.iter().any(|s| s.is_cancelled()) || Instant::now() >= until {
                return Err(Error::forbidden());
            }
            match read {
                Err(error) if error.code == "authority-busy" && wake.blocked() => {
                    if !recovery::park(&mut wake, &stops, Some(until)).await {
                        return Err(if stops.iter().any(|s| s.is_cancelled()) {
                            Error::forbidden()
                        } else {
                            error
                        });
                    }
                    pending = held;
                }
                result => return result.map(|(proof, read)| (proof, Arc::new(read))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_read_contention_never_refreshes_an_acquired_proof() {
        let original = CancellationToken::new();
        let mut held = None;
        let busy: Result<()> = private_observation(
            &mut held,
            || Ok(original.clone()),
            |_| Err(Error::new("authority-busy", "observation is busy")),
        );
        assert_eq!(busy.unwrap_err().code, "authority-busy");
        original.cancel();
        let observed = private_observation(
            &mut held,
            || panic!("an observed proof must not be renewed"),
            |proof| Ok(proof.is_cancelled()),
        );
        assert!(observed.unwrap());
    }
}

/// Plan an ordinary offer of a device that is on `physical`. An offer that
/// names another transport than its connection is on is wrong whoever sends
/// it: it is answered as unsupported before any endpoint of that other
/// transport is looked up, and nothing is saved. The caller's right to offer
/// was checked at admission, before this.
fn on_its_transport(
    store: &connect_store::Store,
    a: &AuthorizedEnvelope,
    physical: &connect_protocol::provisioning::EndpointTransport,
    credential: &str,
    proof: &PeerAuthorityGuard,
) -> Result<PreparedOffer> {
    if intent(a.envelope())?.endpoint_transport()? != *physical {
        return Err(Error::new(
            "unsupported-media-profile",
            "No matching physical media transport",
        ));
    }
    store.plan_session_offer(credential, proof)
}
