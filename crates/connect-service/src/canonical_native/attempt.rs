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
/// native media transport or accept an unmarked preparation on this path.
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
    pub(crate) async fn start_attempt(
        self: &Arc<Self>,
        a: &Arc<AuthorizedEnvelope>,
        physical: &Physical,
        credential: &str,
        base: &NativeMediaProfile,
        stop: CancellationToken,
    ) -> Result<Decision> {
        let store = &self.media.store;
        let proof = proof(a)?;
        let transport = offer_transport(physical, proof)?;
        let rtc = physical.binding.transport() == rvoip_core::Transport::WebSocket;
        if rtc && (!ordinary(a) || self.webrtc.get().is_none()) {
            return Err(Error::forbidden());
        }
        if ordinary(a) {
            if self
                .session_owner
                .get()
                .ok_or_else(Error::forbidden)?
                .attached(
                    a.envelope()
                        .scope(Scope::Connection)
                        .ok_or_else(Error::forbidden)?,
                )
                .is_some()
            {
                return Running::closed_replay(self, a, physical, credential)
                    .await
                    .map(Decision::Replay);
            }
            let prepared = store.plan_session_offer(credential, proof)?;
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
    pub(super) fn admission_id(&self) -> &str {
        match self {
            Self::Session(r) => r.lease.operation_id(),
            Self::Private(l) => l.record_id(),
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
    pub(crate) fn resume(
        &self,
        store: &connect_store::Store,
        credential: &str,
        origin: &NativeMediaOrigin,
        wait: &connect_store::AuthorityWait,
    ) -> Result<(Option<Arc<PeerAuthorityGuard>>, Arc<NativeMediaRead>)> {
        match self {
            Self::Session(r) => {
                let read = store.resume_session_offer(credential, &r.lease, wait)?;
                if !read.session_activation_for(origin) {
                    return Err(Error::forbidden());
                }
                Ok((None, Arc::new(read)))
            }
            Self::Private(l) => {
                let proof =
                    store.resume_native_offer_activation_authority(credential, origin, l, wait)?;
                let read = store.native_media_read_with_peer(origin, None, &proof)?;
                Ok((Some(Arc::new(proof)), Arc::new(read)))
            }
        }
    }
}
