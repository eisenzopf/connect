//! Signed Session exchanges use the invitation earned by a committed
//! membership turn. No physical peer or credential survives a restart.
use crate::session_runtime::membership_journal::delivery::{
    DeliveryIndex, Resolution, Source, Visibility,
};
use crate::{Service, StoreCredentialBinding, StoreInvocationAuthority};
use connect_protocol::{
    session_control::{Action, Request},
    Error, Result,
};
use connect_session_runtime::{
    membership::{Actor, IdentityId, PendingInvitation},
    SessionId, SessionKey,
};
use connect_store::{AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim};
use rvoip_uctp::v2::{
    reachability::{ReachabilityRegistry, RouteHandle, VerifiedRouteReply},
    Envelope, Payload, Scope,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
mod callers;
pub(crate) use callers::{Caller, Callers};
mod delivery;
#[cfg(test)]
pub(crate) use delivery::invitation_frame;
mod resolution;
use resolution::Reply;

// Only this module constructs this guard, after the route has verified
// the signature, physical binding and exact scoped response.
pub(crate) struct AnswerProof(connect_store::PeerAuthorityGuard);
impl AnswerProof {
    pub(crate) fn peer(&self) -> &connect_store::PeerAuthorityGuard {
        &self.0
    }
}

impl Service {
    pub fn install_canonical_invitation_routes(
        &self,
        routes: Arc<ReachabilityRegistry>,
    ) -> Result<()> {
        tokio::runtime::Handle::try_current().map_err(|_| Error::storage())?;
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        runtime
            .routes
            .set(routes)
            .map_err(|_| Error::new("conflict", "Canonical invitation routes already installed"))?;
        runtime.ensure_session_owner();
        runtime.install_session_reconnect_worker()?;
        runtime.install_session_lifecycle_worker()
    }

    fn delivery_index(&self) -> Result<Arc<DeliveryIndex>> {
        self.canonical_runtime
            .get()
            .and_then(|rt| rt.session_owner.get())
            .and_then(|owner| owner.membership.get())
            .map(|w| w.delivery.clone())
            .ok_or_else(Error::storage)
    }

    fn invitation_turn(&self, source: &Source) -> Result<(PendingInvitation, u64)> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let writer = runtime
            .session_owner
            .get()
            .and_then(|owner| owner.membership.get())
            .ok_or_else(Error::storage)?;
        let session = SessionId::new(&source.offer.session_id).map_err(|_| Error::forbidden())?;
        let key = SessionKey {
            tenant: runtime.session_namespace.clone(),
            session,
        };
        let slot = writer
            .runtime
            .resolve(&key)
            .map_err(|_| Error::forbidden())?;
        let actor = Actor::member(
            IdentityId::new(source.target_identity_id()).map_err(|_| Error::forbidden())?,
        );
        writer
            .runtime
            .read_membership(slot, |roster| {
                if !source.current()
                    || roster.conversation().as_str() != source.offer.conversation_id
                {
                    return Err(Error::forbidden());
                }
                Ok((
                    roster
                        .pending_invitation(&actor)
                        .map_err(|_| Error::forbidden())?,
                    roster.revision(),
                ))
            })
            .map_err(|_| Error::forbidden())?
    }

    async fn wait_session_invitation(
        &self,
        route: &RouteHandle,
        source: &Source,
        request: Envelope,
        deadline: tokio::time::Instant,
        stop: tokio_util::sync::CancellationToken,
    ) -> Result<Reply> {
        if !source.current() {
            return self
                .resolved_invitation(source, None)
                .await
                .map(Reply::Saved);
        }
        let (pending, _) = self.invitation_turn(source)?;
        // The template is authorized only for the intended target and exact
        // committed issue. No admission fence is held while the peer answers.
        let submitted = {
            let _flight = self.delivery_index()?.flight(
                source.target_identity_id(),
                &request,
                Visibility::Invite(source.clone()),
            )?;
            route.begin_request(request, deadline).await
        };
        let submitted = match submitted {
            Ok(sent) => sent,
            Err(_) if !source.current() => {
                return self
                    .resolved_invitation(source, None)
                    .await
                    .map(Reply::Saved)
            }
            Err(_) => return Err(Error::forbidden()),
        };
        let request_id = submitted.envelope_id().as_str().to_owned();
        let observed = submitted.wait_reply();
        tokio::pin!(observed);
        let reply = resolution::receive(
            stop,
            source.invalidated(),
            &mut observed,
            self.resolved_invitation(source, Some((route, &request_id))),
        )
        .await?;
        Ok(match reply {
            Reply::Saved(value) => Reply::Saved(value),
            Reply::Physical(reply) => Reply::Physical((reply, pending)),
        })
    }
    async fn resolved_invitation(
        &self,
        source: &Source,
        sent: Option<(&RouteHandle, &str)>,
    ) -> Result<Action> {
        let Some(value) = source.resolved() else {
            return Err(Error::forbidden());
        };
        match (value.as_ref(), sent) {
            (Resolution::Decided(action), _) => Ok(action.clone()),
            (Resolution::Cancelled { by, code, reason }, Some((route, id))) => {
                let envelope=Envelope::from_value(json!({"v":2,"type":"session.cancel","id":format!("env_{}",uuid::Uuid::new_v4().simple()),
                    "ts":chrono::Utc::now(),"cid":source.offer.conversation_id,"sid":source.offer.session_id,
                    "operation_id":source.invitation_id(),"in_reply_to":id,
                    "payload":{"by":by.participant,"reason_code":code,"reason":reason}})).map_err(|_|Error::storage())?;
                let _flight = self.delivery_index()?.flight(
                    source.target_identity_id(),
                    &envelope,
                    Visibility::Cancel(source.clone()),
                )?;
                let _ = route
                    .submit(
                        envelope,
                        tokio::time::Instant::now() + Duration::from_secs(2),
                    )
                    .await;
                Err(Error::new("conflict", "Original invitation cancelled"))
            }
            _ => Err(Error::forbidden()),
        }
    }

    async fn commit_session_invitation(
        &self,
        source: Source,
        observed: VerifiedRouteReply,
        pending: PendingInvitation,
    ) -> Result<Action> {
        let frame = observed.envelope();
        if !source.current()
            || !observed.current()
            || observed.identity().as_str() != source.target_identity_id()
            || frame.scope(Scope::Reply) != Some(observed.request_id().as_str())
            || frame.scope(Scope::Session) != Some(&source.offer.session_id)
            || frame.scope(Scope::Conversation) != Some(&source.offer.conversation_id)
            || frame.scope(Scope::Operation) != Some(source.invitation_id())
            || frame.scope(Scope::Connection).is_some()
            || frame.expected_revision().is_some()
            || self
                .assurance_policy
                .get()
                .is_some_and(|p| !p.permits(frame, &observed.credential().principal))
        {
            return Err(Error::forbidden());
        }
        let (by, action) = match frame.payload() {
            Payload::SessionAccept(v) => (
                v.by.as_ref(),
                Action::Accept {
                    capabilities: v.capabilities_answer.clone(),
                },
            ),
            Payload::SessionReject(v) => (
                v.by.as_ref(),
                Action::Reject {
                    reason_code: v.reason_code,
                    reason: v.reason.clone(),
                },
            ),
            _ => return Err(Error::forbidden()),
        };
        if by.is_some_and(|id| id.as_str() != source.target_participant_id()) {
            return Err(Error::forbidden());
        }
        // Use the current revision, but retain the invitation captured before
        // the first send. Reissuing the same epoch cannot redeem that ticket.
        let (_, revision) = self.invitation_turn(&source)?;
        let mut command = Request {
            operation_id: source.decision_id(),
            conversation_id: source.offer.conversation_id.clone(),
            session_id: source.offer.session_id.clone(),
            by_participant: Some(source.target.participant.clone()),
            expected_revision: Some(revision),
            action,
        };
        command.normalize()?;
        let signature = &frame.original()["signature"];
        let credential = observed.credential().clone();
        let device = observed.device();
        let request = PeerAuthorityRequest {
            credentials: vec![credential.token_id.clone().ok_or_else(Error::forbidden)?],
            device: PeerDeviceClaim {
                id: device.id.as_str().into(),
                kind: device.kind.clone(),
                platform: device.platform.clone(),
            },
            key_id: signature["keyid"]
                .as_str()
                .ok_or_else(Error::forbidden)?
                .into(),
            algorithm: signature["alg"]
                .as_str()
                .ok_or_else(Error::forbidden)?
                .into(),
            command: PeerCommand::SessionControl(command.clone()),
        };
        let store = self.store.clone();
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let _cancel = wait.cancel_on_drop();
        let authority = tokio::task::spawn_blocking(move || -> Result<_> {
            let proof = store.admit_peer_authority(&request, &wait)?;
            let binding = StoreCredentialBinding::from_peer(&proof, &credential)?;
            binding.authorize_held(&proof, &credential.principal)?;
            Ok(StoreInvocationAuthority::holding(
                binding,
                AnswerProof(proof),
            ))
        })
        .await
        .map_err(|_| Error::storage())??;
        let current = source.clone();
        self.runtime_session_command(
            authority.binding().credential_id().into(),
            command,
            Some(authority),
            Some(pending),
            move || current.current() && observed.current(),
        )
        .await?;
        self.resolved_invitation(&source, None).await
    }
}
