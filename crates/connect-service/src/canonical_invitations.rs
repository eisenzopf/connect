//! Bounded metadata-only invitation delivery to authenticated live physical
//! peers. A verified response resolves its original source through fresh policy.
use crate::{Service, StoreCredentialBinding};
use connect_protocol::{Error, Result};
use connect_store::{
    AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, SessionInvitationDecision,
    SessionInvitationDecisionClaim, SessionInvitationSource,
};
use rvoip_uctp::v2::{
    reachability::{ReachabilityRegistry, VerifiedRouteReply},
    Envelope, Payload,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
mod callers;
pub(crate) use callers::{Caller, Callers};
mod delivery;
mod resolution;
use resolution::Reply;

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
        runtime.install_session_reconnect_worker()?;
        runtime.install_session_lifecycle_worker()
    }
    async fn wait_session_invitation(
        &self,
        route: &rvoip_uctp::v2::reachability::RouteHandle,
        source: &SessionInvitationSource,
        request: Envelope,
        deadline: tokio::time::Instant,
        stop: tokio_util::sync::CancellationToken,
    ) -> Result<Reply> {
        let sid = request
            .scope(rvoip_uctp::v2::Scope::Session)
            .ok_or_else(Error::forbidden)?
            .to_owned();
        // Register before IO so even a decision made while the request is
        // being sent wakes this route. An absent owner cannot start delivery.
        let Some(watch) = source.watch(&sid) else {
            return self
                .resolved_invitation(source, None, None)
                .await
                .map(Reply::Saved);
        };
        let submitted = match route.begin_request(request, deadline).await {
            Ok(submitted) => submitted,
            Err(_) if !watch.current() => {
                return self
                    .resolved_invitation(source, None, Some(&watch))
                    .await
                    .map(Reply::Saved);
            }
            Err(_) => return Err(Error::forbidden()),
        };
        let request_id = submitted.envelope_id().as_str().to_owned();
        let observed = submitted.wait_reply();
        // Keep the original exchange alive through any correlated cancellation.
        tokio::pin!(observed);
        let reply = resolution::receive(
            stop,
            watch.invalidated(),
            &mut observed,
            self.resolved_invitation(source, Some((route, &request_id)), Some(&watch)),
        )
        .await?;
        Ok(match reply {
            Reply::Saved(saved) => Reply::Saved(saved),
            Reply::Physical(reply) => Reply::Physical((reply, watch)),
        })
    }
    async fn resolved_invitation(
        &self,
        source: &SessionInvitationSource,
        sent: Option<(&rvoip_uctp::v2::reachability::RouteHandle, &str)>,
        watch: Option<&connect_store::SessionInvitationWatch>,
    ) -> Result<Box<connect_store::SessionInvitationDecisionOutcome>> {
        use connect_store::SessionInvitationResolution;
        let receipt = if let Some(committed) = watch
            .and_then(|w| w.committed())
            .or_else(|| source.committed())
        {
            Some(committed.clone())
        } else {
            // A cold replay or an unswitched writer has no live receipt.
            // Never infer cancellation or permission from withdrawal alone.
            let store = self.store.clone();
            let original = source.clone();
            tokio::task::spawn_blocking(move || store.session_invitation_resolution(&original))
                .await
                .map_err(|_| Error::storage())??
        };
        let (cancelled, route, request_id) = match (receipt, sent) {
            (Some(SessionInvitationResolution::Decided(saved)), _) => return Ok(saved),
            (Some(SessionInvitationResolution::Cancelled(value)), Some((route, id))) => {
                (value, route, id)
            }
            _ => return Err(Error::forbidden()),
        };
        let envelope = Envelope::from_value(json!({"v":2,"type":"session.cancel","id":format!("env_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"cid":cancelled.conversation_id,"sid":cancelled.session_id,"operation_id":source.invitation_id(),"in_reply_to":request_id,"payload":{"by":cancelled.by_participant_id,"reason_code":cancelled.reason_code,"reason":cancelled.reason}})).map_err(|_|Error::storage())?;
        // One bounded hint attempt; uncertainty never retries the mutation.
        // The route reacquires exact recipient read authority for actual IO.
        let _ = route
            .submit(
                envelope,
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await;
        Err(Error::new("conflict", "Original invitation cancelled"))
    }
    async fn commit_session_invitation(
        &self,
        source: SessionInvitationSource,
        observed: VerifiedRouteReply,
        watch: connect_store::SessionInvitationWatch,
    ) -> Result<connect_store::SessionInvitationDecisionOutcome> {
        if !watch.current()
            || !observed.current()
            || observed.identity().as_str() != source.target_identity_id()
        {
            return Err(Error::forbidden());
        }
        // A correlated observation is not an ordinary command, but committing
        // its decision still requires the same immutable host assurance floor.
        // This never upgrades a credential or fabricates a blocked command.
        if self.assurance_policy.get().is_some_and(|policy| {
            !policy.permits(observed.envelope(), &observed.credential().principal)
        }) {
            return Err(Error::forbidden());
        }
        let decision = match observed.envelope().payload() {
            Payload::SessionAccept(v) => SessionInvitationDecision::Accept {
                by_participant: v.by.as_ref().map(|id| id.as_str().into()),
                capabilities: v.capabilities_answer.clone(),
            },
            Payload::SessionReject(v) => SessionInvitationDecision::Reject {
                by_participant: v.by.as_ref().map(|id| id.as_str().into()),
                reason_code: v.reason_code,
                reason: v.reason.clone(),
            },
            _ => return Err(Error::forbidden()),
        };
        let claim = SessionInvitationDecisionClaim { source, decision };
        let signature = &observed.envelope().original()["signature"];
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
            command: PeerCommand::SessionInvitationDecision(claim.clone()),
        };
        let store = self.store.clone();
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let _cancel = wait.cancel_on_drop();
        tokio::task::spawn_blocking(move || {
            if !watch.current() || !observed.current() {
                return Err(Error::forbidden());
            }
            let proof = store.admit_peer_authority(&request, &wait)?;
            let binding = StoreCredentialBinding::from_validated(&store, &credential)?;
            store.apply_session_invitation_decision(binding.credential_id(), claim, &proof, &|| {
                watch.current() && observed.current()
            })
        })
        .await
        .map_err(|_| Error::storage())?
    }
}
