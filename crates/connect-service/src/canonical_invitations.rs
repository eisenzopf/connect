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
    ) -> Result<VerifiedRouteReply> {
        let sid = request.scope(rvoip_uctp::v2::Scope::Session)
            .ok_or_else(Error::forbidden)?.to_owned();
        let submitted = route
            .begin_request(request, deadline)
            .await
            .map_err(|_| Error::forbidden())?;
        let request_id = submitted.envelope_id().as_str().to_owned();
        let observed = submitted.wait_reply();
        tokio::pin!(observed);
        let mut checked_absent = false;
        loop {
            // Active invitations wait on their own installed Session. A
            // missing projection needs an immediate authoritative check
            // (including cancellation before this route started waiting).
            // Only repeated absence uses the legacy recovery clock.
            let hint = source.cancellation_hint(&sid);
            let absent = hint.is_none();
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(Error::forbidden()),
                reply = &mut observed => return reply.map_err(|_| Error::forbidden()),
                _ = async {
                    match hint {
                        Some(change) => change.await,
                        None if checked_absent => tokio::time::sleep(Duration::from_secs(1)).await,
                        None => (),
                    }
                } => (),
            }
            checked_absent = absent;
            // Read under the original source after the writer releases.
            // A rollback, role change or hint alone can never send cancel.
            if self
                .send_invitation_cancellation(route, source, &request_id)
                .await?
            {
                return Err(Error::new("conflict", "Original invitation cancelled"));
            }
        }
    }
    async fn send_invitation_cancellation(
        &self,
        route: &rvoip_uctp::v2::reachability::RouteHandle,
        source: &SessionInvitationSource,
        request_id: &str,
    ) -> Result<bool> {
        let store = self.store.clone();
        let original = source.clone();
        let cancelled = tokio::task::spawn_blocking(move || {
            store.session_invitation_cancellation_template(&original)
        })
        .await
        .map_err(|_| Error::storage())??;
        let Some(cancelled) = cancelled else {
            return Ok(false);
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
        Ok(true)
    }
    async fn commit_session_invitation(
        &self,
        source: SessionInvitationSource,
        observed: VerifiedRouteReply,
    ) -> Result<connect_store::SessionInvitationDecisionOutcome> {
        if !observed.current() || observed.identity().as_str() != source.target_identity_id() {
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
            if !observed.current() {
                return Err(Error::forbidden());
            }
            let proof = store.admit_peer_authority(&request, &wait)?;
            let binding = StoreCredentialBinding::from_validated(&store, &credential)?;
            store.apply_session_invitation_decision(binding.credential_id(), claim, &proof, &|| {
                observed.current()
            })
        })
        .await
        .map_err(|_| Error::storage())?
    }
}
