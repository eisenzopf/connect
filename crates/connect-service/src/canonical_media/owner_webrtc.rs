//! WebRTC transport of the same signed Session target. One worker owns
//! the original physical lease from before SDP through terminal release.
//! The Session gate still owns readiness, activation and publication.
mod adoption;
mod lifecycle;
mod receipt;
mod retirement;
use super::{
    owner_start::{Start, Started},
    *,
};
use crate::{
    canonical_replacement::Activation,
    canonical_runtime::{Physical, Runtime},
    canonical_webrtc::ReplacementPreparation,
    session_runtime::replace::target::StartWork,
};
use connect_protocol::{Error, Result};
pub(super) use lifecycle::{Custody, Lifecycle};
pub(crate) use receipt::ReadyReceipt;
use rvoip_core::{adapter::ConnectionAdapter, ids::ConversationId};
use tokio::time::Instant;

impl Start {
    pub(super) async fn activate_webrtc(
        self: &Arc<Self>,
        runtime: &Arc<Runtime>,
        physical: &Arc<Physical>,
        a: Arc<AuthorizedEnvelope>,
        work: &StartWork,
        deadline: Instant,
        custody: &mut Custody,
    ) -> Result<(Arc<Started>, Arc<AuthorizedEnvelope>)> {
        let gate = work.gate.as_ref().ok_or_else(Error::forbidden)?;
        let (source_generation, target_generation) = gate.generations();
        let c = &self.target.connection;
        let id = self.pending.binding().connection();
        let intent = crate::canonical_native::intent(a.envelope())?;
        let host = runtime.webrtc.get().ok_or_else(Error::forbidden)?;
        let adapter = host.adapter();
        if target_generation != c.generation
            || self.pending.generation() != target_generation
            || !self.plan.rejected().is_empty()
            || !(1..=3).contains(&self.plan.selected().len())
            || self
                .plan
                .selected()
                .iter()
                .any(|s| !matches!(s.requested.medium, Medium::Audio | Medium::Video))
        {
            return Err(Error::new(
                "unsupported-media-profile",
                "WebRTC replacement requires its exact selected audio and video ports",
            ));
        }

        let current = self.planning(&a, physical, deadline)?;
        self.register().map_err(|_| Error::forbidden())?;
        let (controller, activation) = adapter
            .configure_media(
                id,
                a.principal().clone(),
                ConversationId::from_string(c.conversation_id.clone()),
                self.policy.clone(),
                self.plan.selected().len(),
                current.as_ref(),
            )
            .map_err(|_| Error::forbidden())?;
        self.activation
            .set(Arc::new(Activation::WebRtc(activation)))
            .map_err(|_| Error::forbidden())?;
        let candidate = controller
            .stage_initial_selected_with_held(
                self.plan.selected(),
                deadline,
                physical.lifetime.child_token(),
                current,
            )
            .await
            .map_err(|_| Error::forbidden())?;

        // The staged candidate retains resource bounds only. No invocation
        // reader crosses the original SDP, ICE, DTLS or codec wait.
        let a = self.prepare_resource(a, deadline)?;
        let driver = host.start_replacement(ReplacementPreparation {
            source: custody.source.clone(),
            physical: physical.lifetime.child_token(),
            binding: custody.binding.clone(),
            deadline,
        })?;
        custody.driver = Some(driver.clone());
        let answer = driver.answer(deadline).await?;
        let mut payload = serde_json::to_value(answer).map_err(|_| Error::storage())?;
        payload["replacement_preparation"] = serde_json::json!({
            "profile":"connect-replacement-media-v1","operation_record_id":self.record,"readiness":gate.challenge()
        });
        crate::peer_authority::validate_replacement_resource_answer(
            &intent,
            source_generation,
            target_generation,
            &c.participant_id,
            &self.plan,
            &payload,
        )?;
        let reply = crate::canonical::reply(a.envelope(), "connection.answer", payload)
            .map_err(|_| Error::forbidden())?;
        a.answer_offer(reply, deadline)
            .await
            .map_err(|_| Error::forbidden())?;
        custody.answered = true;
        tokio::select! {biased;
            _=driver.closed()=>return Err(Error::new("closed","Original WebRTC driver retired")),
            result=adapter.wait_initial_media(id,deadline,physical.lifetime.child_token())=>result.map_err(|_|Error::forbidden())?,
        }
        let prepared = candidate.prepare().await.map_err(|_| Error::forbidden())?;
        let fresh = self.authorize(&a, physical, deadline).await?;
        prepared
            .activate_muted_with_held(fresh.clone())
            .await
            .map_err(|_| Error::forbidden())?;
        fresh.current().map_err(|_| Error::forbidden())?;
        if !adapter.is_connection_live(id)
            || controller.revision() != 2
            || self.activation.get().and_then(|a| a.confirmed_generation())
                != Some(target_generation)
        {
            return Err(Error::forbidden());
        }
        let started = Arc::new(Started {
            start: self.clone(),
            controller,
            lifecycle: Lifecycle::WebRtc(custody.source.clone()),
            accepted: self
                .plan
                .selected()
                .iter()
                .map(|s| s.requested.logical_id.as_str().to_owned())
                .collect(),
            observer: None,
        });
        Ok((started, a))
    }
}
