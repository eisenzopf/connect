//! Canonical recovery uses the same durable operation decisions as other facades.
mod preparation;
mod replacement;
mod runtime;
use crate::{Service, StoreInvocationAuthority};
use connect_protocol::{
    transitions::{CustodyRelease, OperationAction, OperationRecord, ReconcileOutcome},
    Error, Result,
};
use rvoip_uctp::v2::{payloads::OperationReconcileOutcome, Envelope, Payload, Scope};

/// The top-level ID identifies a cancel/reconcile decision; the payload ID
/// always identifies its target. Parsing once gives policy and handler one intent.
pub(crate) fn action(request: &Envelope) -> Result<Option<OperationAction>> {
    if !matches!(
        request.payload(),
        Payload::OperationGet(_) | Payload::OperationCancel(_) | Payload::OperationReconcile(_)
    ) {
        return Ok(None);
    }
    if request.expected_revision().is_some() {
        return Err(Error::new(
            "unsupported-command",
            "Operation revision assertions are not installed",
        ));
    }
    let own = || {
        request
            .scope(Scope::Operation)
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-request", "Missing decision operation ID"))
    };
    Ok(Some(match request.payload() {
        Payload::OperationGet(input) => {
            if request
                .scope(Scope::Operation)
                .is_some_and(|id| id != input.operation_id.as_str())
            {
                return Err(Error::forbidden());
            }
            OperationAction::Get {
                operation_id: input.operation_id.as_str().into(),
            }
        }
        Payload::OperationCancel(input) => OperationAction::Cancel {
            operation_id: own()?,
            target_operation_id: input.operation_id.as_str().into(),
            reason: input.reason.clone(),
        },
        Payload::OperationReconcile(input) => OperationAction::Reconcile {
            operation_id: own()?,
            target_operation_id: input.operation_id.as_str().into(),
            outcome: match input.outcome {
                OperationReconcileOutcome::Completed => ReconcileOutcome::Completed,
                OperationReconcileOutcome::Cancelled => ReconcileOutcome::Cancelled,
                OperationReconcileOutcome::Failed => ReconcileOutcome::Failed,
                OperationReconcileOutcome::Unresolved => ReconcileOutcome::Unresolved,
            },
            evidence_id: input
                .evidence_id
                .as_ref()
                .map_or_else(String::new, |id| id.as_str().into()),
            release: input.release.as_ref().map(|release| CustodyRelease {
                expected_revision: release.expected_revision,
                attestation: release.attestation.clone(),
                without_ring_limit: release.without_ring_limit.unwrap_or(false),
            }),
        },
        _ => return Ok(None),
    }))
}
/// Consume the reply copy only after the original record has been used for
/// authorization and any specialized operation.get evidence was validated.
/// The SDK's closed movement result never contains a second phase or bridge.
pub(crate) fn project_outcome(payload: &mut serde_json::Value, record: OperationRecord) {
    if let Some(mut result) = record.result {
        if record.command_type == crate::session_runtime::replace_submit::COMMAND_TYPE {
            if let Some(fields) = result.as_object_mut() {
                fields.remove("webrtc_public_video_phase");
                fields.remove("webrtc_public_video_bridge");
            }
        }
        payload["result"] = result;
    }
    if let Some(problem) = record.problem {
        payload["problem"] = problem;
    }
    if let Some(custody) = record.custody {
        payload["custody"] = serde_json::json!(custody);
    }
}

/// Current original operation plus its specialized metadata projection. Neither
/// field grants media permission or proves a physical phase on its own.
pub(crate) struct OperationObservation {
    pub record: OperationRecord,
    session_prepared: Option<bool>,
    intent: Option<connect_protocol::webrtc_video_receive_reservation::Intent>,
    phase: Option<connect_protocol::webrtc_public_video_phase::Phase>,
    bridge: Option<connect_protocol::webrtc_public_video_bridge::Snapshot>,
}
impl OperationObservation {
    pub(crate) fn project_preparation(&self, payload: &mut serde_json::Value) {
        match self.session_prepared {
            Some(observed) => payload["native_replacement_prepared"] = serde_json::json!(observed),
            None => preparation::project(&self.record, payload),
        }
    }
    pub(crate) fn project_public_video(&self, payload: &mut serde_json::Value) {
        if let Some(intent) = &self.intent {
            payload["webrtc_video_receive_reservation"] = serde_json::json!(intent);
        }
        if let Some(phase) = &self.phase {
            let mut value = serde_json::json!(phase);
            if let Some(release) = value
                .as_object_mut()
                .and_then(|object| object.remove("receiver_video_release"))
            {
                payload["receiver_video_release"] = release;
            }
            payload["webrtc_public_video_phase"] = value;
        }
        if let Some(bridge) = &self.bridge {
            payload["webrtc_public_video_bridge"] = serde_json::json!(bridge);
        }
    }
}
impl Service {
    pub(crate) async fn canonical_operation_held(
        &self,
        credential: String,
        caller: Option<crate::session_runtime::replace_submit::Caller>,
        http_guard: &mut crate::canonical_http::ReplyAuthority,
        claim: connect_store::PeerOperationClaim,
        authority: Option<StoreInvocationAuthority>,
    ) -> Result<OperationObservation> {
        let caller = caller.as_ref().ok_or_else(Error::forbidden)?;
        if let Some(record) = self
            .runtime_session_status_held(
                &credential,
                &caller.identity,
                &claim,
                authority.as_ref(),
                http_guard,
            )
            .await?
        {
            return Ok(OperationObservation {
                record,
                session_prepared: None,
                intent: None,
                phase: None,
                bridge: None,
            });
        }
        if let Some(response) = self
            .runtime_operation(
                caller,
                &claim,
                &mut http_guard.operation,
                authority.as_ref(),
            )
            .await?
        {
            return Ok(response);
        }
        let store = self.store.clone();
        let result = tokio::task::spawn_blocking(move || {
            let peer = authority
                .as_ref()
                .map(|authority| authority.peer_guard().ok_or_else(Error::forbidden))
                .transpose()?;
            if matches!(&claim.action, OperationAction::Get { .. }) {
                let observe =
                    || store.observe_operation_get_with_recovery(&credential, &claim, peer);
                #[cfg(feature = "test-support")]
                let (snapshot, recovered) = connect_store::native_handoff_pilot_for_test::scope(
                    "signed_status_get",
                    observe,
                )?;
                #[cfg(not(feature = "test-support"))]
                let (snapshot, recovered) = observe()?;
                return Ok((
                    OperationObservation {
                        record: snapshot.operation,
                        session_prepared: None,
                        intent: snapshot.intent,
                        phase: snapshot.phase,
                        bridge: snapshot.bridge,
                    },
                    recovered,
                ));
            }
            let record = match peer {
                Some(peer) => {
                    store.execute_operation_action_with_peer(&credential, claim.action, peer)
                }
                None => store.execute_operation_action_claim(&credential, claim),
            }?;
            Ok((
                OperationObservation {
                    record,
                    session_prepared: None,
                    intent: None,
                    phase: None,
                    bridge: None,
                },
                true,
            ))
        })
        .await
        .map_err(|_| Error::storage())?;
        let (observation, changed) = result?;
        // Keep the RT-8 comparison independent of delivery notifications.
        if let Some(owner) = self
            .canonical_runtime
            .get()
            .and_then(|runtime| runtime.session_owner.get())
        {
            // Client operation IDs are scoped to the authenticated principal.
            // Handoff cuts and their comparison receipts use the same unique
            // durable record, even for equal client IDs in one Session.
            let record = &observation.record;
            let key = if record.command_type == "session.handoff" {
                &record.record_id
            } else {
                &record.operation_id
            };
            owner.shadow_status(key, record.state);
        }
        if !observation.record.state.terminal() {
            if let Some(runtime) = self.canonical_runtime.get() {
                runtime.ask_recording(&observation.record.record_id);
            }
        }
        if changed {
            self.notify_changed();
        }
        Ok(observation)
    }
}

#[cfg(feature = "test-support")]
impl Service {
    /// Fixture observation through the one operation dispatch: the runtime
    /// replace path (live, else connect-durable) for `credential_id`, with
    /// the caller built from the credential metadata admission reads. A
    /// Session command answers first, as it does in production, and a runtime
    /// offer answers a status read. `None` when the operation is none of them.
    pub async fn replace_operation_for_test(
        &self,
        credential_id: &str,
        action: OperationAction,
    ) -> Result<Option<OperationRecord>> {
        use crate::session_runtime::replace::{observation::RuntimeObservation, ReplaceRefusal};
        use crate::session_runtime::replace_submit::refusal;
        let store = self.store.clone();
        let lookup = credential_id.to_owned();
        let meta = tokio::task::spawn_blocking(move || store.credential_metadata(&lookup))
            .await
            .map_err(|_| Error::storage())??;
        let caller = crate::session_runtime::replace_submit::Caller {
            credential: credential_id.to_owned(),
            binding: None,
            identity: meta.actor.identity_id.clone(),
            tenant: meta.tenant_id.clone(),
            may_replace: meta.actor.permits("connection.replace"),
            may_read_operation: meta.actor.permits("operation.get"),
            may_cancel_operation: meta.actor.permits("operation.cancel"),
            may_release: meta.actor.permits("operation.reconcile")
                && meta.actor.permits("operation.observe"),
            keys: meta.durable_keys.map(|(tenant, principal)| {
                connect_session_runtime::binding::DurableKeys { tenant, principal }
            }),
            expires_at: Some(meta.actor.expires_at),
        };
        let Some(replacer) = self.canonical_runtime.get().and_then(|r| r.replacer.get()) else {
            return Ok(None);
        };
        let claim = connect_store::PeerOperationClaim {
            action,
            conversation_id: None,
            session_id: None,
            connection_id: None,
        };
        // The same order as canonical_operation_held: a retained Session
        // command is not a replacement and has its own reader.
        if let Some(record) = self
            .runtime_session_status_held(
                credential_id,
                &meta.actor.identity_id,
                &claim,
                None,
                &mut Default::default(),
            )
            .await?
        {
            return Ok(Some(record));
        }
        let admission = replacer
            .decision_target(&caller, &claim)?
            .unwrap_or_else(|| claim.clone());
        let target = match &admission.action {
            OperationAction::Get { operation_id } => operation_id,
            OperationAction::Cancel {
                target_operation_id,
                ..
            }
            | OperationAction::Reconcile {
                target_operation_id,
                release: Some(_),
                ..
            } => target_operation_id,
            OperationAction::Reconcile { .. } => return Ok(None),
        };
        let key = caller.key(target)?;
        let replacer = replacer.clone();
        let wait = connect_store::AuthorityWait::new(std::time::Duration::from_secs(2));
        let store = self.store.clone();
        let _cancel = wait.cancel_on_drop();
        let guard = tokio::task::spawn_blocking(move || {
            let credential = &meta.actor.credential_id;
            let until = meta.actor.expires_at;
            let original = match replacer.classify_operation(&key)? {
                Some(RuntimeObservation::Offer(offer))
                    if matches!(admission.action, OperationAction::Get { .. }) =>
                {
                    let scope = &offer.scope;
                    return store
                        .admit_runtime_offer_operation(credential, until, &admission, scope, &wait)
                        .map(|guard| Some((guard, RuntimeObservation::Offer(offer))));
                }
                Some(RuntimeObservation::Replacement(original)) => original,
                Some(_) => return Err(refusal(ReplaceRefusal::Conflict)),
                None => return Ok(None),
            };
            store
                .admit_runtime_operation(credential, until, &admission, &original.scope, &wait)
                .map(|guard| Some((guard, RuntimeObservation::Replacement(original))))
        })
        .await
        .map_err(|_| Error::storage())??;
        let Some((guard, observation)) = guard else {
            return Ok(None);
        };
        if !guard.current() {
            return Err(Error::forbidden());
        }
        let record = match &observation {
            RuntimeObservation::Replacement(original) => {
                self.replace_operation(
                    &caller,
                    &claim,
                    guard.replacement_record(),
                    original,
                    || Ok(std::sync::Arc::new(guard.commit_guard())),
                )
                .await?
                .record
            }
            RuntimeObservation::Offer(offer) => {
                let id = guard.offer_record().ok_or_else(Error::forbidden)?;
                runtime::authorize_offer(&caller, &claim, id, offer)?;
                offer.respond(&claim)?
            }
            RuntimeObservation::SessionEnd(_) => return Err(Error::forbidden()),
        };
        if !guard.current() {
            return Err(Error::forbidden());
        }
        Ok(Some(record))
    }
}
