//! Canonical recovery uses the same durable operation decisions as other facades.
mod preparation;
use crate::{Service, StoreInvocationAuthority};
use connect_protocol::{
    transitions::{OperationAction, OperationRecord, ReconcileOutcome},
    Error, Result,
};
pub(crate) use preparation::project as project_preparation;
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
            },
            evidence_id: input.evidence_id.as_str().into(),
        },
        _ => return Ok(None),
    }))
}
/// Current original operation plus its specialized metadata projection. Neither
/// field grants media permission or proves a physical phase on its own.
pub(crate) struct OperationObservation {
    pub record: OperationRecord,
    intent: Option<connect_protocol::webrtc_video_receive_reservation::Intent>,
    phase: Option<connect_protocol::webrtc_public_video_phase::Phase>,
    bridge: Option<connect_protocol::webrtc_public_video_bridge::Snapshot>,
}
impl OperationObservation {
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
        http_guard: &mut Option<connect_store::RuntimeOperationGuard>,
        claim: connect_store::PeerOperationClaim,
        authority: Option<StoreInvocationAuthority>,
    ) -> Result<OperationObservation> {
        // The signed path already holds the exact resource fence. HTTP
        // obtains the same grant here and retains it through serialization.
        if let Some(caller) = &caller {
            let peer = authority
                .as_ref()
                .map(|a| a.peer_guard().ok_or_else(Error::forbidden))
                .transpose()?;
            if peer.is_none() {
                if let Some(runtime) = self.canonical_runtime.get() {
                    let binding = caller.binding.as_ref().ok_or_else(Error::forbidden)?;
                    *http_guard = runtime
                        .authorize_replacement_operation(binding, &claim)
                        .await?;
                }
            }
            let permitted = peer
                .and_then(|p| p.replacement_record())
                .or_else(|| http_guard.as_ref().map(|guard| guard.replacement_record()));
            if let Some(id) = permitted {
                let current = || {
                    peer.is_none_or(|p| p.current())
                        && http_guard.as_ref().is_none_or(|g| g.current())
                };
                if !current() {
                    return Err(Error::forbidden());
                }
                let record = self
                    .replace_operation(caller, &claim, id)
                    .await?
                    .ok_or_else(Error::forbidden)?;
                if !current() {
                    return Err(Error::forbidden());
                }
                if !matches!(claim.action, OperationAction::Get { .. }) {
                    self.notify_changed();
                }
                return Ok(OperationObservation {
                    record,
                    intent: None,
                    phase: None,
                    bridge: None,
                });
            }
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
            owner.shadow_status(&observation.record.operation_id, observation.record.state);
        }
        if changed {
            self.notify_changed();
        }
        Ok(observation)
    }
}

impl Service {
    /// Get or cancel of a `connection.replace` operation: `Replacer::status`
    /// or `Replacer::cancel` while live, else the stored durable record.
    /// None when the operation is not a replace this caller owns.
    async fn replace_operation(
        &self,
        caller: &crate::session_runtime::replace_submit::Caller,
        claim: &connect_store::PeerOperationClaim,
        permitted_record: &str,
    ) -> Result<Option<OperationRecord>> {
        use crate::session_runtime::replace_submit as submit;
        let (target, cancel) = match &claim.action {
            OperationAction::Get { operation_id } => (operation_id, None),
            OperationAction::Cancel {
                operation_id,
                target_operation_id,
                ..
            } => (target_operation_id, Some(operation_id)),
            OperationAction::Reconcile { .. } => return Ok(None),
        };
        let Some(replacer) = self
            .canonical_runtime
            .get()
            .and_then(|runtime| runtime.replacer.get())
            .cloned()
        else {
            return Ok(None);
        };
        let Ok(key) = caller.key(target) else {
            return Ok(None);
        };
        if let Some((original, slot, named)) = replacer.find(&key) {
            caller.authorize_status(claim, &named)?;
            let Some(view) = replacer.view(slot, &original) else {
                return Err(Error::new(
                    "authority-busy",
                    "Replacement admission is pending",
                ));
            };
            if view.record_id != permitted_record {
                return Err(Error::forbidden());
            }
            let status = match cancel {
                Some(_) => replacer.cancel(slot, &original),
                None => replacer.status(slot, &original),
            };
            let record = submit::live_record(target, &named, &view, &status);
            return Ok(Some(match cancel {
                Some(cancel) => {
                    submit::cancel_reply(cancel, &record, chrono::Utc::now().timestamp())
                }
                None => record,
            }));
        }
        let stored = tokio::task::spawn_blocking(move || replacer.stored(&key))
            .await
            .map_err(|_| Error::storage())?
            .map_err(|_| Error::storage())?;
        let Some(stored) = stored else {
            return Ok(None);
        };
        if stored.accepted.record_id != permitted_record {
            return Err(Error::forbidden());
        }
        let record = submit::stored_record(target, &stored);
        caller.authorize_status(
            claim,
            &submit::Named {
                conversation_id: record.conversation_id.clone(),
                session_id: record.session_id.clone(),
                connection_id: record.connection_id.clone(),
                expected_revision: record.expected_revision,
            },
        )?;
        Ok(Some(match cancel {
            // Not live: nothing is left to cancel; the stored finish is
            // the outcome. The reply still only says requested.
            Some(cancel) => submit::cancel_reply(cancel, &record, chrono::Utc::now().timestamp()),
            None => record,
        }))
    }
}

#[cfg(feature = "test-support")]
impl Service {
    /// Fixture observation through the one operation dispatch: the runtime
    /// replace path (live, else connect-durable) for `credential_id`, with
    /// the caller built from the credential metadata admission reads. `None`
    /// when the operation is not a runtime replace.
    pub async fn replace_operation_for_test(
        &self,
        credential_id: &str,
        action: OperationAction,
    ) -> Result<Option<OperationRecord>> {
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
            keys: meta.durable_keys.map(|(tenant, principal)| {
                connect_session_runtime::binding::DurableKeys { tenant, principal }
            }),
            expires_at: Some(meta.actor.expires_at),
        };
        let Some(replacer) = self.canonical_runtime.get().and_then(|r| r.replacer.get()) else {
            return Ok(None);
        };
        let target = match &action {
            OperationAction::Get { operation_id } => operation_id,
            OperationAction::Cancel {
                target_operation_id,
                ..
            } => target_operation_id,
            OperationAction::Reconcile { .. } => return Ok(None),
        };
        let key = caller.key(target)?;
        let replacer = replacer.clone();
        let claim = connect_store::PeerOperationClaim {
            action,
            conversation_id: None,
            session_id: None,
            connection_id: None,
        };
        let wait = connect_store::AuthorityWait::new(std::time::Duration::from_secs(2));
        let store = self.store.clone();
        let admission = claim.clone();
        let _cancel = wait.cancel_on_drop();
        let guard = tokio::task::spawn_blocking(move || {
            let Some(original) = replacer.operation_resources(&key)? else {
                return Ok(None);
            };
            store
                .admit_runtime_operation(
                    &meta.actor.credential_id,
                    meta.actor.expires_at,
                    &admission,
                    &original,
                    &wait,
                )
                .map(Some)
        })
        .await
        .map_err(|_| Error::storage())??;
        let Some(guard) = guard else { return Ok(None) };
        let record = self
            .replace_operation(&caller, &claim, guard.replacement_record())
            .await?;
        if !guard.current() {
            return Err(Error::forbidden());
        }
        Ok(record)
    }
}
