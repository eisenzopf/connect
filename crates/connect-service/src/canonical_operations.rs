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
        claim: connect_store::PeerOperationClaim,
        authority: Option<StoreInvocationAuthority>,
    ) -> Result<OperationObservation> {
        // One dispatch: a replace is answered by its live owner or its
        // connect-durable record; other operations by their Store path.
        if let Some(caller) = &caller {
            if let Some(record) = self.replace_operation(caller, &claim.action).await? {
                self.notify_changed();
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
                let observe = || store.observe_operation_get(&credential, &claim, peer);
                #[cfg(feature = "test-support")]
                let snapshot = connect_store::native_handoff_pilot_for_test::scope(
                    "signed_status_get",
                    observe,
                )?;
                #[cfg(not(feature = "test-support"))]
                let snapshot = observe()?;
                return Ok(OperationObservation {
                    record: snapshot.operation,
                    intent: snapshot.intent,
                    phase: snapshot.phase,
                    bridge: snapshot.bridge,
                });
            }
            let record = match peer {
                Some(peer) => {
                    store.execute_operation_action_with_peer(&credential, claim.action, peer)
                }
                None => store.execute_operation_action_claim(&credential, claim),
            }?;
            Ok(OperationObservation {
                record,
                intent: None,
                phase: None,
                bridge: None,
            })
        })
        .await
        .map_err(|_| Error::storage())?;
        if let Ok(observation) = &result {
            // RT-8 shadow: the owner's receipt answers beside the Store's.
            if let Some(owner) = self
                .canonical_runtime
                .get()
                .and_then(|runtime| runtime.session_owner.get())
            {
                owner.shadow_status(&observation.record.operation_id, observation.record.state);
            }
            self.notify_changed();
        }
        result
    }
}

impl Service {
    /// Get or cancel of a `connection.replace` operation: `Replacer::status`
    /// or `Replacer::cancel` while live, else the stored durable record.
    /// None when the operation is not a replace this caller owns.
    async fn replace_operation(
        &self,
        caller: &crate::session_runtime::replace_submit::Caller,
        action: &OperationAction,
    ) -> Result<Option<OperationRecord>> {
        use crate::session_runtime::replace_submit as submit;
        let (target, cancel) = match action {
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
        if let Some((original, slot, named)) = replacer.find(&caller.identity, target) {
            let Some(view) = replacer.view(slot, &original) else {
                return Ok(None);
            };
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
        let Ok(key) = caller.key(target) else {
            return Ok(None);
        };
        let stored = tokio::task::spawn_blocking(move || replacer.stored(&key))
            .await
            .map_err(|_| Error::storage())?
            .map_err(|_| Error::storage())?;
        Ok(stored.map(|record| {
            let record = submit::stored_record(target, &record);
            match cancel {
                // Not live: nothing is left to cancel; the stored finish is
                // the outcome. The reply still only says requested.
                Some(cancel) => {
                    submit::cancel_reply(cancel, &record, chrono::Utc::now().timestamp())
                }
                None => record,
            }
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
        let caller = self.replace_caller_for_test(credential_id)?;
        self.replace_operation(&caller, &action).await
    }

    fn replace_caller_for_test(
        &self,
        credential_id: &str,
    ) -> Result<crate::session_runtime::replace_submit::Caller> {
        let meta = self.store.credential_metadata(credential_id)?;
        Ok(crate::session_runtime::replace_submit::Caller {
            credential: credential_id.to_owned(),
            identity: meta.actor.identity_id.clone(),
            tenant: meta.tenant_id.clone(),
            may_replace: meta.actor.permits("connection.replace"),
            keys: meta.durable_keys.map(|(tenant, principal)| {
                connect_session_runtime::binding::DurableKeys { tenant, principal }
            }),
        })
    }
}

#[cfg(feature = "replace-test-reads")]
impl Service {
    /// Fixture observation of one runtime replace (replace step E-e): its
    /// connect-durable record and attempts, and the Session owner's memory
    /// while it holds the replace. Restates checks that read the dropped
    /// Store replace tables. `None` when the caller has no such replace.
    pub async fn replace_inspection_for_test(
        &self,
        credential_id: &str,
        operation_id: &str,
    ) -> Result<Option<ReplaceInspection>> {
        let caller = self.replace_caller_for_test(credential_id)?;
        let Some(replacer) = self
            .canonical_runtime
            .get()
            .and_then(|runtime| runtime.replacer.get())
            .cloned()
        else {
            return Ok(None);
        };
        let owner = replacer
            .find(&caller.identity, operation_id)
            .and_then(|(original, _, _)| replacer.owner_view_for_test(&original));
        let durable = match caller.key(operation_id) {
            Ok(key) => replacer
                .durable_for_test()
                .record_and_effects_for_test(&key)
                .await
                .map_err(|_| Error::storage())?,
            Err(_) => None,
        };
        if owner.is_none() && durable.is_none() {
            return Ok(None);
        }
        let (durable_state, durable_effects) = match durable {
            Some((record, effects)) => (
                Some(format!("{:?}", record.state).to_lowercase()),
                effects
                    .into_iter()
                    .map(|(provider, state, owner_epoch)| ReplaceDurableEffect {
                        provider,
                        state: state.to_lowercase(),
                        owner_epoch,
                    })
                    .collect(),
            ),
            None => (None, Vec::new()),
        };
        Ok(Some(ReplaceInspection {
            durable_state,
            durable_effects,
            owner,
        }))
    }

    /// Fixture observation of the Session owner's memory for the live
    /// replace `operation_id`, whoever submitted it (for checks whose
    /// submitting credential is revoked or not at hand). Owner memory only.
    pub fn replace_owner_for_test(
        &self,
        operation_id: &str,
    ) -> Option<crate::session_runtime::replace::test_reads::ReplaceOwnerView> {
        let replacer = self.canonical_runtime.get()?.replacer.get()?.clone();
        let original = connect_session_runtime::OriginalId::new(operation_id).ok()?;
        replacer.owner_view_for_test(&original)
    }

    /// How many runtime replaces the Session owner holds. 0 with no
    /// replacer.
    pub fn replace_count_for_test(&self) -> usize {
        self.canonical_runtime
            .get()
            .and_then(|runtime| runtime.replacer.get())
            .map_or(0, |r| r.owner_count_for_test())
    }

    /// Arm a real connect-durable fault: the next replace external begin
    /// (cut or dial) aborts its transaction inside the durable worker.
    /// False when no runtime replacer is wired.
    pub fn fail_next_replace_begin_for_test(&self) -> bool {
        let Some(replacer) = self
            .canonical_runtime
            .get()
            .and_then(|runtime| runtime.replacer.get())
        else {
            return false;
        };
        replacer.durable_for_test().fail_next_begin_for_test();
        true
    }

    /// (replace external begins submitted to connect-durable, begins the
    /// armed connect-durable fault aborted). (0, 0) with no replacer.
    pub fn replace_begin_counts_for_test(&self) -> (u64, u64) {
        self.canonical_runtime
            .get()
            .and_then(|runtime| runtime.replacer.get())
            .map_or((0, 0), |r| r.durable_for_test().begin_counts_for_test())
    }
}

/// One runtime replace as a fixture sees it (replace step E-e).
#[cfg(feature = "replace-test-reads")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplaceInspection {
    /// connect-durable record state (`accepted`, `committing`, `completed`,
    /// `failed`, `cancelled`, `unknown`); None before the accept committed.
    pub durable_state: Option<String>,
    /// connect-durable attempts this replace began, in order. For a replace
    /// these are the cut (and the dial for a telephone target) only.
    pub durable_effects: Vec<ReplaceDurableEffect>,
    /// Session owner memory; None once the owner holds no live replace.
    pub owner: Option<crate::session_runtime::replace::test_reads::ReplaceOwnerView>,
}

/// One connect-durable external attempt of a replace.
#[cfg(feature = "replace-test-reads")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplaceDurableEffect {
    /// connect-durable provider, by name.
    pub provider: String,
    /// `submitting`, `confirmed`, `failed` or `unknown`.
    pub state: String,
    pub owner_epoch: u64,
}
