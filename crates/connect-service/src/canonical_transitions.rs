//! Signed transition commands enter the durable ledger, never stock core state.
use crate::{Service, StoreInvocationAuthority};
pub(crate) mod library;
mod replacement;
use connect_protocol::transitions::OperationState;
use connect_protocol::{transitions::*, Error, Result};
pub(crate) use replacement::{controller, CommandSource};
use rvoip_uctp::v2::{payloads::*, Envelope, Payload, Scope};

pub(crate) fn command(e: &Envelope) -> Result<Option<TransitionCommand>> {
    if !matches!(
        e.payload(),
        Payload::SessionConsult(_)
            | Payload::SessionConsultReturn(_)
            | Payload::SessionHandoff(_)
            | Payload::ConnectionReplace(_)
    ) {
        return Ok(None);
    }
    if e.scope(Scope::Reply).is_some() {
        return Err(Error::forbidden());
    }
    let id = |scope| {
        e.scope(scope)
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-request", "Missing transition resource assertion"))
    };
    let intent = match e.payload() {
        Payload::SessionConsultReturn(v) => TransitionIntent::ConsultReturn {
            consultation_record_id: v.consultation_record_id.as_str().into(),
            retained_connid: v.retained_connid.as_str().into(),
        },
        Payload::SessionConsult(v) => TransitionIntent::Consult {
            retained_connid: v.retained_connid.as_str().into(),
            private_participants: v
                .private_participants
                .iter()
                .map(|p| p.as_str().into())
                .collect(),
            hold_treatment: match v
                .hold_treatment
                .unwrap_or(SessionConsultHoldTreatment::Silence)
            {
                SessionConsultHoldTreatment::Silence => HoldTreatment::Silence,
                SessionConsultHoldTreatment::ConfiguredMedia => HoldTreatment::ConfiguredMedia,
            },
        },
        Payload::SessionHandoff(v) => TransitionIntent::Handoff {
            source_participant: v.source_participant.as_str().into(),
            target_participant: v.target_participant.as_str().into(),
            retained_connid: v.retained_connid.as_str().into(),
            candidate_connid: v.candidate_connid.as_ref().map(|p| p.as_str().into()),
            outgoing: match v.outgoing {
                SessionHandoffOutgoing::Leave => OutgoingDisposition::Leave,
                SessionHandoffOutgoing::Observe => OutgoingDisposition::Observe,
            },
            role_scope: match v
                .role_scope
                .unwrap_or(SessionHandoffRoleScope::Conversation)
            {
                SessionHandoffRoleScope::Conversation => RoleScope::Conversation,
                SessionHandoffRoleScope::Session => RoleScope::Session,
            },
            expected_conversation_revision: v.expected_conversation_revision,
        },
        Payload::ConnectionReplace(v) => TransitionIntent::Replace {
            retained_connid: v.retained_connid.as_str().into(),
            endpoint_id: v.endpoint_id.as_ref().map(|p| p.as_str().into()),
            candidate_connid: v.candidate_connid.as_ref().map(|p| p.as_str().into()),
            video: v
                .video
                .as_ref()
                .map(|video| serde_json::to_value(video).and_then(serde_json::from_value))
                .transpose()
                .map_err(|_| Error::new("invalid-request", "Invalid replacement video mapping"))?,
        },
        _ => return Ok(None),
    };
    let mut command = TransitionCommand {
        payload_extensions: e.original()["payload"]
            .as_object()
            .ok_or_else(|| Error::new("invalid-request", "Invalid transition payload"))?
            .iter()
            .filter(|(key, _)| !intent.payload_fields().contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        operation_id: id(Scope::Operation)?,
        conversation_id: id(Scope::Conversation)?,
        session_id: id(Scope::Session)?,
        connection_id: e.scope(Scope::Connection).map(str::to_owned),
        expected_revision: e
            .expected_revision()
            .ok_or_else(|| Error::new("invalid-request", "Missing transition revision"))?,
        intent,
    };
    command.normalize()?;
    Ok(Some(command))
}
impl Service {
    pub(crate) async fn canonical_transition_held(
        &self,
        credential: String,
        command: TransitionCommand,
        authority: Option<StoreInvocationAuthority>,
        caller: Option<crate::session_runtime::replace_submit::Caller>,
        http_guard: &mut Option<connect_store::RuntimeOperationGuard>,
    ) -> Result<OperationRecord> {
        // The Session owner and connect-durable decide replacement. Store
        // checks current grants but never applies the old transition here.
        if matches!(command.intent, TransitionIntent::Replace { .. }) {
            let caller = caller.ok_or_else(Error::forbidden)?;
            return self
                .submit_replace(&caller, &command, authority.as_ref(), http_guard)
                .await;
        }
        #[cfg(feature = "test-support")]
        if crate::canonical_handoff::session_observe(&command) {
            connect_store::native_handoff_pilot_for_test::mark("signed_ingress");
        }
        let store = self.store.clone();
        let initialize_accepted = self.canonical_runtime.get().is_some_and(|r| {
            r.consultation_initializer.get().is_some()
                || r.initial_telephone_host
                    .get()
                    .and_then(crate::back_reference::BackRef::upgrade)
                    .is_some()
        });
        let queued_command = matches!(
            command.intent,
            TransitionIntent::Consult { .. }
                | TransitionIntent::ConsultReturn { .. }
                | TransitionIntent::Handoff { .. }
        )
        .then(|| command.clone());
        let (result, queued) = tokio::task::spawn_blocking(move || {
            let result = match authority {
                Some(authority) => store.admit_transition_with_peer(
                    &credential,
                    command,
                    authority.peer_guard().ok_or_else(Error::forbidden)?,
                ),
                None => store.admit_transition_command(&credential, command),
            };
            let queued = result
                .as_ref()
                .ok()
                // An exact replay can read an unsupported historical handoff.
                // Only compatible originals may enter a physical worker.
                .filter(|r| {
                    r.problem.as_ref().and_then(|p| p["code"].as_str())
                        != Some(UNSUPPORTED_ORCHESTRATION_MODEL)
                })
                .filter(|r| {
                    matches!(
                        r.command_type.as_str(),
                        "session.consult" | "session.consult.return" | "session.handoff"
                    )
                })
                .and_then(|r| {
                    let ready = initialize_accepted
                        || (r.command_type == "session.consult.return"
                            || r.command_type == "session.handoff"
                            || matches!(
                                r.state,
                                OperationState::Preparing | OperationState::Unknown
                            ))
                        || store
                            .native_consultation_has_ready_leg(&credential, &r.record_id)
                            .unwrap_or_else(|error| {
                                // The answer is only a scheduling hint. An
                                // unread leg is not an absent one. The worker
                                // reads it again under current authority and
                                // waits on the wake of a busy source.
                                tracing::debug!(target: "connect_service::canonical_consultation",
                                    code = %error.code, record_id = %r.record_id,
                                    "Private leg readiness could not be read; its worker decides");
                                true
                            });
                    let actor = store.revalidate(&credential).ok()?;
                    Some((actor.credential_id, ready))
                });
            Ok::<_, Error>((result, queued))
        })
        .await
        .map_err(|_| Error::storage())??;
        if let (Some(runtime), Some(command), Some((key, ready)), Ok(record)) = (
            self.canonical_runtime.get(),
            queued_command,
            queued,
            &result,
        ) {
            if matches!(command.intent, TransitionIntent::Handoff { .. }) {
                if matches!(
                    record.state,
                    OperationState::Accepted | OperationState::Preparing | OperationState::Unknown
                ) {
                    runtime.queue_handoff(key, command, record.record_id.clone());
                }
            } else if matches!(command.intent, TransitionIntent::ConsultReturn { .. }) {
                if matches!(
                    record.state,
                    OperationState::Accepted | OperationState::Preparing | OperationState::Unknown
                ) {
                    runtime.queue_consultation_return(key, command, record.record_id.clone());
                }
            } else if matches!(
                record.state,
                OperationState::Accepted | OperationState::Preparing | OperationState::Unknown
            ) {
                // The person who was asked may answer from now on. Nothing is
                // left to do here until their device is ready.
                runtime.open_invitation(&key, &command, &record.record_id);
                if ready {
                    runtime.queue_consultation(key, command, record.record_id.clone());
                }
            }
        }
        if result.is_ok() {
            self.notify_changed();
        }
        result
    }
}

impl Service {
    /// Step D: submit to the runtime owner from memory, then answer with the
    /// accepted record once its one durable write ended.
    async fn submit_replace(
        &self,
        caller: &crate::session_runtime::replace_submit::Caller,
        command: &TransitionCommand,
        authority: Option<&StoreInvocationAuthority>,
        http_guard: &mut Option<connect_store::RuntimeOperationGuard>,
    ) -> Result<OperationRecord> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        submit_owner(
            runtime,
            caller,
            command,
            authority,
            http_guard,
            library::Direct::default(),
        )
        .await
    }
}

async fn submit_owner(
    runtime: &std::sync::Arc<crate::canonical_runtime::Runtime>,
    caller: &crate::session_runtime::replace_submit::Caller,
    command: &TransitionCommand,
    authority: Option<&StoreInvocationAuthority>,
    http_guard: &mut Option<connect_store::RuntimeOperationGuard>,
    direct: library::Direct<'_>,
) -> Result<OperationRecord> {
    use crate::session_runtime::replace_submit as submit;
    if runtime.stop.is_cancelled() {
        return Err(Error::forbidden());
    }
    direct.check()?;
    let replacer = runtime.replacer.get().ok_or_else(Error::forbidden)?.clone();
    let peer = replacement::signed(authority, caller, command)?;
    if let Some(proof) = direct.proof {
        if let Some(permitted) = proof.controller_record(&caller.credential, command)? {
            let key = caller.key(&command.operation_id)?;
            let original = replacer
                .command_replay(&key, command)?
                .ok_or_else(Error::forbidden)?;
            direct.check()?;
            return direct.replay(replacer.replay_record(&original, &key, command, permitted)?);
        }
        if proof.replacement_pair().is_none() {
            return Err(Error::forbidden());
        }
    } else if let Some(record) =
        replacement::replay(runtime, &replacer, peer, caller, command, http_guard).await?
    {
        return direct.replay(record);
    }
    let mut admission = submit::admission(replacer.owner(), caller, command)?;
    direct.bound(&mut admission.submit)?;
    let guard =
        replacement::capture(runtime, peer, direct.proof, caller, command, &mut admission).await?;
    direct.check()?;
    direct.bound(&mut admission.submit)?;
    let original = admission
        .submit
        .key
        .replacement_id()
        .ok_or_else(|| Error::new("invalid-request", "Invalid operation ID"))?;
    let slot = admission.slot;
    let digest = admission.submit.digest.clone();
    match direct.expires_at {
        Some(until) => replacer.submit_until(slot, &admission.grant, admission.submit, Some(until)),
        None => replacer.submit(slot, &admission.grant, admission.submit),
    }
    .map_err(submit::refusal)?;
    let accepted = replacer.accepted_status(slot, &original, &digest).await;
    // A withdrawal that vetoed admission must still report forbidden.
    // Preserve the worker's own error for a caller who remains current.
    guard.check(peer)?;
    direct.check()?;
    let (view, status) = accepted.map_err(submit::refusal)?;
    if let Some(changed) = runtime.journal_changes.get() {
        changed.notify_waiters();
    }
    Ok(submit::live_record(
        &command.operation_id,
        &submit::Named::of(command),
        &view,
        &status,
    ))
}
