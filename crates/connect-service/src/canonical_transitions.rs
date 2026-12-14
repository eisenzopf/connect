//! Signed transition commands enter the durable ledger, never stock core state.
use crate::{Service, StoreInvocationAuthority};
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
                    .and_then(std::sync::Weak::upgrade)
                    .is_some()
        });
        let queued_command = matches!(
            command.intent,
            TransitionIntent::Consult { .. }
                | TransitionIntent::ConsultReturn { .. }
                | TransitionIntent::Handoff { .. }
        )
        .then(|| command.clone());
        let (result, queue_credential) = tokio::task::spawn_blocking(move || {
            let result = match authority {
                Some(authority) => store.admit_transition_with_peer(
                    &credential,
                    command,
                    authority.peer_guard().ok_or_else(Error::forbidden)?,
                ),
                None => store.admit_transition_command(&credential, command),
            };
            let queue_credential = result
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
                .filter(|r| {
                    initialize_accepted
                        || (r.command_type == "session.consult.return"
                            || r.command_type == "session.handoff"
                            || matches!(
                                r.state,
                                OperationState::Preparing | OperationState::Unknown
                            ))
                        || store
                            .native_consultation_has_ready_leg(&credential, &r.record_id)
                            .unwrap_or(false)
                })
                .and_then(|_| store.revalidate(&credential).ok())
                .map(|actor| actor.credential_id);
            Ok::<_, Error>((result, queue_credential))
        })
        .await
        .map_err(|_| Error::storage())??;
        if let (Some(runtime), Some(command), Some(key), Ok(record)) = (
            self.canonical_runtime.get(),
            queued_command,
            queue_credential,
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
                runtime.queue_consultation(key, command, record.record_id.clone());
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
        use crate::session_runtime::replace_submit as submit;
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let replacer = runtime.replacer.get().ok_or_else(Error::forbidden)?.clone();
        let peer = replacement::signed(authority, caller, command)?;
        if let Some(record) =
            replacement::replay(runtime, &replacer, peer, caller, command, http_guard).await?
        {
            return Ok(record);
        }
        let mut admission = submit::admission(replacer.owner(), caller, command)?;
        let guard = replacement::capture(runtime, peer, caller, command, &mut admission).await?;
        let original = admission
            .submit
            .key
            .replacement_id()
            .ok_or_else(|| Error::new("invalid-request", "Invalid operation ID"))?;
        let slot = admission.slot;
        let status = replacer
            .submit(slot, &admission.grant, admission.submit)
            .map_err(submit::refusal)?;
        let view = match replacer.accepted(slot, &original).await {
            Ok(view) => view,
            Err(refused) => {
                return Err(submit::refusal(
                    replacer.accept_refused(&original).unwrap_or(refused),
                ))
            }
        };
        let status = match status {
            // The accepted record answers; read the status it now has.
            crate::session_runtime::replace::ReplaceStatus::Finished(_) => status,
            _ => replacer.status(slot, &original),
        };
        guard.check(peer)?;
        self.notify_changed();
        Ok(submit::live_record(
            &command.operation_id,
            &submit::Named::of(command),
            &view,
            &status,
        ))
    }
}
