//! Bridge an immutable provider observation into the owning Session command.
//! The same observation, operation ID and observed topology are used across
//! uncertainty. Another person can join between the answer and its acceptance.
//! Naming the issuer lets the Session owner accept this invitation then too.
use super::*;

impl Store {
    pub(super) fn public_answer(
        &self,
        capture: &InitialTelephoneAnswerCapture,
        media: Arc<InitialTelephoneMediaOrigin>,
        revision: u64,
    ) -> Result<InitialTelephoneAnswerRecorded> {
        let signal = &capture.signal;
        let origin = signal.origin();
        let s = &origin.source;
        if s.is_private_candidate() {
            return Err(Error::forbidden());
        }
        let operation_id = format!("answer_{}", origin.record);
        let accepted = (|| {
            let (credential, identity) = {
                let c = self.connection()?;
                let (endpoint, _, _) = origin.current(self, &c)?;
                if endpoint.identity_id != s.target.identity_id {
                    return Err(Error::forbidden());
                }
                (endpoint.credential_id, endpoint.identity_id)
            };
            self.run_routed_receipt(
                &credential,
                session_control::Request {
                    operation_id: operation_id.clone(),
                    conversation_id: s.conversation_id.clone(),
                    session_id: s.session_id.clone(),
                    by_participant: Some(s.target.participant_id.clone()),
                    expected_revision: Some(revision),
                    action: session_control::Action::Accept {
                        capabilities: json!({"audio":[capture.codec]}),
                    },
                },
                Some(identity),
            )
        })();
        if let Err(error) = &accepted {
            // A transport/storage failure is not a negative receipt.
            if matches!(
                error.code.as_str(),
                "authority-busy"
                    | "busy"
                    | "storage"
                    | "storage-error"
                    | "storage-unavailable"
                    | "timeout"
                    | "unavailable"
                    | "outcome-unknown"
            ) {
                return Err(Error::new(
                    &error.code,
                    "Session acceptance has no confirmed receipt",
                ));
            }
        }
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                historical(self, &c, signal)?;
                current_scopes(&c, origin, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = historical(self, &tx, signal)?;
        if !self.authority_covers(&held, &current_scopes(&tx, origin, true)?) {
            return Err(Error::forbidden());
        }
        let prior:Option<bool>=crate::authority_facts::row(&tx,
            "SELECT accepted FROM issued_initial_telephone_answers WHERE operation_record_id=?1 AND observation_json=?2 AND observed_topology=?3 AND retired_at IS NULL",
            params![origin.record,capture.observation,revision],|r|r.get(0))?;
        let committed = prior.ok_or_else(Error::forbidden)?;
        if !committed {
            if let Err(error) = accepted {
                if let Some(root) = sip::parent(&tx, &origin.record)? {
                    if row.record.state == OperationState::Preparing {
                        sip::commit(self, tx, &root, PrivateAction::Reject)?;
                    }
                    return Ok(InitialTelephoneAnswerRecorded {
                        media: None,
                        problem: Some(error.code),
                    });
                }
                if !row.record.state.terminal() && row.record.state != OperationState::Unknown {
                    rows::change(&tx, &row, OperationState::Unknown, None, self)?;
                }
                tx.execute("UPDATE connections SET state='unknown',revision=revision+1 WHERE id=?1 AND state='preparing'",[&origin.connection]).map_err(|_|Error::storage())?;
                tx.commit().map_err(|_| Error::storage())?;
                return Ok(InitialTelephoneAnswerRecorded {
                    media: None,
                    problem: Some(error.code),
                });
            }
            if row.record.cancel_requested
                || !matches!(
                    row.record.state,
                    OperationState::Accepted | OperationState::Preparing
                )
                || crate::now() >= origin.expires_at
            {
                return Err(Error::forbidden());
            }
            let current = crate::runtime_membership::adapters::require(
                &tx,
                &s.session_id,
                &s.target.participant_id,
                s.target.membership_epoch,
            )?;
            if current.identity != s.target.identity_id {
                return Err(Error::forbidden());
            }
            if let Some(root) = sip::parent(&tx, &origin.record)? {
                sip::commit(self, tx, &root, PrivateAction::Accept(operation_id))?;
                return Ok(InitialTelephoneAnswerRecorded {
                    media: Some(media),
                    problem: None,
                });
            }
            tx.execute("UPDATE initial_telephone_answers SET accepted=1,acceptance_record_id=?2,acceptance_kind='public-session' WHERE operation_record_id=?1",
                params![origin.record,operation_id]).map_err(|_|Error::storage())?;
            crate::transitions::effects::touch(&tx, &origin.record, self)?;
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(InitialTelephoneAnswerRecorded {
            media: Some(media),
            problem: None,
        })
    }
}
