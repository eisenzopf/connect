//! The server's own end of a consultation whose agent or consultant is gone.
//! No operation is admitted, so nobody can cancel, repeat or block it, and it
//! uses nobody's credential. It is recorded after Core has restored the call:
//! the audio never waits for the journal.
use super::*;
use crate::transitions::private_execution as execution;
use crate::{NativeReturnRead, NativeReturnSelection};

/// One plan that was checked against the present connections and rights.
pub struct ConsultationEndAttempt {
    selection: NativeReturnSelection,
    plan: serde_json::Value,
}
/// The call is restored. This only allows that to be recorded.
pub struct ConsultationEndApplied {
    owner: Weak<crate::InstallationOwnership>,
    runtime: String,
    consultation: String,
    end: execution::End,
    metadata: connect_protocol::native_audience::AudienceMetadata,
}
impl std::fmt::Debug for ConsultationEndAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConsultationEndAttempt(redacted)")
    }
}
impl std::fmt::Debug for ConsultationEndApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConsultationEndApplied(redacted)")
    }
}
impl ConsultationEndAttempt {
    /// Only what Core reported after it restored the audience.
    pub fn applied(
        self,
        observation: serde_json::Value,
        metadata: connect_protocol::native_audience::AudienceMetadata,
    ) -> Result<ConsultationEndApplied> {
        let observation = custody::restored(&self.plan, &observation, &metadata)?;
        let origin = &self.selection.origin;
        Ok(ConsultationEndApplied {
            owner: origin.owner.clone(),
            runtime: origin.runtime.clone(),
            consultation: origin.consultation_record_id().into(),
            end: execution::End {
                plan: crate::provisioning::canonical_json(&self.plan)?,
                selection: crate::provisioning::canonical_json(&self.selection.snapshot())?,
                observation,
            },
            metadata,
        })
    }
}

impl Store {
    /// Take the consulted person's private connection its right to hear and
    /// speak, and let in no later one. Its adapter then closes the route.
    /// Returns the port that has to disappear, if there ever was one.
    pub fn withdraw_consulted_connection(&self, consultation: &str) -> Result<Option<String>> {
        execution::candidate::withdraw(&*self.require_runtime_owner()?, consultation)
    }

    /// What the server needs to restore the call of this consultation until
    /// `until`. `None` once somebody's return or a handoff has ended it.
    pub fn consultation_end_origin(
        &self,
        consultation: &str,
        until: i64,
    ) -> Result<Option<NativeConsultationReturnOrigin>> {
        let owner = self.require_runtime_owner()?;
        let c = self.connection()?;
        let context = match target(&c, self, consultation) {
            Ok(context) => context,
            Err(error) if error.code == "conflict" => return Ok(None),
            Err(error) => return Err(error),
        };
        // Imported history has no signed record that could carry the end.
        if !context.mounted() {
            return Err(Error::forbidden());
        }
        // Somebody's return or a handoff is switching now. Its result decides.
        if execution::standing::recorded(&c, consultation)?
            == Some(execution::standing::Floor::Restoring)
        {
            return Err(Error::new(
                "authority-busy",
                "The consultation is being ended by another change",
            ));
        }
        let record = format!("consultation-end-{consultation}");
        Ok(Some(NativeConsultationReturnOrigin {
            owner: Arc::downgrade(&owner),
            runtime: self.runtime_epoch().into(),
            by: Restorer::Server,
            request: TransitionRequest {
                operation_id: record.clone(),
                conversation_id: context.conversation,
                session_id: context.session,
                connection_id: Some(context.primary),
                expected_revision: 0,
                expires_at: until,
                intent: TransitionIntent::ConsultReturn {
                    consultation_record_id: consultation.into(),
                    retained_connid: context.remote,
                },
                payload_extensions: Default::default(),
            },
            record,
        }))
    }

    /// The recorded state of the consultation that the server is ending.
    pub fn ended_consultation(&self, consultation: &str) -> Result<OperationRecord> {
        self.require_runtime_owner()?;
        let c = self.connection()?;
        let row = rows::by_record(&c, consultation)?;
        if row.record.command_type != "session.consult" {
            return Err(Error::forbidden());
        }
        Ok(row.record)
    }

    /// Check one plan under the read that planned it. The same read then
    /// covers the change in Core.
    pub fn admit_consultation_end(
        &self,
        read: NativeReturnRead,
        plan: serde_json::Value,
    ) -> Result<(ConsultationEndAttempt, NativeReturnRead)> {
        let selection = read.selection().clone();
        if !selection.origin.server() {
            return Err(Error::forbidden());
        }
        {
            let c = self.connection()?;
            // Shut off first and restore second. Core's plan names everyone
            // whom Core still connects, and it has to match the selection.
            let consultation = selection.origin.consultation_record_id();
            let (consulted, _) = selection.origin.captured(self, &c)?;
            if !execution::candidate::shut_off(&*self.require_runtime_owner()?, consultation)?
                || selection.selects(&consulted)
            {
                return Err(conflict());
            }
            selection.validate_plan(self, &c, &plan)?;
        }
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok((ConsultationEndAttempt { selection, plan }, read))
    }

    /// The locks for recording the end: like a return, it changes what
    /// the readers of this conversation may use.
    pub(crate) fn consultation_end_scopes(
        &self,
        c: &Connection,
        consultation: &str,
    ) -> Result<Vec<crate::AuthorityScope>> {
        let row = rows::by_record(c, consultation)?;
        if row.record.command_type != "session.consult"
            || native_control::admission(c, consultation)?.is_none()
        {
            return Err(Error::forbidden());
        }
        let conversation = row
            .record
            .conversation_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        crate::AuthorityScope::merged(&[
            crate::AuthorityScope::identity(&row.owner, crate::AuthorityMode::Read)?,
            crate::AuthorityScope::conversation(conversation, crate::AuthorityMode::Write)?,
        ])
    }

    /// Record the restored call. It says only what already happened, so it is
    /// refused for nobody's rights. A repetition changes nothing.
    pub fn record_consultation_ended(&self, receipt: &ConsultationEndApplied) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let id = &receipt.consultation;
        let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(5));
        let c = self.try_connection_with_wait(&wait)?;
        let scopes = self.consultation_end_scopes(&c, id)?;
        let (held, mut c) = self.return_writer_authority(c, &scopes, || {
            Some(crate::AuthorityWait::new(
                crate::authority_fences::DEFAULT_WAIT,
            ))
        })?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, id)?;
        if !self.authority_covers(&held, &self.consultation_end_scopes(&tx, id)?) {
            return Err(Error::forbidden());
        }
        admission::require_row(self, &held, &row)?;
        let session = row.record.session_id.ok_or_else(Error::storage)?;
        match execution::floor::server_end(&tx, id)? {
            Some(observation) if observation == receipt.end.observation => {}
            Some(_) => return Err(conflict()),
            None => {
                let pending =
                    execution::ended(self, &tx, id, receipt.end.clone(), &receipt.metadata)?;
                if pending.is_none() {
                    return Err(Error::storage());
                }
                execution::commit(self, tx, pending)?;
            }
        }
        owner
            .session_offers
            .release_private_moves(&session, Some(id));
        Ok(())
    }
}
