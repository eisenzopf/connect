//! Durable setup identity outlives callback listeners and process-local media.
use super::grants::journal;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait, Store};
use connect_protocol::{tasks::GrantDefinition, Error, Result};
use rusqlite::TransactionBehavior;

impl Store {
    /// Reserve one original protected call setup for an accepted task session.
    /// This is trusted composition, not a model operation or provider dispatch.
    /// Losing the listener never authorizes replacement of this intent. A new
    /// voice leg may continue the same task and conversation with a new session.
    pub fn register_vapi_task_session_setup(
        &self,
        credential: &str,
        definition: &GrantDefinition,
        session: &str,
        expected: &crate::VapiSessionRoute,
    ) -> Result<()> {
        // A nonce is installation-wide. Serialize a colliding intent even
        // when it names another otherwise independent Conversation.
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let authority = self.stable_authority(&wait, || {
            let c = self.connection()?;
            let mut scopes = crate::authority_admission::conversation_scopes(
                &c,
                &expected.conversation_id,
                AuthorityMode::Write,
            )?;
            scopes.push(AuthorityScope::record(
                &definition.binding.external_id,
                AuthorityMode::Write,
            )?);
            Ok(scopes)
        })?;
        let mut c = self.connection_with_authority(&authority)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let active = crate::runtime_membership::adapters::live(&tx, session)?;
        self.require_runtime_conversations(
            &tx,
            &authority,
            std::slice::from_ref(&active.session.conversation_id),
        )?;

        let now = crate::now();
        let (actor, task) = super::media_setup::check_definition(
            &tx, credential, definition, session, expected, now,
        )?;
        let index = journal::index(&tx).ok_or_else(Error::storage)?;
        index.require_available(session, &definition.binding.external_id)?;
        let tx = crate::artifacts::Transaction::new(self, tx);
        journal::stage(
            self,
            &tx,
            &actor,
            &task,
            now,
            journal::Change::ProviderCall {
                session: session.into(),
                definition: definition.clone(),
                dispatched: false,
            },
        )?;
        tx.commit()
    }

    /// Trusted media composition checks this after authorizing the session route.
    /// A previously configured setup, including a legacy unknown-intent marker,
    /// cannot be replaced by an ordinary call when its listener is unavailable.
    /// Sessions without a configured tool setup retain their voice-only behavior.
    pub fn vapi_session_requires_task_setup(&self, session: &str) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
        bound.task_grants.protected(session)
    }
}
