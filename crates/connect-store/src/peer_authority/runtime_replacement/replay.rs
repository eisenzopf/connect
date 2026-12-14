//! Command replay requires connection.replace on the exact original audience.
//! It is distinct from operation.get and cannot authorize new media work.
use super::*;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

impl RuntimeReplacement {
    pub(super) fn check_replay(
        &self,
        store: &Store,
        c: &Connection,
        meta: &CredentialMetadata,
        command: &TransitionCommand,
    ) -> Result<Option<Generation>> {
        meta.actor.require("connection.replace")?;
        command.clone().normalize()?;
        if self.target.is_some()
            || self.record.is_empty()
            || command.operation_id != self.operation
            || command.conversation_id != self.conversation
            || command.session_id != self.session
            || command.connection_id.as_deref() != Some(self.source.as_str())
            || !matches!(&command.intent, TransitionIntent::Replace {retained_connid, candidate_connid, ..}
                if retained_connid == &self.retained && candidate_connid == &self.candidate)
        {
            return Err(Error::forbidden());
        }
        self.original(store, c, meta)
    }
}

impl Store {
    pub fn admit_runtime_replay_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        original: &RuntimeReplacement,
    ) -> Result<PeerAuthorityGuard> {
        if !credential_witness::controller(&request.command) {
            return Err(Error::forbidden());
        }
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(Subject::Original(original)),
        )
    }

    pub fn admit_runtime_replay(
        &self,
        credential: &str,
        expires_at: i64,
        command: &TransitionCommand,
        original: &RuntimeReplacement,
        wait: &AuthorityWait,
    ) -> Result<RuntimeOperationGuard> {
        self.admit_runtime_read(credential, expires_at, original, wait, false, |c, meta| {
            original.check_replay(self, c, meta, command)
        })
    }
}
