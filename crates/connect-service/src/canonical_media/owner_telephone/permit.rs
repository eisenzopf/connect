//! The particular private Session attachment that the owner issued.
//! A transport can only lose this permit. Nothing here grants a new call.
use super::TelephoneMove;
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{AttachmentState, ConnectionId, MovePhase};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(super) struct Permit {
    pub(super) leg: Arc<TelephoneMove>,
    pub(super) stop: CancellationToken,
    pub(super) generation: u64,
}

impl Permit {
    pub(super) fn current(&self) -> Result<Arc<Runtime>> {
        self.current_at(None)
    }
    pub(super) fn current_at(
        &self,
        attempt: Option<&connect_session_runtime::CutAttempt>,
    ) -> Result<Arc<Runtime>> {
        self.check(attempt, false)
    }

    /// A new listener or speaker after admission must stop even a queued
    /// INVITE. Use the same Session read that validates this candidate.
    pub(super) fn before_invite(&self) -> Result<Arc<Runtime>> {
        self.check(None, true)
    }

    fn check(
        &self,
        attempt: Option<&connect_session_runtime::CutAttempt>,
        initial_invite: bool,
    ) -> Result<Arc<Runtime>> {
        let runtime = self.leg.current()?;
        let pair = &self.leg.pair;
        let id = ConnectionId::new(pair.candidate.as_str()).map_err(|_| Error::forbidden())?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let issued = owner.read(pair.slot, |s| {
            let Some(candidate) = s.attachment(&id) else { return false };
            let belongs = matches!(&candidate.state, AttachmentState::Candidate(original) if original == &pair.original);
            let issued = match attempt {
                None => matches!(s.phase(&pair.original), Some(MovePhase::Preparing)),
                Some(token)=>s.issued_cut(&pair.original)==Some(token),
            };
            issued && belongs
                && candidate.generation == self.generation
                && candidate.participant.as_str() == pair.source.origin.participant_id()
                && (!initial_invite
                    || (pair.phone_moves_alone_in(s).is_ok() && !pair.kept_listens(s)))
        });
        if self.stop.is_cancelled() || issued != Ok(true) {
            return Err(Error::forbidden());
        }
        Ok(runtime)
    }

    /// Expiry and revocation wake the original control without polling.
    pub(crate) async fn invalidated(&self) {
        use super::super::owner_revocation::withdrawn;
        tokio::select! {
            _ = self.leg.membership.invalidated() => {}
            _ = self.leg.pair.endpoint.invalidated() => {}
            _ = withdrawn(&self.leg.account.witness) => {}
            _ = withdrawn(&self.leg.pair.controller) => {}
        }
    }
}
