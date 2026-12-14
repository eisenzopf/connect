//! The operation savepoint prepares these facts. Only the outer writer
//! can publish them to the pending generation after durable confirmation.
use super::*;
use std::collections::HashMap;

pub(crate) struct Publication {
    receipt: Arc<SessionInvitationResolution>,
    /// Only the targets inserted by the cancellation statement.
    cancelled: HashMap<String, (String, u64)>,
}

impl Publication {
    pub(super) fn decision(outcome: decisions::SessionInvitationDecisionOutcome) -> Box<Self> {
        Box::new(Self {
            receipt: Arc::new(SessionInvitationResolution::Decided(Box::new(outcome))),
            cancelled: HashMap::new(),
        })
    }

    pub(super) fn cancelled(
        value: SessionInvitationCancellation,
        cancelled: HashMap<String, (String, u64)>,
    ) -> Box<Self> {
        Box::new(Self {
            receipt: Arc::new(SessionInvitationResolution::Cancelled(value)),
            cancelled,
        })
    }

    pub(crate) fn session(&self) -> &str {
        match self.receipt.as_ref() {
            SessionInvitationResolution::Decided(d) => &d.session.id,
            SessionInvitationResolution::Cancelled(c) => &c.session_id,
        }
    }

    pub(crate) fn result(
        &self,
        source: &str,
        participant: &str,
        epoch: u64,
    ) -> Option<Arc<SessionInvitationResolution>> {
        let exact = match self.receipt.as_ref() {
            SessionInvitationResolution::Decided(d) => {
                d.invitation_id == source
                    && d.participant_id == participant
                    && d.membership_epoch == epoch
            }
            SessionInvitationResolution::Cancelled(_) => self
                .cancelled
                .get(participant)
                .is_some_and(|(id, original)| id == source && *original == epoch),
        };
        exact.then(|| self.receipt.clone())
    }
}
