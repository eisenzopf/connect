//! The operation savepoint prepares these facts. Only the outer writer
//! can publish them to the pending generation after durable confirmation.
use super::*;
use std::collections::HashMap;

pub(crate) enum Publication {
    Issue(Issue),
    Resolved {
        receipt: Arc<SessionInvitationResolution>,
        /// Only the targets inserted by the cancellation statement.
        cancelled: HashMap<String, (String, u64)>,
    },
}

/// The vector belongs to the writer ticket only. Each original target
/// already has a slot on its Session; no second roster is retained.
pub(crate) struct Issue {
    pub(crate) source: String,
    pub(crate) created_at: i64,
    pub(crate) targets: Vec<MemberView>,
    pub(crate) offer: Arc<SessionInvitationOffer>,
    pub(crate) actor: String,
    pub(crate) epoch: u64,
    pub(crate) record: Option<Arc<str>>,
}

impl Publication {
    pub(crate) fn issue(
        source: String,
        created_at: i64,
        issuer: &MemberView,
        targets: Vec<MemberView>,
        offer: SessionInvitationOffer,
    ) -> Box<Self> {
        Box::new(Self::Issue(Issue {
            source,
            created_at,
            targets,
            offer: Arc::new(offer),
            actor: issuer.identity_id.clone(),
            epoch: issuer.membership_epoch,
            record: None,
        }))
    }

    /// The caller excludes rejected, replayed, delegated and task operations.
    /// Bind only the exact issuer recorded in the normalized control receipt.
    pub(crate) fn bind(
        mut self: Box<Self>,
        record: String,
        member: Option<(String, u64)>,
    ) -> Option<Box<Self>> {
        if let Self::Issue(issue) = self.as_mut() {
            let (participant, epoch) = member?;
            if participant != issue.offer.from_participant_id || epoch != issue.epoch {
                return None;
            }
            issue.record = Some(record.into());
        }
        Some(self)
    }

    pub(super) fn decision(outcome: decisions::SessionInvitationDecisionOutcome) -> Box<Self> {
        Box::new(Self::Resolved {
            receipt: Arc::new(SessionInvitationResolution::Decided(Box::new(outcome))),
            cancelled: HashMap::new(),
        })
    }

    pub(super) fn cancelled(
        value: SessionInvitationCancellation,
        cancelled: HashMap<String, (String, u64)>,
    ) -> Box<Self> {
        Box::new(Self::Resolved {
            receipt: Arc::new(SessionInvitationResolution::Cancelled(value)),
            cancelled,
        })
    }

    pub(crate) fn session(&self) -> &str {
        match self {
            Self::Issue(issue) => &issue.offer.session_id,
            Self::Resolved { receipt, .. } => match receipt.as_ref() {
                SessionInvitationResolution::Decided(d) => &d.session.id,
                SessionInvitationResolution::Cancelled(c) => &c.session_id,
            },
        }
    }

    pub(crate) fn result(
        &self,
        source: &str,
        participant: &str,
        epoch: u64,
    ) -> Option<Arc<SessionInvitationResolution>> {
        let Self::Resolved { receipt, cancelled } = self else {
            return None;
        };
        let exact = match receipt.as_ref() {
            SessionInvitationResolution::Decided(d) => {
                d.invitation_id == source
                    && d.participant_id == participant
                    && d.membership_epoch == epoch
            }
            SessionInvitationResolution::Cancelled(_) => cancelled
                .get(participant)
                .is_some_and(|(id, original)| id == source && *original == epoch),
        };
        exact.then(|| receipt.clone())
    }
}
