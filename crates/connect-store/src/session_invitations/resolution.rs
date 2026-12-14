//! A pending source can disappear before or after its physical request.
//! Resolve the original target exactly once. An absent receipt gives no
//! reason to send a cancellation or to accept a late physical response.
use super::decisions::SessionInvitationDecisionOutcome;
use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionInvitationResolution {
    Cancelled(SessionInvitationCancellation),
    Decided(Box<SessionInvitationDecisionOutcome>),
}

impl Store {
    /// Internal delivery metadata only. Actual IO still requires the
    /// current read of the caller or target on its own physical route.
    pub fn session_invitation_resolution(
        &self,
        source: &SessionInvitationSource,
    ) -> Result<Option<SessionInvitationResolution>> {
        let owner = self.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &source.owner) || source.runtime != self.runtime_epoch {
            return Err(Error::forbidden());
        }
        let c = self.connection()?;
        let mut query = c.prepare(
            "SELECT s.conversation_id,s.session_id,c.by_participant_id,c.by_membership_epoch,
                    c.reason_code,c.reason,c.cancelled_at,d.outcome_json,d.decision_json,d.created_at
             FROM session_invitation_targets t
             JOIN session_invitation_sources s ON s.id=t.source_id AND s.session_id=t.session_id
             LEFT JOIN session_invitation_cancellations c ON c.source_id=t.source_id
                 AND c.participant_id=t.participant_id AND c.membership_epoch=t.membership_epoch
             LEFT JOIN session_invitation_decisions d ON d.source_id=t.source_id
                 AND d.participant_id=t.participant_id AND d.membership_epoch=t.membership_epoch
             WHERE t.source_id=?1 AND t.participant_id=?2 AND t.membership_epoch=?3 AND t.identity_id=?4"
        ).map_err(|_| Error::storage())?;
        let mut rows = query
            .query(params![
                source.source,
                source.participant,
                source.epoch,
                source.identity
            ])
            .map_err(|_| Error::storage())?;
        let row = rows
            .next()
            .map_err(|_| Error::storage())?
            .ok_or_else(Error::forbidden)?;
        let actor: Option<String> = row.get(2).map_err(|_| Error::storage())?;
        let outcome: Option<String> = row.get(7).map_err(|_| Error::storage())?;
        let conversation_id: String = row.get(0).map_err(|_| Error::storage())?;
        let session_id: String = row.get(1).map_err(|_| Error::storage())?;
        match (actor, outcome) {
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(Error::storage()),
            (Some(by_participant_id), None) => Ok(Some(SessionInvitationResolution::Cancelled(
                SessionInvitationCancellation {
                    conversation_id,
                    session_id,
                    by_participant_id,
                    by_membership_epoch: row.get(3).map_err(|_| Error::storage())?,
                    reason_code: row.get(4).map_err(|_| Error::storage())?,
                    reason: row.get(5).map_err(|_| Error::storage())?,
                    cancelled_at: row.get(6).map_err(|_| Error::storage())?,
                },
            ))),
            (None, Some(raw)) => {
                let decision = parse_outcome(
                    &raw,
                    &source.source,
                    &source.participant,
                    source.epoch,
                    &conversation_id,
                    &session_id,
                )?;
                let input: String = row.get(8).map_err(|_| Error::storage())?;
                let at: i64 = row.get(9).map_err(|_| Error::storage())?;
                if decision.resolved_at != at
                    || decision.decision
                        != serde_json::from_str::<decisions::SessionInvitationDecision>(&input)
                            .map_err(|_| Error::storage())?
                {
                    return Err(Error::storage());
                }
                Ok(Some(SessionInvitationResolution::Decided(Box::new(
                    decision,
                ))))
            }
        }
    }
}

pub(super) fn parse_outcome(
    raw: &str,
    invitation: &str,
    participant: &str,
    epoch: u64,
    conversation: &str,
    session: &str,
) -> Result<SessionInvitationDecisionOutcome> {
    let decision: SessionInvitationDecisionOutcome =
        serde_json::from_str(raw).map_err(|_| Error::storage())?;
    if decision.invitation_id != invitation
        || decision.participant_id != participant
        || decision.membership_epoch != epoch
        || decision.session.id != session
        || decision.session.conversation_id != conversation
    {
        return Err(Error::storage());
    }
    Ok(decision)
}
