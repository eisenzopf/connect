//! Server-owned observations resolve original invitation slots. No caller
//! operation ID, ordinary command dispatch, media proof or response IO is used.
use super::*;
use connect_protocol::session_control::{validate_capabilities, SessionView};
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SessionInvitationDecision {
    Accept {
        by_participant: Option<String>,
        capabilities: Value,
    },
    Reject {
        by_participant: Option<String>,
        reason_code: u64,
        reason: String,
    },
}
impl std::fmt::Debug for SessionInvitationDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionInvitationDecision(redacted)")
    }
}
impl SessionInvitationDecision {
    fn validate(&self, source: &SessionInvitationSource) -> Result<()> {
        let by = match self {
            Self::Accept {
                by_participant,
                capabilities,
            } => {
                validate_capabilities(capabilities)?;
                by_participant
            }
            Self::Reject {
                by_participant,
                reason_code,
                reason,
            } => {
                if *reason_code > 65535
                    || reason.len() > 256
                    || reason.chars().any(char::is_control)
                {
                    return Err(Error::new(
                        "invalid-request",
                        "Invalid Session invitation decision",
                    ));
                }
                by_participant
            }
        };
        if by.as_ref().is_some_and(|p| p != &source.participant) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn permission(&self) -> &'static str {
        match self {
            Self::Accept { .. } => "session.accept",
            Self::Reject { .. } => "session.reject",
        }
    }
}
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionInvitationDecisionClaim {
    pub source: SessionInvitationSource,
    pub decision: SessionInvitationDecision,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionInvitationDecisionOutcome {
    pub invitation_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub decision: SessionInvitationDecision,
    pub session: SessionView,
    pub resolved_at: i64,
}
impl std::fmt::Debug for SessionInvitationDecisionOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionInvitationDecisionOutcome(redacted)")
    }
}
fn saved(
    c: &Connection,
    claim: &SessionInvitationDecisionClaim,
) -> Result<Option<SessionInvitationDecisionOutcome>> {
    let row:Option<(String,String)>=c.query_row("SELECT decision_json,outcome_json FROM session_invitation_decisions WHERE source_id=?1 AND participant_id=?2 AND membership_epoch=?3",params![claim.source.source,claim.source.participant,claim.source.epoch],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
    row.map(|(input, outcome)| {
        let original: SessionInvitationDecision =
            serde_json::from_str(&input).map_err(|_| Error::storage())?;
        if original != claim.decision {
            return Err(Error::new(
                "conflict",
                "Original invitation decision differs",
            ));
        }
        serde_json::from_str(&outcome).map_err(|_| Error::storage())
    })
    .transpose()
}
pub(crate) fn scopes(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    claim: &SessionInvitationDecisionClaim,
) -> Result<Vec<AuthorityScope>> {
    authorize(store, c, actor, claim).map(|proof| proof.scopes)
}

struct Authorized {
    scopes: Vec<AuthorityScope>,
    original: Option<SessionInvitationDecisionOutcome>,
    metadata: SessionInvitationMetadata,
    projection: Option<Arc<crate::session_control::SessionProjection>>,
}

// A preflight and the writer each need their own current authorization.
// Keep its answer only for the duration of that same read or transaction.
fn authorize(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    claim: &SessionInvitationDecisionClaim,
) -> Result<Authorized> {
    let source = &claim.source;
    if !source.owner.current() || source.runtime != store.runtime_epoch {
        return Err(Error::forbidden());
    }
    claim.decision.validate(source)?;
    actor.require(claim.decision.permission())?;
    let (original, metadata, mut scopes, projection) = match pending(actor, source)? {
        Some((live, scopes)) => (None, live.metadata, scopes, Some(live.projection)),
        None => {
            let original = saved(c, claim)?;
            let (metadata, scopes) = metadata_state(c, actor, source, original.is_some())?;
            (original, metadata, scopes, None)
        }
    };
    scopes.push(AuthorityScope::conversation(
        &metadata.conversation_id,
        AuthorityMode::Write,
    )?);
    Ok(Authorized {
        scopes: AuthorityScope::merged(&scopes)?,
        original,
        metadata,
        projection,
    })
}
impl Store {
    /// Apply a verified owned exchange observation under fresh exact source,
    /// named action, membership and physical credential/Device/key authority.
    /// Only the dedicated peer claim is accepted; Binding and command proofs
    /// cannot be substituted. The transport must verify its scoped waiter first.
    pub fn apply_session_invitation_decision(
        &self,
        credential: &str,
        claim: SessionInvitationDecisionClaim,
        peer: &crate::PeerAuthorityGuard,
        physical_current: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<SessionInvitationDecisionOutcome> {
        self.require_runtime_owner()?;
        if !physical_current() {
            return Err(Error::forbidden());
        }
        if !matches!(&peer.request.command,crate::PeerCommand::SessionInvitationDecision(exact) if exact==&claim)
        {
            return Err(Error::forbidden());
        }
        // Admission already owns the exact decision's Conversation Write.
        // Pin that original proof to SQL; retain all source/physical/coverage
        // checks below, and never acquire or upgrade authority in this method.
        let mut c = self.connection_with_authority(Self::peer_scopes(peer))?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        if !physical_current() {
            return Err(Error::forbidden());
        }
        self.require_peer_source(&tx, peer, credential)?;
        let actor = crate::identity::actor_from_connection(&tx, credential)?;
        let authorized = authorize(self, &tx, &actor, &claim)?;
        if !self.authority_covers(Self::peer_scopes(peer), &authorized.scopes) {
            return Err(Error::forbidden());
        }
        if let Some(original) = authorized.original {
            if !physical_current() {
                return Err(Error::forbidden());
            }
            self.require_peer_source(&tx, peer, credential)?;
            return Ok(original);
        }
        let metadata = authorized.metadata;
        let cid = &metadata.conversation_id;
        let sid = &metadata.session_id;
        self.require_open_session_turn(sid)?;
        let cold;
        let current = if let Some(live) = &authorized.projection {
            &live.session
        } else {
            cold = crate::session_control::view(&tx, cid, sid)?;
            &cold
        };
        if current.topology_revision >= 9_007_199_254_740_991 {
            return Err(Error::new("conflict", "Session revision exhausted"));
        }
        use crate::session_control::reply::Response;
        let response = match &claim.decision {
            SessionInvitationDecision::Accept { capabilities, .. } => {
                if current.capabilities_offer.is_none() {
                    return Err(Error::forbidden());
                }
                Response::Accept(capabilities)
            }
            SessionInvitationDecision::Reject {
                reason_code,
                reason,
                ..
            } => Response::Reject {
                code: *reason_code,
                reason,
            },
        };
        let action = response.apply(
            &tx,
            &actor,
            current,
            &claim.source.participant,
            claim.source.epoch,
            metadata.invitation_id == claim.source.source
                && metadata.target_participant_id == claim.source.participant
                && metadata.target_membership_epoch == claim.source.epoch,
            Some(&claim.source.source),
        )?;
        let resolved_at = crate::now();
        tx.execute(
            "UPDATE sessions SET topology_revision=topology_revision+1,updated_at=?2 WHERE id=?1",
            params![sid, resolved_at],
        )
        .map_err(|_| Error::storage())?;
        let session = crate::session_control::view(&tx, cid, sid)?;
        crate::session_control::emit_invitation_decision(&tx, cid, sid, action, &session, self)?;
        let outcome = SessionInvitationDecisionOutcome {
            invitation_id: claim.source.source.clone(),
            participant_id: claim.source.participant.clone(),
            membership_epoch: claim.source.epoch,
            decision: claim.decision.clone(),
            session,
            resolved_at,
        };
        tx.execute(
            "INSERT INTO session_invitation_decisions VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                claim.source.source,
                claim.source.participant,
                claim.source.epoch,
                crate::provisioning::canonical_json(
                    &serde_json::to_value(&claim.decision).map_err(|_| Error::storage())?
                )?,
                serde_json::to_string(&outcome).map_err(|_| Error::storage())?,
                resolved_at
            ],
        )
        .map_err(|_| Error::storage())?;
        if !physical_current() {
            return Err(Error::forbidden());
        }
        self.require_peer_source(&tx, peer, credential)?;
        tx.commit().map_err(|_| Error::storage())?;
        if claim.source.owner.memberships.installed() {
            self.authority_writer_boundary
                .committed_invitation(publication::Publication::decision(outcome.clone()));
        }
        Ok(outcome)
    }
}
