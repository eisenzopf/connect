//! One claimed appearance for either an ordinary control or a correlated
//! peer response. The v3 chart proposes a journal effect. Only the outer
//! writer can publish the new appearance after commit.
use super::*;
use connect_orchestration::typed::{
    invitation::{propose, Decision},
    participant_appearance::{Event, GuardValues, ParticipantAppearance},
};

/// A source-free appearance uses its own presence, never an earlier issue.
/// A missing or stale issuer on a named issue is a denial, not an invitation
/// to fall back to that path.
pub(super) struct Original {
    pub(super) source: String,
    pub(super) issuer: String,
}

pub(super) fn original(
    c: &Connection,
    actor: &Actor,
    request: &Request,
    own: &connect_protocol::membership::MemberView,
) -> Result<Option<Original>> {
    let row = c
        .query_row(
            "SELECT p.source_id, i.id
         FROM pending_session_invitations p
         LEFT JOIN session_invitation_sources s ON s.id=p.source_id
            AND s.session_id=p.session_id AND s.conversation_id=?4
         LEFT JOIN participants a ON a.conversation_id=s.conversation_id
            AND a.tenant_id=s.tenant_id AND a.participant_id=s.from_participant_id
            AND a.identity_id=s.owner_id AND a.membership_epoch=s.from_epoch AND a.active=1
         LEFT JOIN identities i ON i.id=a.identity_id AND i.tenant_id=s.tenant_id AND i.revoked=0
         WHERE p.session_id=?1 AND p.participant_id=?2 AND p.membership_epoch=?3",
            params![
                request.session_id,
                own.participant_id,
                own.membership_epoch,
                request.conversation_id
            ],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    row.map(|(source, issuer)| {
        let issuer = issuer
            .filter(|id| actor.permits_recipient(id))
            .ok_or_else(Error::forbidden)?;
        Ok(Original { source, issuer })
    })
    .transpose()
}

pub(crate) enum Response<'a> {
    Accept(&'a Value),
    Reject { code: u64, reason: &'a str },
}

impl<'a> Response<'a> {
    pub(super) fn command(r: &'a Request) -> Result<Self> {
        match &r.action {
            Action::Accept { capabilities } => Ok(Self::Accept(capabilities)),
            Action::Reject {
                reason_code,
                reason,
            } => Ok(Self::Reject {
                code: *reason_code,
                reason,
            }),
            _ => Err(Error::forbidden()),
        }
    }

    pub(crate) fn apply(
        self,
        c: &Connection,
        actor: &Actor,
        current: &SessionView,
        pid: &str,
        epoch: u64,
        original: bool,
        source: Option<&str>,
    ) -> Result<&'static str> {
        let (event, scope) = match &self {
            Self::Accept(_) => (Event::SessionAccept, "session.accept"),
            Self::Reject { .. } => (Event::SessionReject, "session.reject"),
        };
        let guards = GuardValues {
            fact_current_authority: actor.expires_at > crate::now() && actor.permits(scope),
            event_invite_matches_fact_invite: original && epoch != 0,
            ..Default::default()
        };
        let intent = propose(ParticipantAppearance::Invited, event, &guards).map_err(|_| {
            if guards.fact_current_authority {
                conflict()
            } else {
                Error::forbidden()
            }
        })?;
        let sid = &current.id;
        let claim = |state: &str| {
            let changed = c
                .execute(
                    "UPDATE session_participants SET state=?1
                 WHERE session_id=?2 AND conversation_id=?3 AND participant_id=?4
                   AND membership_epoch=?5 AND state='invited'
                   AND (SELECT t.source_id FROM session_invitation_targets t
                        WHERE t.session_id=?2 AND t.participant_id=?4 AND t.membership_epoch=?5
                        ORDER BY t.invitation_k DESC LIMIT 1) IS ?6",
                    params![state, sid, current.conversation_id, pid, epoch, source],
                )
                .map_err(|_| Error::storage())?;
            if changed != 1 {
                return Err(conflict());
            }
            Ok(())
        };
        match (intent, self) {
            (Decision::Accept, Self::Accept(capabilities)) => {
                if !supports(offered(current)?, capabilities, &current.media) {
                    return Err(unsupported());
                }
                claim("present")?;
                set_caps(c, sid, pid, epoch, capabilities)?;
                if current.state == "invited" {
                    let changed = c
                        .execute(
                            "UPDATE sessions SET state='accepted' WHERE id=?1 AND state='invited'",
                            [sid],
                        )
                        .map_err(|_| Error::storage())?;
                    if changed != 1 {
                        return Err(conflict());
                    }
                }
                Ok("accept")
            }
            (Decision::Reject, Self::Reject { code, reason }) => {
                claim("left")?;
                retire_connections(c, sid, pid, epoch)?;
                let remains:bool=c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_participants sp
                        JOIN participants p ON p.participant_id=sp.participant_id
                         AND p.membership_epoch=sp.membership_epoch AND p.active=1
                        WHERE sp.session_id=?1 AND sp.state IN ('invited','joining','present')
                         AND p.identity_id<>(SELECT owner_id FROM audience_resources WHERE kind='session' AND id=?1))",
                    [sid],|row|row.get(0)).map_err(|_|Error::storage())?;
                if !remains {
                    write_terminal(c, sid, "rejected", reason, Some(code))?;
                }
                Ok("reject")
            }
            _ => Err(Error::storage()),
        }
    }
}
