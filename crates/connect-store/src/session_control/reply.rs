//! One claimed appearance for either an ordinary control or a correlated
//! peer response. The v3 chart proposes a journal effect. Only the outer
//! writer can publish the new appearance after commit.
use super::*;
use connect_orchestration::typed::{
    invitation::{propose, Decision},
    participant_appearance::{Event, GuardValues, ParticipantAppearance},
};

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
                   AND membership_epoch=?5 AND state='invited'",
                    params![state, sid, current.conversation_id, pid, epoch],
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
