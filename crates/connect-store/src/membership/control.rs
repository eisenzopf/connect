//! Shared control admission and local effects; the ordinary engine owns commit.
use super::*;
use crate::{AuthorityMode, AuthorityScope};
#[derive(Clone)]
pub(crate) struct Origin {
    pub authority: &'static str,
    pub participant: Option<(String, u64)>,
}
pub(crate) fn cleanup_receipt(
    c: &Connection,
    actor: &Actor,
    request: &MembershipRequest,
) -> Result<bool> {
    if !matches!(
        request.change,
        MembershipAction::Leave {} | MembershipAction::Remove { .. }
    ) {
        return Ok(false);
    }
    let own = match audience::member(c, &actor.identity_id, &request.conversation_id, false) {
        Ok(member) => Some(member),
        Err(error) if error.code == "forbidden" => None,
        Err(error) => return Err(error),
    };
    let Some(own) = own else {
        return Ok(false);
    };
    if !matches!(&request.change, MembershipAction::Leave {})
        && !matches!(&request.change,MembershipAction::Remove{participant_id,..} if participant_id==&own.participant_id)
    {
        return Ok(false);
    }
    if let Some(index) = journal::index(c) {
        return index.cleanup(&own, &request.operation_id);
    }
    c.query_row("SELECT EXISTS(SELECT 1 FROM operations o JOIN operation_control_receipts x ON x.operation_record_id=o.record_id WHERE o.owner_id=?1 AND o.operation_id=?2 AND o.conversation_id=?3 AND o.state='completed' AND json_extract(o.intent_json,'$.op')='membership' AND x.actor_participant_id=?4 AND x.actor_membership_epoch=?5)",params![actor.identity_id,request.operation_id,request.conversation_id,own.participant_id,own.membership_epoch],|r|r.get(0)).map_err(|_|Error::storage())
}
pub(crate) fn origin(c: &Connection, actor: &Actor, request: &MembershipRequest) -> Result<Origin> {
    let current = match audience::member(c, &actor.identity_id, &request.conversation_id, true) {
        Ok(member) => Some(member),
        Err(error) if error.code == "forbidden" => None,
        Err(error) => return Err(error),
    };
    if let Some(member) = current {
        return Ok(Origin {
            authority: "member",
            participant: Some((member.participant_id, member.membership_epoch)),
        });
    }
    if cleanup_receipt(c, actor, request)? {
        let member = audience::member(c, &actor.identity_id, &request.conversation_id, false)?;
        return Ok(Origin {
            authority: "member",
            participant: Some((member.participant_id, member.membership_epoch)),
        });
    }
    if matches!(
        request.change,
        MembershipAction::Join { .. } | MembershipAction::Decline { .. }
    ) {
        return Ok(Origin {
            authority: "invitation",
            participant: None,
        });
    }
    if actor.permits("admin") {
        return Ok(Origin {
            authority: "administrator",
            participant: None,
        });
    }
    Err(Error::forbidden())
}
fn participant(c: &Connection, request: &MembershipRequest, id: &str) -> Result<String> {
    // Cleanup and replays can name retired appearances. They still require
    // the original room binding and a non-revoked, same-tenant identity.
    let (cid, who) = journal::appearance(c, id)?
        .filter(|(cid, _)| cid == &request.conversation_id)
        .ok_or_else(Error::forbidden)?;
    let member = audience::member(c, &who, &cid, false)?;
    if member.participant_id != id {
        return Err(Error::forbidden());
    }
    Ok(who)
}
pub(super) fn invitation_issuer(
    c: &Connection,
    request: &MembershipRequest,
    invitation_id: &str,
) -> Result<(InvitationView, String)> {
    if let Some(index) = journal::index(c) {
        return index.invitation(&request.conversation_id, invitation_id);
    }
    let issuer: String = c
        .query_row(
            "SELECT inviter_id FROM membership_invitations WHERE id=?1 AND conversation_id=?2",
            params![invitation_id, request.conversation_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::forbidden())?;
    Ok((
        invitation(c, invitation_id, &request.conversation_id)?,
        issuer,
    ))
}
pub(crate) fn resources(
    c: &Connection,
    actor: &Actor,
    request: &MembershipRequest,
) -> Result<Vec<String>> {
    authorize(c, actor, request)?;
    let mut result = vec![actor.identity_id.clone()];
    match &request.change {
        MembershipAction::Add {
            identity_id, kind, ..
        }
        | MembershipAction::Invite {
            identity_id, kind, ..
        } => {
            let person = crate::identity::directory::lookup(c, identity_id)?;
            if !actor.permits_recipient(identity_id)
                || person.revoked
                || person.tenant_id != journal::room(c, &request.conversation_id)?.tenant
                || person.kind != kind.as_str()
            {
                return Err(Error::forbidden());
            }
            result.push(identity_id.clone());
        }
        MembershipAction::Join { invitation_id }
        | MembershipAction::Decline { invitation_id }
        | MembershipAction::CancelInvitation { invitation_id } => {
            let (invite, issuer) = invitation_issuer(c, request, invitation_id)?;
            if !actor.permits_recipient(&invite.identity_id) {
                return Err(Error::forbidden());
            }
            result.push(invite.identity_id);
            let person = crate::identity::directory::lookup(c, &issuer)?;
            if person.revoked
                || person.tenant_id != journal::room(c, &request.conversation_id)?.tenant
            {
                return Err(Error::forbidden());
            }
        }
        MembershipAction::Remove { participant_id, .. }
        | MembershipAction::UpdateRole { participant_id, .. } => {
            result.push(participant(c, request, participant_id)?)
        }
        MembershipAction::ShareHistory {
            resources,
            participants,
            ..
        } => {
            for id in participants {
                result.push(participant(c, request, id)?);
            }
            for resource in resources {
                if let Some(id) = audience::source_owner(
                    c,
                    &request.conversation_id,
                    resource.kind,
                    &resource.id,
                )? {
                    result.push(id);
                }
            }
        }
        MembershipAction::RevokeHistoryShare { sharing_id } => {
            let (owner, targets) = if let Some(index) = journal::index(c) {
                index.share_scope(&request.conversation_id, sharing_id)?
            } else {
                let owner: String = c
                    .query_row(
                        "SELECT owner_id FROM history_shares WHERE id=?1 AND conversation_id=?2",
                        params![sharing_id, request.conversation_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|_| Error::storage())?
                    .ok_or_else(Error::forbidden)?;
                let mut st=c.prepare("SELECT DISTINCT p.identity_id FROM history_share_items x JOIN participants p ON p.participant_id=x.participant_id AND p.conversation_id=x.conversation_id WHERE x.sharing_id=?1").map_err(|_|Error::storage())?;
                let targets = st
                    .query_map([sharing_id], |r| r.get::<_, String>(0))
                    .map_err(|_| Error::storage())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|_| Error::storage())?;
                (owner, targets)
            };
            if owner != actor.identity_id && !actor.permits("admin") {
                return Err(Error::forbidden());
            }
            result.push(owner);
            result.extend(targets);
        }
        MembershipAction::Leave {} => (),
    }
    result.sort();
    result.dedup();
    if result.iter().any(|id| !actor.permits_recipient(id)) {
        return Err(Error::forbidden());
    }
    Ok(result)
}
pub(crate) fn scopes(
    c: &Connection,
    actor: &Actor,
    request: &MembershipRequest,
) -> Result<Vec<AuthorityScope>> {
    let mut normalized = request.clone();
    normalized.normalize()?;
    let resources = resources(c, actor, &normalized)?;
    let mut scopes = crate::authority_admission::conversation_scopes(
        c,
        &request.conversation_id,
        AuthorityMode::Write,
    )?;
    scopes.push(AuthorityScope::identity(
        &actor.identity_id,
        AuthorityMode::Write,
    )?);
    for identity in resources {
        scopes.push(AuthorityScope::identity(&identity, AuthorityMode::Write)?);
    }
    // Invitation source identity remains fenced even while its target is not a member.
    if let MembershipAction::Join { invitation_id }
    | MembershipAction::Decline { invitation_id }
    | MembershipAction::CancelInvitation { invitation_id } = &request.change
    {
        let (_, issuer) = invitation_issuer(c, request, invitation_id)?;
        scopes.push(AuthorityScope::identity(&issuer, AuthorityMode::Read)?);
    }
    // A name from another command still goes through the shared receipt /
    // operation namespace before staging any change.
    let exists = if let Some(index) = journal::index(c) {
        index.prior_member(&actor.identity_id, &request.operation_id)?
    } else {
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE owner_id=?1 AND operation_id=?2)",
            params![actor.identity_id, request.operation_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?
    };
    if exists {
        scopes.extend(crate::transitions::operation_source_scopes(
            c,
            actor,
            &crate::PeerOperationClaim {
                action: connect_protocol::transitions::OperationAction::Get {
                    operation_id: request.operation_id.clone(),
                },
                conversation_id: None,
                session_id: None,
                connection_id: None,
            },
            false,
        )?);
    }
    AuthorityScope::merged(&scopes)
}
pub(crate) fn check_origin(
    c: &Connection,
    actor: &Actor,
    request: &MembershipRequest,
    authority: &str,
) -> Result<()> {
    match authority {
        "member" => (),
        "administrator" => actor.require("admin")?,
        "invitation" => match &request.change {
            MembershipAction::Join { invitation_id }
            | MembershipAction::Decline { invitation_id } => {
                if invitation(c, invitation_id, &request.conversation_id)?.identity_id
                    != actor.identity_id
                {
                    return Err(Error::forbidden());
                }
            }
            _ => return Err(Error::forbidden()),
        },
        _ => return Err(Error::forbidden()),
    }
    authorize(c, actor, request)
}
