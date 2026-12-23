//! Serialized membership mutations, invitations and explicit sharing receipts.
pub(crate) mod control;
#[cfg(test)]
mod guarded_fixture_tests;
pub(crate) mod journal;
pub(crate) mod mutations;
mod queries;
#[cfg(test)]
mod removal_tests;
use crate::{audience, identity::actor_from_connection, now, Actor, Store};
use connect_protocol::{membership::*, Error, Result};
use connect_session_runtime::membership::Role;
use rusqlite::{params, Connection, OptionalExtension};

fn conflict() -> Error {
    Error::new(
        "conflict",
        "Membership intent or revision conflicts with current state",
    )
}
fn tenant(c: &Connection, actor: &Actor, cid: &str) -> Result<String> {
    if journal::index(c).is_some() {
        let room = journal::room(c, cid)?;
        let person = crate::identity::directory::lookup(c, &actor.identity_id)?;
        if person.revoked || person.tenant_id != room.tenant {
            return Err(Error::forbidden());
        }
        return Ok(room.tenant);
    }
    c.query_row("SELECT v.tenant_id FROM conversations v JOIN identities i ON i.tenant_id=v.tenant_id WHERE v.id=?1 AND i.id=?2 AND i.revoked=0",params![cid,actor.identity_id],|r|r.get(0)).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)
}
fn revision(c: &Connection, cid: &str) -> Result<u64> {
    let revision = provisioned_revision(c, cid)?;
    match crate::session_media::conversation_close(c, cid)? {
        Some(crate::RuntimeConversationClose::Closed { revision: at, .. }) => {
            crate::session_media::closed_revision(revision, at)
        }
        _ => Ok(revision),
    }
}

pub(crate) fn provisioned_revision(c: &Connection, cid: &str) -> Result<u64> {
    Ok(journal::room(c, cid)?.revision)
}
fn manage(c: &Connection, actor: &Actor, cid: &str) -> Result<()> {
    tenant(c, actor, cid)?;
    if !actor.permits("admin") {
        audience::member(c, &actor.identity_id, cid, true)?;
    }
    Ok(())
}
/// Changing roles, adding and inviting take the manager role or administrator
/// authority. The conversation's creator manages while a member. The role adds
/// a condition to the credential's own permission and never replaces it.
fn manages(c: &Connection, actor: &Actor, cid: &str) -> Result<bool> {
    manage(c, actor, cid)?;
    Ok(actor.permits("admin")
        || journal::room(c, cid)?.creator.as_ref() == Some(&actor.identity_id)
        || audience::member(c, &actor.identity_id, cid, true)?.role == Role::MANAGER)
}
fn require_manager(c: &Connection, actor: &Actor, cid: &str) -> Result<()> {
    manages(c, actor, cid)?
        .then_some(())
        .ok_or_else(Error::forbidden)
}
/// A conversation-wide handoff gives the incoming member the role the outgoing
/// one plays in the Session, and makes the outgoing one an observer. That is a
/// role change, so a caller who does not manage may only repeat the roles both
/// already have. A handoff within the Session changes neither. The roles read here
/// are pinned until the handoff commits by the Session and conversation
/// revisions the request names.
pub(crate) fn require_handoff_roles(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    outgoing: &str,
    incoming: (&str, &str),
) -> Result<()> {
    for (id, role) in [(outgoing, "observer"), incoming] {
        if journal::participant(c, cid, id)?.role != role {
            return require_manager(c, actor, cid);
        }
    }
    Ok(())
}
/// Anyone may leave. Removing someone else also needs the manager role, and
/// only an administrator removes the creator. Checked at admission and on a
/// retry, not at restart: a removal already committed under an earlier rule
/// stands.
fn may_remove(c: &Connection, actor: &Actor, cid: &str, participant: &str) -> Result<()> {
    manage(c, actor, cid)?;
    let (_, target) = journal::appearance(c, participant)?
        .filter(|(room, _)| room == cid)
        .ok_or_else(Error::forbidden)?;
    if target == actor.identity_id || actor.permits("admin") {
        return Ok(());
    }
    if journal::room(c, cid)?.creator.as_ref() == Some(&target) {
        return Err(Error::forbidden());
    }
    require_manager(c, actor, cid)
}
fn invitation(c: &Connection, id: &str, cid: &str) -> Result<InvitationView> {
    if let Some(index) = journal::index(c) {
        return index.invitation(cid, id).map(|(view, _)| view);
    }
    let mut view=c.query_row("SELECT x.id,x.conversation_id,x.identity_id,x.expires_at,x.state,v.revision FROM membership_invitations x JOIN conversations v ON v.id=x.conversation_id WHERE x.id=?1 AND x.conversation_id=?2",params![id,cid],|r|Ok(InvitationView{invitation_id:r.get(0)?,conversation_id:r.get(1)?,identity_id:r.get(2)?,expires_at:r.get(3)?,state:r.get(4)?,conversation_revision:r.get(5)?})).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
    view.conversation_revision = journal::revision(c, cid, view.conversation_revision)?;
    Ok(view)
}
pub(crate) fn authorize(c: &Connection, actor: &Actor, request: &MembershipRequest) -> Result<()> {
    actor.require(request.required_scope())?;
    tenant(c, actor, &request.conversation_id)?;
    match &request.change {
        MembershipAction::Join { invitation_id } | MembershipAction::Decline { invitation_id } => {
            let invite = invitation(c, invitation_id, &request.conversation_id)?;
            if invite.identity_id != actor.identity_id {
                return Err(Error::forbidden());
            }
        }
        MembershipAction::Leave {} => {
            audience::member(
                c,
                &actor.identity_id,
                &request.conversation_id,
                !control::cleanup_receipt(c, actor, request)?,
            )?;
        }
        MembershipAction::ShareHistory {
            resources,
            participants,
            ..
        } => {
            audience::member(c, &actor.identity_id, &request.conversation_id, true)?;
            for source in resources {
                actor.require(audience::read_scope(source.kind))?;
                audience::require(c, actor, &request.conversation_id, source.kind, &source.id)?;
            }
            for id in participants {
                let identity = journal::participant(c, &request.conversation_id, id)?.identity_id;
                if !actor.permits_recipient(&identity) {
                    return Err(Error::forbidden());
                }
            }
        }
        _ if control::cleanup_receipt(c, actor, request)? => (),
        MembershipAction::Remove { participant_id, .. } => {
            may_remove(c, actor, &request.conversation_id, participant_id)?
        }
        MembershipAction::Add { .. }
        | MembershipAction::Invite { .. }
        | MembershipAction::UpdateRole { .. } => {
            require_manager(c, actor, &request.conversation_id)?
        }
        // The person who sent an invitation can withdraw it without the role.
        MembershipAction::CancelInvitation { invitation_id } => {
            if !manages(c, actor, &request.conversation_id)?
                && control::invitation_issuer(c, request, invitation_id)?.1 != actor.identity_id
            {
                return Err(Error::forbidden());
            }
        }
        // Resources limit this to the person who shared, or an administrator.
        MembershipAction::RevokeHistoryShare { .. } => manage(c, actor, &request.conversation_id)?,
    }
    Ok(())
}
pub(crate) fn authorize_replay(
    c: &Connection,
    actor: &Actor,
    request: &MembershipRequest,
    value: MembershipOutcome,
) -> Result<MembershipOutcome> {
    match value {
        MembershipOutcome::Participant {
            participant,
            receipt,
            ..
        } => {
            let current =
                audience::member(c, &participant.identity_id, &request.conversation_id, false)?;
            if current.membership_epoch != participant.membership_epoch
                || (!current.active
                    && !matches!(
                        request.change,
                        MembershipAction::Leave {} | MembershipAction::Remove { .. }
                    ))
                || !actor.permits_recipient(&participant.identity_id)
            {
                return Err(Error::forbidden());
            }
            Ok(MembershipOutcome::Participant {
                participant: current,
                revision: revision(c, &request.conversation_id)?,
                receipt,
            })
        }
        MembershipOutcome::Invitation {
            invitation: old,
            receipt,
        } => {
            let current = invitation(c, &old.invitation_id, &request.conversation_id)?;
            if !actor.permits_recipient(&current.identity_id) {
                return Err(Error::forbidden());
            }
            Ok(MembershipOutcome::Invitation {
                invitation: current,
                receipt,
            })
        }
        MembershipOutcome::Sharing {
            sharing_id,
            conversation_id,
            receipt,
            ..
        } => {
            let active = if let Some(index) = journal::index(c) {
                index.share_active(&conversation_id, &sharing_id)?
            } else {
                c.query_row(
                    "SELECT active FROM history_shares WHERE id=?1 AND conversation_id=?2",
                    params![sharing_id, conversation_id],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?
            };
            Ok(MembershipOutcome::Sharing {
                sharing_id,
                revision: revision(c, &conversation_id)?,
                conversation_id,
                active,
                receipt,
            })
        }
    }
}

impl Store {
    pub fn execute_membership(
        &self,
        credential: &str,
        request: MembershipRequest,
    ) -> Result<MembershipOutcome> {
        match self.execute(
            credential,
            &connect_protocol::Operation::Membership { request },
        )? {
            connect_protocol::Outcome::Membership(value) => Ok(value),
            _ => Err(Error::storage()),
        }
    }
    pub fn execute_membership_with_authority(
        &self,
        credential: &str,
        request: MembershipRequest,
        held: &std::sync::Arc<crate::AuthorityGuardSet>,
    ) -> Result<MembershipOutcome> {
        match self.execute_authority_mutation(
            credential,
            &connect_protocol::Operation::Membership { request },
            held,
        )? {
            connect_protocol::Outcome::Membership(value) => Ok(value),
            _ => Err(Error::storage()),
        }
    }
}
