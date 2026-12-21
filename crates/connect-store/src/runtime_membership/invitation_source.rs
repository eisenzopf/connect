//! Original invitation evidence belongs to the invited appearance. Preserve
//! it through acceptance and replace it only when a new invitation commits.
use super::*;
use connect_protocol::session_control::{Action, Request};
use rusqlite::Connection;

pub struct RuntimeInvitation {
    pub request: Request,
    pub gateway_digest: Option<String>,
    pub issuer: String,
    pub participant: String,
    pub epoch: u64,
    pub record_id: String,
    pub resources: Vec<String>,
    pub targets: Vec<(String, u64)>,
}

pub(crate) fn invitation(
    c: &Connection,
    caller: &Actor,
    request: &Request,
    target: Option<&str>,
) -> Result<Arc<RuntimeInvitation>> {
    caller.require("session.invite")?;
    if !matches!(request.action, Action::Invite { .. }) {
        return Err(Error::forbidden());
    }
    let owner = crate::audience::session_runtime(c)?;
    owner
        .memberships
        .inspect(&request.session_id, |live| {
            if live.view.session.conversation_id != request.conversation_id || !live.view.is_open()
            {
                return Err(Error::forbidden());
            }
            let (target, recipient) = match target {
                Some(target) => (
                    target,
                    live.original
                        .get(target)
                        .filter(|m| m.active && m.affected_by_end)
                        .ok_or_else(Error::forbidden)?,
                ),
                None => live
                    .original
                    .iter()
                    .find(|(_, m)| {
                        m.active
                            && m.affected_by_end
                            && m.invitation.as_ref().is_some_and(|saved| {
                                saved.issuer == caller.identity_id && &saved.request == request
                            })
                    })
                    .map(|(pid, m)| (pid.as_str(), m))
                    .ok_or_else(Error::forbidden)?,
            };
            let source = recipient.invitation.as_ref().ok_or_else(Error::forbidden)?;
            if source.issuer != caller.identity_id
                || &source.request != request
                || !source
                    .targets
                    .iter()
                    .any(|(pid, epoch)| pid == target && *epoch == recipient.epoch)
                || !source
                    .resources
                    .iter()
                    .all(|id| caller.permits_recipient(id))
                || !live.original.get(&source.participant).is_some_and(|m| {
                    m.active
                        && m.present_role.is_some()
                        && m.identity == source.issuer
                        && m.epoch == source.epoch
                })
            {
                return Err(Error::forbidden());
            }
            Ok(source.clone())
        })?
        .ok_or_else(Error::forbidden)
}

impl Index {
    pub(crate) fn provider_duplex(
        &self,
        cid: &str,
        sid: &str,
        caller: &connect_protocol::membership::MemberView,
        target: &connect_protocol::membership::MemberView,
    ) -> Result<bool> {
        self.inspect(sid, |live| {
            if !live.view.is_open()
                || live.view.session.conversation_id != cid
                || !matches!(
                    live.view.session.state.as_str(),
                    "invited" | "accepted" | "ready"
                )
            {
                return Err(Error::forbidden());
            }
            for member in [caller, target] {
                let row = live
                    .original
                    .get(&member.participant_id)
                    .filter(|m| {
                        m.active
                            && m.affected_by_end
                            && m.identity == member.identity_id
                            && m.epoch == member.membership_epoch
                    })
                    .ok_or_else(Error::forbidden)?;
                if row.session_role == "observer" {
                    return Ok(false);
                }
            }
            Ok(true)
        })?
        .ok_or_else(Error::forbidden)
    }
}

impl Index {
    /// Includes invited appearances that do not yet admit physical media.
    /// The caller checks the actual invitation or duplex role after arming.
    pub(crate) fn provider_generation(&self, sid: &str) -> Result<Generation> {
        self.resolve(sid, |_| true)?.ok_or_else(Error::forbidden)
    }
}
