//! The SQLite handle is used only to identify the installation bound to the
//! current authority interval. Session rights come from its committed roster.
use super::*;
use crate::session_control::SessionProjection;
use rusqlite::Connection;

pub(crate) struct AdapterMember {
    pub participant: String,
    pub identity: String,
    pub role: String,
    pub epoch: u64,
    pub accepted: Option<Arc<serde_json::Value>>,
}

fn appearance(pid: &str, m: &Member) -> Option<AdapterMember> {
    if !m.active {
        return None;
    }
    Some(AdapterMember {
        participant: pid.to_owned(),
        identity: m.identity.clone(),
        role: m.present_role.clone()?,
        epoch: m.epoch,
        accepted: m.accepted.clone(),
    })
}

fn inspect<T>(c: &Connection, sid: &str, read: impl FnOnce(&Session) -> Result<T>) -> Result<T> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    owner
        .memberships
        .inspect(sid, |session| {
            if !session.view.is_open() {
                return Err(Error::forbidden());
            }
            read(session)
        })?
        .ok_or_else(Error::forbidden)
}

/// Pin the admission generation, including the interval before a target
/// has its own physical grant. Rejoining cannot revive the original.
pub(crate) fn movement(c: &Connection, cid: &str, sid: &str) -> Result<Generation> {
    inspect(c, sid, |s| {
        if !s.movement_active() || s.view.session.conversation_id != cid {
            return Err(Error::forbidden());
        }
        Ok(s.generation.clone())
    })
}

pub(crate) fn live(c: &Connection, sid: &str) -> Result<Arc<SessionProjection>> {
    inspect(c, sid, |s| Ok(s.view.clone()))
}

/// Like movement, but distinguish a handoff asked for before media starts.
/// The admission caller must check all resource rights before disclosing this
/// result. Workers and replays keep their own authority and lifetime checks.
pub(crate) fn handoff_admission(c: &Connection, cid: &str, sid: &str) -> Result<Generation> {
    inspect(c, sid, |s| {
        if s.view.session.conversation_id != cid {
            return Err(Error::forbidden());
        }
        if s.movement_active() {
            return Ok(s.generation.clone());
        }
        if matches!(s.view.session.state.as_str(), "accepted" | "ready")
            && s.reconnect_deadline.is_none()
        {
            return Err(Error::new("not-ready", "Handoff needs a started Session"));
        }
        Err(Error::forbidden())
    })
}

pub(crate) fn ready(c: &Connection, cid: &str, sid: &str) -> Result<Arc<SessionProjection>> {
    let view = live(c, sid)?;
    if view.session.conversation_id != cid
        || !matches!(view.session.state.as_str(), "accepted" | "ready" | "active")
    {
        return Err(Error::forbidden());
    }
    Ok(view)
}

/// The Session's topology revision, if these people were in this call with
/// exactly these memberships. Only for the record of a switch that happened:
/// somebody whose membership ended since still counts, and gets no right here.
pub(crate) fn switched(
    c: &Connection,
    cid: &str,
    sid: &str,
    people: [(&str, u64); 2],
) -> Result<Option<u64>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    owner
        .memberships
        .inspect_last(sid, |s| {
            let session = &s.view.session;
            if session.conversation_id != cid
                || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
            {
                return Err(Error::forbidden());
            }
            let there = people.iter().all(|(pid, epoch)| {
                s.original
                    .get(*pid)
                    .is_some_and(|m| m.epoch == *epoch && !m.left && !m.invited)
            });
            Ok(there.then_some(session.topology_revision))
        })?
        .ok_or_else(Error::forbidden)
}

pub(crate) fn participant_kind(
    c: &Connection,
    sid: &str,
    pid: &str,
    epoch: u64,
) -> Result<(String, connect_protocol::provisioning::IdentityKind)> {
    inspect(c, sid, |s| {
        let member = s
            .original
            .get(pid)
            .filter(|m| m.epoch == epoch && m.active && !m.left)
            .ok_or_else(Error::forbidden)?;
        Ok((member.identity.clone(), member.kind.clone()))
    })
}

pub(crate) fn present(
    c: &Connection,
    sid: &str,
    pid: &str,
    epoch: u64,
) -> Result<Option<AdapterMember>> {
    inspect(c, sid, |s| {
        Ok(s.original
            .get(pid)
            .filter(|m| m.epoch == epoch)
            .and_then(|m| appearance(pid, m)))
    })
}

pub(crate) fn require(c: &Connection, sid: &str, pid: &str, epoch: u64) -> Result<AdapterMember> {
    present(c, sid, pid, epoch)?.ok_or_else(Error::forbidden)
}

/// The member's appearance with the live grant of the role it shows.
pub(crate) fn granted(
    c: &Connection,
    sid: &str,
    pid: &str,
    epoch: u64,
) -> Result<(AdapterMember, RoleGrant)> {
    inspect(c, sid, |s| {
        let member = s.original.get(pid).filter(|m| m.epoch == epoch);
        Ok(member.and_then(|m| {
            let shown = appearance(pid, m)?;
            let grant = m.grant(s, &shown.role);
            Some((shown, grant))
        }))
    })?
    .ok_or_else(Error::forbidden)
}

/// Ends when anyone joins or leaves the people `roster` returns.
pub(crate) fn audience(c: &Connection, sid: &str) -> Result<Generation> {
    inspect(c, sid, |s| {
        Ok(s.audience.get_or_init(Generation::default).clone())
    })
}

pub(crate) fn roster(c: &Connection, sid: &str) -> Result<Vec<AdapterMember>> {
    let mut rows = inspect(c, sid, |s| {
        Ok(s.original
            .iter()
            .filter_map(|(pid, m)| appearance(pid, m))
            .collect::<Vec<_>>())
    })?;
    rows.sort_unstable_by(|a, b| a.participant.cmp(&b.participant));
    Ok(rows)
}

/// A missing projection or a recycled appearance never proves a departure.
/// Cleanup also needs the exact observed physical generation.
pub(crate) fn departed(
    c: &Connection,
    cid: &str,
    sid: &str,
    pid: &str,
    epoch: u64,
) -> Result<bool> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    Ok(owner
        .memberships
        .inspect(sid, |s| {
            Ok(s.view.session.conversation_id == cid
                && (matches!(
                    s.view.session.state.as_str(),
                    "ended" | "rejected" | "failed" | "cancelled"
                ) || s
                    .original
                    .get(pid)
                    .is_some_and(|m| m.epoch == epoch && (m.left || !m.active))))
        })?
        .unwrap_or(false))
}

pub(crate) fn permit_offer(c: &Connection, cid: &str, sid: &str) -> Result<()> {
    inspect(c, sid, |s| {
        if s.view.session.conversation_id != cid {
            return Err(Error::forbidden());
        }
        if s.reconnect_deadline
            .is_some_and(crate::session_reconnect::expired)
        {
            return Err(Error::new("conflict", "Session reconnect grace expired"));
        }
        Ok(())
    })
}

impl Index {
    /// A pilot hint requires one current, present original appearance.
    /// Check the recipient ceiling and capture its revocation latch under
    /// the same directory read. A history share cannot supply presence.
    #[cfg(feature = "test-support")]
    pub(crate) fn session_update_generation(
        &self,
        metadata: &crate::CredentialMetadata,
        cid: &str,
        sid: &str,
        participant: &str,
        epoch: u64,
    ) -> Result<Generation> {
        let actor = &metadata.actor;
        actor.require("session_get")?;
        self.inspect(sid, |live| {
            let session = &live.view.session;
            if live.tenant != metadata.tenant_id
                || session.conversation_id != cid
                || !live.view.is_open()
                || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
                || !actor.permits_recipient(&live.view.initiator_identity)
                || !live.original.get(participant).is_some_and(|member| {
                    member.active
                        && member.present_role.is_some()
                        && member.identity == actor.identity_id
                        && member.epoch == epoch
                })
            {
                return Err(Error::forbidden());
            }
            Ok(live.generation.clone())
        })?
        .ok_or_else(Error::forbidden)
    }

    /// A confirmed policy, not just a matching list of codec names, owns
    /// every physical child. Supersession invalidates all unissued work.
    pub(crate) fn codec_generation(
        &self,
        actor: &Actor,
        request: &connect_protocol::session_control::Request,
    ) -> Result<Generation> {
        actor.require("session.update")?;
        self.inspect(&request.session_id, |s| {
            let p = s.codec_policy.as_ref().ok_or_else(Error::forbidden)?;
            let connect_protocol::session_control::Action::Renegotiate { codec_preferences } =
                &request.action
            else {
                return Err(Error::forbidden());
            };
            if p.revision > s.view.session.topology_revision
                || s.view.session.codec_preferences != *codec_preferences
                || !s.view.is_open()
                || !matches!(
                    s.view.session.state.as_str(),
                    "accepted" | "ready" | "active"
                )
                || s.view.session.conversation_id != request.conversation_id
                || &p.request != request
                || p.issuer != actor.identity_id
                || !s.original.get(&p.participant).is_some_and(|m| {
                    m.epoch == p.epoch
                        && m.active
                        && m.identity == p.issuer
                        && m.present_role.is_some()
                })
                || !s
                    .original
                    .values()
                    .filter(|m| m.active && m.affected_by_end)
                    .all(|m| actor.permits_recipient(&m.identity))
                || !(s.view.initiator_identity == actor.identity_id
                    || actor.permits("session.manage")
                    || actor.permits("admin"))
            {
                return Err(Error::forbidden());
            }
            Ok(s.generation.clone())
        })?
        .ok_or_else(Error::forbidden)
    }
}
