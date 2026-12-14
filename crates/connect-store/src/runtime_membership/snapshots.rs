//! Session sources and appearances from the same confirmed roster. The
//! directory read ends before any history-grant, cursor or peer lookup.
use super::*;
use crate::session_control::SessionProjection;
use connect_protocol::{
    events::SessionAppearance, membership::MemberView, session_control::SessionView,
};

impl Index {
    /// The conversation reverse edge bounds this read to its own Sessions.
    /// Holding the immutable header does not retain a grant across pages.
    pub(crate) fn snapshot_sessions(&self, cid: &str) -> Result<Vec<Arc<SessionProjection>>> {
        let installed = self.0.get().ok_or_else(unavailable)?;
        let mut views = {
            let directory = installed.directory.read().map_err(|_| Error::storage())?;
            let Some(ids) = directory
                .dependents
                .get(&Key::new("conversation", cid, None))
            else {
                return Ok(Vec::new());
            };
            let mut result = Vec::with_capacity(ids.len());
            for id in ids {
                let session = directory.sessions.get(id).ok_or_else(Error::storage)?;
                if directory.suspended.contains_key(id.as_ref()) || !session.generation.current() {
                    return Err(unavailable());
                }
                result.push(Arc::clone(&session.view));
            }
            result
        };
        views.sort_unstable_by(|a, b| {
            a.session
                .created_at
                .cmp(&b.session.created_at)
                .then_with(|| a.session.id.cmp(&b.session.id))
        });
        Ok(views)
    }

    pub(crate) fn snapshot_appearances(
        &self,
        actor: &Actor,
        cid: &str,
        sid: &str,
        expected: Option<&SessionView>,
    ) -> Result<Vec<SessionAppearance>> {
        self.inspect(sid, |live| {
            if live.view.session.conversation_id != cid
                || !actor.permits_recipient(&live.view.initiator_identity)
            {
                return Err(Error::forbidden());
            }
            // A header and its roster must come from one topology revision.
            if expected.is_some_and(|header| header != &live.view.session) {
                return Err(unavailable());
            }
            let mut entries = Vec::new();
            for (pid, member) in &live.original {
                if !member.active || !actor.permits_recipient(&member.identity) {
                    continue;
                }
                entries.push(SessionAppearance {
                    session_id: sid.into(),
                    participant_id: pid.clone(),
                    membership_epoch: member.epoch,
                    role: member.session_role.clone(),
                    state: if member.left {
                        "left"
                    } else if member.present_role.is_some() {
                        "present"
                    } else {
                        "invited"
                    }
                    .into(),
                });
            }
            entries.sort_unstable_by(|a, b| a.participant_id.cmp(&b.participant_id));
            Ok(entries)
        })?
        .ok_or_else(Error::forbidden)
    }

    pub(crate) fn appearance_visible(
        &self,
        actor: &Actor,
        cid: &str,
        value: &SessionAppearance,
    ) -> Result<bool> {
        Ok(self
            .inspect(&value.session_id, |live| {
                Ok(live.view.session.conversation_id == cid
                    && live
                        .original
                        .get(&value.participant_id)
                        .is_some_and(|member| {
                            member.active
                                && member.epoch == value.membership_epoch
                                && actor.permits_recipient(&member.identity)
                        }))
            })?
            .unwrap_or(false))
    }

    /// None means this resource does not exist in this conversation. An
    /// existing non-original reader needs an explicit, current history share.
    pub(crate) fn session_access(
        &self,
        cid: &str,
        sid: &str,
        identity: Option<&str>,
    ) -> Result<Option<(String, bool)>> {
        Ok(self
            .inspect(sid, |live| {
                Ok((live.view.session.conversation_id == cid).then(|| {
                    let original = identity.is_some_and(|id| {
                        live.original.values().any(|m| m.active && m.identity == id)
                    });
                    (live.view.initiator_identity.clone(), original)
                }))
            })?
            .flatten())
    }

    /// Resolve all names in the same committed roster. Appearance history
    /// and explicit history shares never satisfy the original epoch check.
    pub(crate) fn matches_original(
        &self,
        cid: &str,
        sid: &str,
        subjects: &[(&str, u64, &str)],
    ) -> Result<bool> {
        Ok(self
            .inspect(sid, |live| {
                Ok(!subjects.is_empty()
                    && live.view.session.conversation_id == cid
                    && subjects.iter().all(|&(pid, epoch, identity)| {
                        live.original.get(pid).is_some_and(|member| {
                            member.active && member.epoch == epoch && member.identity == identity
                        })
                    }))
            })?
            .unwrap_or(false))
    }

    pub(crate) fn original_identities(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<Option<BTreeSet<String>>> {
        Ok(self
            .inspect(sid, |live| {
                Ok((live.view.session.conversation_id == cid).then(|| {
                    live.original
                        .values()
                        .filter(|m| m.active)
                        .map(|m| m.identity.clone())
                        .collect()
                }))
            })?
            .flatten())
    }

    /// An existing global id in another room cannot be treated as a new id.
    pub(crate) fn session_issuer(
        &self,
        actor: &Actor,
        issuer: &MemberView,
        sid: &str,
    ) -> Result<Option<String>> {
        self.inspect(sid, |live| {
            if live.view.session.conversation_id != issuer.conversation_id
                || !actor.permits_recipient(&live.view.initiator_identity)
                || !live.original.get(&issuer.participant_id).is_some_and(|m| {
                    m.active
                        && m.identity == actor.identity_id
                        && m.epoch == issuer.membership_epoch
                })
            {
                return Err(Error::forbidden());
            }
            Ok(live.view.initiator_identity.clone())
        })
    }
}

fn unavailable() -> Error {
    Error::new("authority-busy", "Session roster is changing")
}

impl Index {
    pub(crate) fn session_tenant(&self, cid: &str, sid: &str) -> Result<Option<String>> {
        Ok(self
            .inspect(sid, |live| {
                Ok((live.view.session.conversation_id == cid).then(|| live.tenant.clone()))
            })?
            .flatten())
    }

    pub(crate) fn original_epochs(&self, cid: &str, sid: &str) -> Result<Vec<(String, u64)>> {
        self.inspect(sid, |live| {
            if live.view.session.conversation_id != cid {
                return Err(Error::forbidden());
            }
            let mut entries: Vec<_> = live
                .original
                .iter()
                .filter(|(_, m)| m.active)
                .map(|(pid, m)| (pid.clone(), m.epoch))
                .collect();
            entries.sort_unstable();
            Ok(entries)
        })?
        .ok_or_else(Error::forbidden)
    }
}

impl Index {
    pub(crate) fn next_topology(
        &self,
        cid: &str,
        sid: &str,
        tenant: &str,
        pid: &str,
        epoch: u64,
        identity: &str,
    ) -> Result<u64> {
        self.inspect(sid, |live| {
            let session = &live.view.session;
            if live.tenant != tenant
                || session.conversation_id != cid
                || session.id != sid
                || !live.view.is_open()
                || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
                || !live.original.get(pid).is_some_and(|m| {
                    m.active
                        && m.present_role.is_some()
                        && m.identity == identity
                        && m.epoch == epoch
                })
            {
                return Err(Error::forbidden());
            }
            session
                .topology_revision
                .checked_add(1)
                .filter(|v| *v < 9_007_199_254_740_991)
                .ok_or_else(Error::forbidden)
        })?
        .ok_or_else(Error::forbidden)
    }
}
