//! Session sources and appearances from the same confirmed roster. The
//! directory read ends before any history-grant, cursor or peer lookup.
use super::*;
use crate::session_control::SessionProjection;
use connect_protocol::{
    events::SessionAppearance, membership::MemberView, session_control::SessionView,
};

// One synchronous event read may consult Session authorities indirectly
// through audience or source projection, including rows filtered before
// pagination. Keep only the identity of each consulted generation until
// validation. This interval never crosses a thread, an await or a page.
thread_local! {
    static EVENT_READ: std::cell::RefCell<Option<Sources>> = const { std::cell::RefCell::new(None) };
}

struct Sources {
    index: usize,
    sessions: HashMap<Arc<str>, Option<(Generation, bool)>>,
    // Only topology capture depends on the complete set, including absence.
    snapshot: Option<(String, usize)>,
}

fn same_source(before: &Option<(Generation, bool)>, now: Option<&Session>) -> bool {
    match (before, now) {
        (Some((generation, main)), Some(current)) => {
            generation.same(&current.generation)
                && generation.current()
                && *main == current.view.session.is_main
        }
        (None, None) => true,
        _ => false,
    }
}

pub(crate) struct EventRead<'a> {
    index: &'a Index,
    _local: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for EventRead<'_> {
    fn drop(&mut self) {
        EVENT_READ.with(|slot| slot.borrow_mut().take());
    }
}

impl EventRead<'_> {
    pub(crate) fn verify(&self) -> Result<()> {
        EVENT_READ.with(|slot| {
            let active = slot.borrow();
            let seen = active.as_ref().ok_or_else(unavailable)?;
            if seen.sessions.is_empty() && seen.snapshot.is_none() {
                return Ok(());
            }
            let installed = self.index.0.get().ok_or_else(unavailable)?;
            let live = installed.directory.read().map_err(|_| Error::storage())?;
            // A captured roster changed before publication. Discard the
            // entire page. The signed reader can replan under its original
            // lease and deadline after this capture and its reader drop.
            if let Some((cid, size)) = &seen.snapshot {
                let room = Key::new("conversation", cid, None);
                if live.dependents.get(&room).map_or(0, BTreeSet::len) != *size {
                    return Err(crate::events::admission::changed());
                }
            }
            for (id, before) in &seen.sessions {
                if live.suspended.contains_key(id.as_ref())
                    || !same_source(before, live.sessions.get(id))
                {
                    return Err(crate::events::admission::changed());
                }
            }
            Ok(())
        })
    }
}

impl Index {
    pub(crate) fn event_read(&self) -> Result<EventRead<'_>> {
        EVENT_READ.with(|slot| {
            let mut active = slot.borrow_mut();
            if active.is_some() {
                return Err(Error::new("unavailable", "Nested event read"));
            }
            *active = Some(Sources {
                index: std::ptr::from_ref(self) as usize,
                sessions: HashMap::new(),
                snapshot: None,
            });
            Ok(EventRead {
                index: self,
                _local: std::marker::PhantomData,
            })
        })
    }

    /// Pin before handling a missing or withdrawn source. An unavailable
    /// generation can never become an apparently invisible delivery.
    pub(super) fn observe_event_source(
        &self,
        id: &str,
        session: Option<&Session>,
        capacity: u64,
    ) -> Result<()> {
        EVENT_READ.with(|slot| {
            let mut active = slot.borrow_mut();
            let Some(seen) = active.as_mut() else {
                return Ok(());
            };
            if seen.index != std::ptr::from_ref(self) as usize {
                return Err(unavailable());
            }
            if let Some(before) = seen.sessions.get(id) {
                return same_source(before, session)
                    .then_some(())
                    .ok_or_else(crate::events::admission::changed);
            }
            if seen.sessions.len() as u64 >= capacity {
                return Err(load::capacity());
            }
            if let Some(session) = session {
                seen.sessions.insert(
                    session.id.clone(),
                    Some((session.generation.clone(), session.view.session.is_main)),
                );
            } else {
                seen.sessions.insert(Arc::from(id), None);
            }
            Ok(())
        })
    }

    /// The conversation reverse edge bounds this read to its own Sessions.
    /// Holding the immutable header does not retain a grant across pages.
    pub(crate) fn snapshot_sessions(&self, cid: &str) -> Result<Vec<Arc<SessionProjection>>> {
        let installed = self.0.get().ok_or_else(unavailable)?;
        let mut views = {
            let directory = installed.directory.read().map_err(|_| Error::storage())?;
            let ids = directory
                .dependents
                .get(&Key::new("conversation", cid, None));
            EVENT_READ.with(|slot| {
                if let Some(seen) = slot.borrow_mut().as_mut() {
                    let count = ids.map_or(0, BTreeSet::len);
                    if seen.index != std::ptr::from_ref(self) as usize {
                        return Err(unavailable());
                    }
                    if seen
                        .snapshot
                        .as_ref()
                        .is_some_and(|(room, size)| room != cid || *size != count)
                    {
                        return Err(crate::events::admission::changed());
                    }
                    seen.snapshot.get_or_insert_with(|| (cid.to_owned(), count));
                }
                Ok(())
            })?;
            let Some(ids) = ids else {
                return Ok(Vec::new());
            };
            let mut result = Vec::with_capacity(ids.len());
            for id in ids {
                let session = directory.sessions.get(id).ok_or_else(Error::storage)?;
                self.observe_event_source(id, Some(session), installed.limits.sessions)?;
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
        let found = self.inspect(sid, |live| {
            if live.view.session.conversation_id != cid
                || !actor.permits_recipient(&live.view.initiator_identity)
            {
                return Err(Error::forbidden());
            }
            // A header and its roster must come from one topology revision.
            if expected.is_some_and(|header| header != &live.view.session) {
                return Err(crate::events::admission::changed());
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
                    alone: false,
                });
            }
            entries.sort_unstable_by(|a, b| a.participant_id.cmp(&b.participant_id));
            Ok((entries, live.view.authority.clone()))
        })?;
        let (mut entries, host) = found.ok_or_else(Error::forbidden)?;
        // Ask the live Session without this index's lock. Somebody is alone
        // for this reader when nobody else whom the reader sees is connected.
        // Counting people the reader can't see would tell that they are there.
        let host = host.and_then(|host| host.upgrade());
        let connected = host.map_or_else(Vec::new, |host| host.connected_in_public(sid));
        let mut seen = entries.iter_mut().filter(|entry| {
            let who = (entry.participant_id.as_str(), entry.membership_epoch);
            connected
                .iter()
                .any(|(person, epoch)| (person.as_str(), *epoch) == who)
        });
        if let (Some(only), None) = (seen.next(), seen.next()) {
            only.alone = true;
        }
        Ok(entries)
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

    /// Whether the last published roster of this Session belongs to that
    /// Conversation and, if given, holds this exact active appearance. It may
    /// be withdrawn, so it never grants a read. None without any roster yet.
    pub(crate) fn named(
        &self,
        cid: &str,
        sid: &str,
        m: Option<&MemberView>,
    ) -> Result<Option<bool>> {
        let index = self.0.get().ok_or_else(Error::storage)?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        Ok(directory.sessions.get(sid).map(|live| {
            live.view.session.conversation_id == cid
                && m.is_none_or(|m| {
                    live.original.get(&m.participant_id).is_some_and(|prior| {
                        prior.active
                            && prior.epoch == m.membership_epoch
                            && prior.identity == m.identity_id
                    })
                })
        }))
    }

    /// A signed signal wake must expire with the same original membership
    /// that authorized its status read. Presence is not needed for recovery.
    pub(crate) fn signal_issuer(
        &self,
        actor: &Actor,
        cid: &str,
        sid: &str,
        participant: &str,
        epoch: u64,
    ) -> Result<Generation> {
        self.resolve(sid, |live| {
            live.view.session.conversation_id == cid
                && actor.permits_recipient(&live.view.initiator_identity)
                && live.original.get(participant).is_some_and(|m| {
                    m.active && m.epoch == epoch && m.identity == actor.identity_id
                })
        })?
        .ok_or_else(Error::forbidden)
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

#[track_caller]
fn unavailable() -> Error {
    crate::events::admission::refused("roster changing");
    Error::new("authority-busy", crate::events::admission::ROSTER)
}

impl Index {
    pub(crate) fn session_tenant(&self, cid: &str, sid: &str) -> Result<Option<String>> {
        Ok(self
            .inspect(sid, |live| {
                Ok((live.view.session.conversation_id == cid).then(|| live.tenant.clone()))
            })?
            .flatten())
    }

    /// Freeze identities and original membership epochs in one roster read.
    pub(crate) fn sip_members(&self, cid: &str, sid: &str) -> Result<Vec<(String, String, u64)>> {
        self.inspect(sid, |live| {
            if live.view.session.conversation_id != cid {
                return Err(Error::forbidden());
            }
            let mut audience: Vec<_> = live
                .original
                .iter()
                .filter(|(_, m)| m.active)
                .map(|(pid, m)| (m.identity.clone(), pid.clone(), m.epoch))
                .collect();
            audience.sort_unstable_by(|a, b| a.1.cmp(&b.1));
            Ok(audience)
        })?
        .ok_or_else(Error::forbidden)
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
