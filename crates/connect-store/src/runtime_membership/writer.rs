//! No SQL inside a commit hook. The committing Unit suspends before visibility
//! and resolves its own ticket after SQLite has either committed or rolled back.
use super::*;

use connect_protocol::session_control::SessionView;
use rusqlite::Connection;

/// A conversation handoff changes both defaults in the movement append.
/// The host still holds the directory it pinned before committing. Project
/// those two defaults into that one receipt, without a second refresh.
pub(super) struct CommittedRoles {
    session: SessionView,
    handoff: ConfirmedHandoff,
    pub(super) published: OnceLock<Generation>,
    confirmed: OnceLock<()>,
}

impl Ticket {
    pub(crate) fn committed_roles(
        &self,
        session: &SessionView,
        handoff: &ConfirmedHandoff,
    ) -> Result<()> {
        if self.refresh != Refresh::Membership || handoff.conversation_revision.is_none() {
            return Err(Error::storage());
        }
        self.movement
            .set(Box::new(CommittedRoles {
                session: session.clone(),
                handoff: handoff.clone(),
                published: OnceLock::new(),
                confirmed: OnceLock::new(),
            }))
            .map_err(|_| Error::storage())
    }

    pub(crate) fn confirm_roles(&self) -> Result<()> {
        let change = self.movement.get().ok_or_else(Error::storage)?;
        if !change.published.get().is_some_and(Generation::current) {
            return Err(Error::storage());
        }
        change.confirmed.set(()).map_err(|_| Error::storage())
    }

    pub(super) fn project_roles(&self, next: &mut Session) -> Result<()> {
        let Some(change) = self.movement.get() else {
            return Ok(());
        };
        // A pinned pre-movement projection must never transfer or wake the
        // physical appearance between the append and its confirmed receipt.
        if change.session != next.view.session || change.published.get().is_some() {
            return Err(Error::forbidden());
        }
        let h = &change.handoff;
        let revision = h.conversation_revision.ok_or_else(Error::storage)?;
        let prior = next.view.conversation_revision;
        if prior != revision && prior.checked_add(1) != Some(revision) {
            return Err(Error::forbidden());
        }
        for (id, epoch, role, left) in [
            (&h.outgoing, h.prior_epoch, "observer", h.leave),
            (&h.incoming, h.epoch, h.role.as_str(), false),
        ] {
            let member = next.original.get_mut(id).ok_or_else(Error::forbidden)?;
            if !member.active
                || member.epoch != epoch
                || member.left != left
                || member.session_role != role
                || (!left && member.present_role.is_none())
                || (prior == revision && member.role != role)
            {
                return Err(Error::forbidden());
            }
            member.role = role.to_owned();
        }
        Arc::make_mut(&mut next.view).conversation_revision = revision;
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Refresh {
    Enrollment,
    Observation,
    Membership,
}

impl Refresh {
    /// Mixing projections never lets a pending membership loss look like
    /// an appearance. A released generation cannot be revived by rollback.
    fn include(&mut self, other: Self) {
        if *self != other {
            *self = Self::Membership;
        }
    }
}

impl Session {
    /// The answer where a retired roster or one of its grants would have
    /// allowed a reader. It never authorizes anything. While its owner still
    /// has to publish the next one, that is not yet a final loss of access.
    pub(super) fn retired(&self) -> Error {
        if self.owner == Owner::Publishing {
            Error::new("authority-busy", "Session membership is being published")
        } else {
            Error::forbidden()
        }
    }

    /// The changes that retire this roster. They may only be ones its owner
    /// watches too, or nobody publishes the next roster. The owner watches the
    /// conversation's active members. Somebody who has left it, the initiator
    /// included, holds nothing here that a later revocation could withdraw.
    fn dependencies(&self) -> impl Iterator<Item = Key> + '_ {
        ["conversation", "conversation-view"]
            .into_iter()
            .map(|kind| Key::new(kind, &self.view.session.conversation_id, None))
            .chain(
                self.original
                    .iter()
                    .filter(|(_, member)| member.active)
                    .flat_map(|(pid, member)| member.dependencies(pid)),
            )
    }
}

impl Member {
    fn dependencies(&self, participant: &str) -> [Key; 2] {
        [
            Key::new("participant", participant, None),
            Key::new("identity", &self.identity, None),
        ]
    }
}

impl Directory {
    /// The count of open Sessions equals a recount of the list after every
    /// change of the list, in every test that publishes a roster.
    #[cfg(test)]
    fn recount(&self) {
        let open = self.sessions.values().filter(|s| s.blocks_idle()).count();
        assert_eq!(self.open, open as u64, "open Sessions in the roster list");
    }

    pub(super) fn install(&mut self, session: Session, limits: &Limits) -> Result<()> {
        let open = session.blocks_idle();
        if (open && self.open >= limits.sessions) || session.original.len() > limits.participants
        {
            return Err(load::capacity());
        }
        self.open += u64::from(open);
        for key in session.dependencies() {
            self.dependents
                .entry(key)
                .or_default()
                .insert(session.id.clone());
        }
        self.sessions.insert(session.id.clone(), session);
        #[cfg(test)]
        self.recount();
        Ok(())
    }
    pub(super) fn remove(&mut self, id: &str, pending: &mut Withdrawals) -> Option<Session> {
        let previous = self.sessions.remove(id)?;
        // Never below zero: an impossible count is replaced by a recount.
        self.open = match self.open.checked_sub(u64::from(previous.blocks_idle())) {
            Some(open) => open,
            None => self.sessions.values().filter(|s| s.blocks_idle()).count() as u64,
        };
        #[cfg(test)]
        self.recount();
        pending.invalidate(&previous.generation);
        for key in previous.dependencies() {
            self.unlink(id, &key);
        }
        Some(previous)
    }

    fn unlink(&mut self, id: &str, key: &Key) {
        if let Some(sessions) = self.dependents.get_mut(key) {
            sessions.remove(id);
            if sessions.is_empty() {
                self.dependents.remove(key);
            }
        }
    }

    /// A committed removal. From here on nothing that happens to this person
    /// may retire the roster of those who stay.
    fn depart(&mut self, id: &str, participant: &str) {
        let session = self.sessions.get_mut(id);
        let Some(member) = session.and_then(|s| s.original.get_mut(participant)) else {
            return;
        };
        if std::mem::replace(&mut member.active, false) {
            for key in member.dependencies(participant) {
                self.unlink(id, &key);
            }
        }
    }
}

type Enrolled = (String, Option<HashMap<(String, u64), usize>>);

impl Index {
    pub(crate) fn suspend(&self, changes: &BTreeSet<Key>, pending: &mut Suspended) -> Result<()> {
        let Some(index) = self.0.get() else {
            return Ok(());
        };
        let mut touched = std::collections::BTreeMap::new();
        let mut provisioned = BTreeSet::new();
        let mut enrolled = BTreeSet::new();
        {
            let entries = index.directory.read().map_err(|_| Error::storage())?;
            for key in changes {
                let changed = if let Some(sid) = key.membership_session() {
                    Some((sid, Refresh::Membership))
                } else if let Some(sid) = key.observed_session() {
                    Some((sid, Refresh::Observation))
                } else {
                    key.enrollment_session()
                        .filter(|sid| entries.sessions.contains_key(*sid))
                        .map(|sid| (sid, Refresh::Enrollment))
                };
                if let Some((sid, refresh)) = changed {
                    if refresh == Refresh::Enrollment {
                        enrolled.insert(sid.to_owned());
                    }
                    touched
                        .entry(sid.to_owned())
                        .or_insert(refresh)
                        .include(refresh);
                }
                if let Some(ids) = entries.dependents.get(key) {
                    touched.extend(ids.iter().map(|id| (id.to_string(), Refresh::Membership)));
                    // These keys also retire the conversation's provisioning,
                    // whose owner must then publish or refuse each roster.
                    provisioned.extend(ids.iter().cloned());
                }
            }
        }
        if touched.is_empty() {
            return Ok(());
        }
        let mut retired = Withdrawals::default();
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        for (sid, mut refresh) in touched {
            if entries.suspended.len() as u64 >= index.limits.sessions
                && !entries.suspended.contains_key(&sid)
            {
                return Err(load::capacity());
            }
            let mut awaits_owner = provisioned.contains(sid.as_str());
            let mut enrolls = enrolled.contains(&sid);
            if let Some(ticket) = entries.suspended.get(&sid) {
                awaits_owner |= ticket.awaits_owner;
                enrolls |= ticket.enrolls;
                refresh.include(ticket.refresh);
                if let Some(settled) = ticket.settled.get() {
                    retired.invalidate(settled);
                }
            } else if refresh == Refresh::Observation
                && entries
                    .sessions
                    .get(sid.as_str())
                    .is_some_and(|session| !session.generation.current())
            {
                // An observation renews the roster it found in force. It must
                // not revive one that already waits for its owner.
                refresh = Refresh::Membership;
            }
            if let Some(current) = entries.sessions.get(sid.as_str()) {
                if let Some(roster) = current.enrollment.get() {
                    retired.invalidate(roster);
                }
                if refresh == Refresh::Membership {
                    current.suspend_presence();
                    current.withdraw_controls(&mut retired);
                }
                if refresh != Refresh::Enrollment {
                    retired.invalidate(&current.generation);
                    current.withdraw_offers(&mut retired);
                }
            }
            let ticket = Arc::new(Ticket {
                refresh,
                awaits_owner,
                enrolls,
                movement: OnceLock::new(),
                settled: OnceLock::new(),
            });
            entries.suspended.insert(sid.clone(), ticket.clone());
            pending.insert(sid, ticket);
        }
        Ok(())
    }

    /// Members of the retired rosters whose removal has committed. They lose
    /// access now, not when the owner publishes the roster without them.
    fn departed(index: &Installed, c: &Connection, pending: &Suspended) -> Vec<(String, String)> {
        let mut listed = Vec::new();
        if let Ok(entries) = index.directory.read() {
            for id in pending.iter().filter(|(_, t)| t.awaits_owner).map(|p| p.0) {
                let Some(session) = entries.sessions.get(id.as_str()) else {
                    continue;
                };
                let cid = &session.view.session.conversation_id;
                for (pid, m) in session.original.iter().filter(|(_, m)| m.active) {
                    let member = (cid.clone(), m.identity.clone(), m.epoch);
                    listed.push(((id.clone(), pid.clone()), member));
                }
            }
        }
        listed.retain(|(_, (cid, identity, epoch))| {
            match crate::audience::member(c, identity, cid, true) {
                Ok(current) => current.membership_epoch != *epoch,
                Err(refused) => refused.code == "forbidden",
            }
        });
        listed.into_iter().map(|(place, _)| place).collect()
    }

    /// The live connections each member still has on the older path, read
    /// from the commit that changed them.
    fn enrolled(index: &Installed, c: &Connection, pending: &Suspended) -> Vec<Enrolled> {
        let Some(owner) = index.owner.upgrade() else {
            return Vec::new();
        };
        let changed = pending.iter().filter(|(_, t)| t.enrolls).map(|p| p.0);
        changed
            .map(|sid| {
                let count = crate::peer_authority::legacy_connection_counts;
                (sid.clone(), count(c, sid, owner.runtime_epoch()).ok())
            })
            .collect()
    }

    pub(crate) fn settle(&self, c: &Connection, pending: Suspended, clean: bool) {
        let Some(index) = self.0.get() else { return };
        let departed = if clean {
            Self::departed(index, c, &pending)
        } else {
            Vec::new()
        };
        let enrolled = Self::enrolled(index, c, &pending);
        let mut retired = Withdrawals::default();
        let Ok(mut entries) = index.directory.write() else {
            return;
        };
        for (id, pid) in departed {
            entries.depart(&id, &pid);
        }
        for (id, counts) in enrolled {
            if let Some(session) = entries.sessions.get_mut(id.as_str()) {
                for (pid, member) in &mut session.original {
                    // An unreadable count matches no list of connections.
                    member.enrolled = counts.as_ref().map_or(usize::MAX, |counts| {
                        let key = (pid.clone(), member.epoch);
                        counts.get(&key).copied().unwrap_or(0)
                    });
                }
            }
        }
        for (id, ticket) in pending {
            if !entries
                .suspended
                .get(&id)
                .is_some_and(|active| Arc::ptr_eq(active, &ticket))
            {
                continue;
            }
            entries.suspended.remove(&id);
            if let Some(settled) = ticket.settled.get() {
                retired.invalidate(settled);
            }
            // Provisioning changes close grants synchronously. The conversation
            // owner publishes the new generation after reconciling withdrawals.
            // A connection observation does not change membership or role.
            if let Some(current) = entries.sessions.get_mut(id.as_str()) {
                let published = ticket.movement.get().is_some_and(|m| {
                    m.confirmed.get().is_some()
                        && m.published
                            .get()
                            .is_some_and(|g| g.current() && g.same(&current.generation))
                });
                if clean && published {
                    for present in current.original.values().filter_map(|m| m.presence.get()) {
                        present.settle(&mut retired);
                    }
                    continue;
                }
                if clean && ticket.refresh != Refresh::Membership {
                    current.enrollment.take();
                    if ticket.refresh == Refresh::Observation {
                        current.generation = Generation::default();
                    }
                } else {
                    current.suspend_presence();
                    current.withdraw_controls(&mut retired);
                    retired.invalidate(&current.generation);
                    current.withdraw_offers(&mut retired);
                    if ticket.awaits_owner && current.owner == Owner::Watching {
                        current.owner = Owner::Publishing;
                    }
                }
            }
        }
    }
}
