//! No SQL inside a commit hook. The committing Unit suspends before visibility
//! and resolves its own ticket after SQLite has either committed or rolled back.
use super::*;

use rusqlite::Connection;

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
    fn refresh_enrollment(&mut self, observed: &Session) -> bool {
        if self.original.len() != observed.original.len()
            || !self.original.iter().all(|(pid, m)| {
                observed.original.get(pid).is_some_and(|n| {
                    n.identity == m.identity && n.epoch == m.epoch && n.active == m.active
                        && n.pending_id() == m.pending_id()
                        && n.affected_by_end == m.affected_by_end
                        && n.present_role == m.present_role
                })
            })
        {
            return false;
        }
        for (pid, m) in &mut self.original {
            m.enrolled = observed.original[pid].enrolled;
        }
        self.enrollment.take();
        true
    }

    fn dependencies(&self) -> impl Iterator<Item = Key> + '_ {
        ["conversation", "conversation-view"]
            .into_iter()
            .map(|kind| Key::new(kind, &self.view.session.conversation_id, None))
            .chain(
                self.original
                    .keys()
                    .map(|pid| Key::new("participant", pid, None)),
            )
            .chain(
                self.identities
                    .iter()
                    .chain(self.source.iter())
                    .chain(std::iter::once(&self.view.initiator_identity))
                    .map(|identity| Key::new("identity", identity, None)),
            )
    }
}

impl Directory {
    pub(super) fn install(&mut self, session: Session, limits: &Limits) -> Result<()> {
        if self.sessions.len() as u64 >= limits.sessions
            || session.original.len() > limits.participants
        {
            return Err(load::capacity());
        }
        for key in session.dependencies() {
            self.dependents
                .entry(key)
                .or_default()
                .insert(session.id.clone());
        }
        self.sessions.insert(session.id.clone(), session);
        Ok(())
    }
    fn remove(&mut self, id: &str, pending: &mut Withdrawals) -> Option<Session> {
        let previous = self.sessions.remove(id)?;
        pending.invalidate(&previous.generation);
        for key in previous.dependencies() {
            if let Some(sessions) = self.dependents.get_mut(&key) {
                sessions.remove(id);
                if sessions.is_empty() {
                    self.dependents.remove(&key);
                }
            }
        }
        Some(previous)
    }
}

impl Index {
    pub(crate) fn suspend(&self, changes: &BTreeSet<Key>, pending: &mut Suspended) -> Result<()> {
        let Some(index) = self.0.get() else {
            return Ok(());
        };
        let mut touched = std::collections::BTreeMap::new();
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
                    touched
                        .entry(sid.to_owned())
                        .or_insert(refresh)
                        .include(refresh);
                }
                if let Some(ids) = entries.dependents.get(key) {
                    touched.extend(ids.iter().map(|id| (id.to_string(), Refresh::Membership)));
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
            if let Some(ticket) = entries.suspended.get(&sid) {
                refresh.include(ticket.refresh);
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
                }
            }
            let ticket = Arc::new(Ticket {
                refresh,
                invitation: OnceLock::new(),
            });
            entries.suspended.insert(sid.clone(), ticket.clone());
            pending.insert(sid, ticket);
        }
        Ok(())
    }

    pub(crate) fn settle(&self, c: &Connection, pending: Suspended, clean: bool) {
        let Some(index) = self.0.get() else {
            return;
        };
        let limits = &index.limits;
        for (id, ticket) in pending {
            let next = if clean {
                load::one(c, &id, limits, &index.runtime)
            } else {
                Err(Error::storage())
            };
            let mut retired = Withdrawals::default();
            let Ok(mut entries) = index.directory.write() else {
                return;
            };
            if !entries
                .suspended
                .get(&id)
                .is_some_and(|active| Arc::ptr_eq(active, &ticket))
            {
                continue;
            }
            entries.suspended.remove(&id);
            if ticket.refresh == Refresh::Enrollment {
                // The same indexed read covers enrollment and membership.
                // An unpublished adapter or retirement cannot retroactively
                // invalidate another offer's frozen original Session.
                if let (Some(current), Ok(Some(observed))) =
                    (entries.sessions.get_mut(id.as_str()), &next)
                {
                    if current.refresh_enrollment(observed) {
                        continue;
                    }
                }
            }
            let previous = entries.remove(&id, &mut retired);
            // Missing active entries fail closed. A failed read can never
            // install a partial audience or retain the prior generation.
            let installed = next.and_then(|value| match value {
                Some(session) => {
                    session.install_invitation(&ticket);
                    entries.install(session, limits)
                }
                None => Ok(()),
            });
            if let Some(prior) = previous {
                prior.transfer_controls(
                    entries.sessions.get(id.as_str()),
                    ticket.refresh,
                    &mut retired,
                );
                prior.transfer_invitations(
                    entries.sessions.get(id.as_str()),
                    &mut retired,
                    ticket.invitation.get().map(Box::as_ref),
                );
                prior.transfer_presence(entries.sessions.get(id.as_str()), &mut retired);
            }
            if installed.is_err() {
                tracing::error!("Session membership refresh failed, authority withdrawn");
            }
        }
    }
}
