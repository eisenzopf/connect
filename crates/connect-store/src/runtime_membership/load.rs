//! The Session owner supplies a typed, confirmed projection. Never rebuild
//! live rights from a second set of SQLite Session rows.
use super::*;
use connect_protocol::{membership::MemberView, session_control::SessionView};
use std::sync::atomic::Ordering;

/// The accepted manager decision identifies policy work. Physical
/// application still requires a witnessed connection-specific result.
#[derive(Clone)]
pub struct RuntimeCodecPolicy {
    pub request: connect_protocol::session_control::Request,
    pub issuer: String,
    pub participant: String,
    pub epoch: u64,
    pub revision: u64,
}

#[derive(Clone)]
pub struct RuntimeRoster {
    pub closed: bool,
    pub codec_policy: Option<RuntimeCodecPolicy>,
    pub record_retention: Option<connect_protocol::record_retention::Policy>,
    pub terminal_reason_code: Option<u64>,
    pub record_connections: Vec<serde_json::Value>,
    pub counterpart_identity: String,
    pub session: SessionView,
    pub reconnect_deadline: Option<i64>,
    pub initiator_identity: String,
    pub conversation_k: i64,
    pub conversation_revision: u64,
    pub tenant: String,
    pub members: Vec<RuntimeRosterMember>,
}

#[derive(Clone)]
pub struct RuntimeRosterMember {
    pub invitation: Option<Arc<RuntimeInvitation>>,
    pub member: MemberView,
    pub state: String,
    pub role: String,
    pub accepted: Option<serde_json::Value>,
}

pub(super) fn capacity() -> Error {
    Error::new(
        "capacity-exceeded",
        "Runtime Session membership bound exceeded",
    )
}

impl Session {
    pub(super) fn blocks_idle(&self) -> bool {
        !matches!(
            self.view.session.state.as_str(),
            "ended" | "rejected" | "cancelled" | "failed"
        )
    }
}

impl RuntimeRoster {
    fn build(
        self,
        authority: Option<std::sync::Weak<dyn crate::RuntimeSessionMedia>>,
    ) -> Result<Session> {
        let mut original = HashMap::with_capacity(self.members.len());
        let mut identities = HashSet::new();
        for entry in self.members {
            let m = entry.member;
            if m.conversation_id != self.session.conversation_id
                || m.membership_epoch == 0
                || !identities.insert(m.identity_id.clone())
                || original.contains_key(&m.participant_id)
            {
                return Err(Error::forbidden());
            }
            let state = entry.state.as_str();
            if !matches!(state, "present" | "invited" | "left" | "removed") {
                return Err(Error::storage());
            }
            original.insert(
                m.participant_id,
                Member {
                    invitation: entry.invitation,
                    presence: OnceLock::new(),
                    assistant: OnceLock::new(),
                    session_role: entry.role.clone(),
                    left: state == "left",
                    invited: state == "invited",
                    identity: m.identity_id,
                    epoch: m.membership_epoch,
                    active: m.active && state != "removed",
                    enrolled: 0,
                    present_role: (state == "present").then_some(entry.role),
                    affected_by_end: matches!(state, "present" | "invited"),
                    kind: m.kind,
                    role: m.role,
                    accepted: entry.accepted.map(Arc::new),
                },
            );
        }
        Ok(Session {
            closing_hosts: Default::default(),
            owner: Owner::Watching,
            codec_policy: self.codec_policy.map(Arc::new),
            counterpart: self.counterpart_identity,
            id: self.session.id.as_str().into(),
            tenant: self.tenant,
            source: Some(self.initiator_identity.clone()),
            reconnect_deadline: self.reconnect_deadline,
            original,
            identities,
            view: Arc::new(crate::session_control::SessionProjection {
                session: self.session,
                initiator_identity: self.initiator_identity,
                conversation_k: self.conversation_k,
                conversation_revision: self.conversation_revision,
                closed: self.closed,
                authority,
            }),
            generation: Generation::default(),
            status_reads: OnceLock::new(),
            controls: OnceLock::new(),
            connection_ends: OnceLock::new(),
            offers: OnceLock::new(),
            enrollment: OnceLock::new(),
            audience: OnceLock::new(),
            silent: Default::default(),
        })
    }
}

impl Store {
    /// A complete roster of an owner that watches it, for a Store without the
    /// Session owner. The Session owner names the directory it built from.
    pub fn publish_runtime_roster(&self, roster: RuntimeRoster) -> Result<()> {
        self.install_runtime_roster(roster, None)
    }

    /// Called on the durable receipt lane. No SQL, blocking IO or host callback.
    ///
    /// A save that began before a membership change still publishes its result,
    /// with the members it knew. It updates the Session but grants nothing in
    /// place of a retired roster. Whether somebody will publish the next one
    /// follows from a finished activation of this directory, otherwise from the
    /// roster it replaces. The revision cannot tell: not every change raises it.
    pub fn publish_provisioned_roster(
        &self,
        roster: RuntimeRoster,
        directory: &crate::RuntimeSessionDirectory,
    ) -> Result<()> {
        self.install_runtime_roster(roster, Some(directory))
    }

    fn install_runtime_roster(
        &self,
        roster: RuntimeRoster,
        directory: Option<&crate::RuntimeSessionDirectory>,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        #[cfg(any(test, feature = "test-support"))]
        if index.lose_next.swap(false, Ordering::AcqRel) {
            return Err(Error::storage());
        }
        let mut terminal = terminal_records::Pending::capture(&roster, index)?;
        if roster.closed && terminal.is_none() {
            return Err(Error::forbidden());
        }
        let mut next = roster.build(owner.session_media.get().cloned())?;
        let ended = !next.blocks_idle();
        // Reads of a changing presence are refused as busy until this
        // installs it. Nothing else here releases SQL or a guard, so tell
        // the waiters once the directory is unlocked.
        let _settled = crate::wake::Released(self.authority.release_signal().clone());
        let id = next.id.clone();
        let mut retired = Withdrawals::default();
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let mut moving = false;
        let mut waiting = false;
        if let Some(ticket) = entries.suspended.get(id.as_ref()) {
            ticket.project_roles(&mut next)?;
            moving = ticket.movement.get().is_some();
        }
        if next.original.len() > index.limits.participants
            || (!ended
                && entries.open >= index.limits.sessions
                && !entries.sessions.contains_key(id.as_ref()))
        {
            return Err(capacity());
        }
        if let Some(old) = entries.sessions.get(id.as_ref()) {
            if old.view.conversation_k != next.view.conversation_k
                || old.tenant != next.tenant
                || old.view.session.conversation_id != next.view.session.conversation_id
                || old.view.conversation_revision > next.view.conversation_revision
                || (old.view.closed && !next.view.closed)
                || old.view.session.topology_revision > next.view.session.topology_revision
            {
                return Err(Error::forbidden());
            }
            // The first publication enqueues the terminal record under this
            // same directory lock. Only a successful handoff to the record
            // writer removes that work. Refreshing an identical terminal
            // receipt must neither replace a pending item nor requeue it.
            if terminal.is_some() && old.view.session == next.view.session {
                terminal = None;
            }
            for (pid, m) in &mut next.original {
                // A removal is final for its epoch, whatever the publisher knew.
                m.active &= old
                    .original
                    .get(pid)
                    .is_none_or(|v| v.active || v.identity != m.identity || v.epoch != m.epoch);
                if let Some(prior) = old.original.get(pid).filter(|v| {
                    v.identity == m.identity && v.epoch == m.epoch && m.present_role.is_some()
                }) {
                    m.enrolled = prior.enrolled;
                }
            }
            next.keep_silent(old);
        }
        if let Some(directory) = directory {
            let old = entries.sessions.get(id.as_ref());
            let current = directory.current();
            // A movement publishes from the directory that its own commit
            // retires, and settles that itself.
            waiting = !moving && !current && old.is_none_or(|old| !old.generation.current());
            let answered = (current && directory.watched())
                || old.map_or_else(|| directory.watched(), |old| old.owner != Owner::GaveUp);
            next.owner = match (answered, old) {
                (false, _) => Owner::GaveUp,
                (true, Some(old)) if waiting => old.owner,
                (true, None) if waiting => Owner::Publishing,
                (true, _) => Owner::Watching,
            };
            if waiting {
                retired.invalidate(&next.generation);
            }
        }
        // Retiring a main does not elect an existing parallel Session. Only
        // the journal's next selected opening supersedes that historical flag.
        if next.view.session.is_main && !entries.sessions.contains_key(id.as_ref()) {
            let room = Key::new("conversation", &next.view.session.conversation_id, None);
            let previous = entries
                .dependents
                .get(&room)
                .into_iter()
                .flatten()
                .find(|sid| {
                    entries
                        .sessions
                        .get(sid.as_ref())
                        .is_some_and(|s| s.view.session.is_main)
                })
                .cloned();
            if let Some(previous) = previous {
                let prior = entries
                    .sessions
                    .get_mut(&previous)
                    .ok_or_else(Error::storage)?;
                Arc::make_mut(&mut prior.view).session.is_main = false;
            }
        }
        let moved = entries
            .suspended
            .get(id.as_ref())
            .and_then(|ticket| ticket.movement.get());
        if let Some(change) = moved {
            change
                .published
                .set(next.generation.clone())
                .map_err(|_| Error::storage())?;
        }
        let defer_resume = waiting || moving;
        entries.bindings.reconcile(&next);
        let previous = entries.remove(&id, &mut retired);
        // SessionProjection::is_open concerns the Conversation fence.
        // Idle eligibility instead follows the Session terminal state.
        let released = previous
            .as_ref()
            .filter(|old| old.blocks_idle() && !next.blocks_idle())
            .map(|old| old.view.session.conversation_id.clone());
        let result = entries.install(next, &index.limits);
        if let Some(prior) = previous {
            let current = entries.sessions.get(id.as_ref());
            prior.transfer_controls(current, &mut retired);
            prior.transfer_presence(current, defer_resume, &mut retired);
            prior.transfer_audience(current, &mut retired);
            if let Some(enrollment) = prior.enrollment.get() {
                retired.invalidate(enrollment);
            }
        }
        result?;
        let wake = if let Some(record) = terminal {
            if let std::collections::btree_map::Entry::Vacant(slot) =
                entries.records.entry(id.to_string())
            {
                slot.insert(Arc::new(record));
                true
            } else {
                false
            }
        } else {
            false
        };
        drop(entries);
        if ended {
            owner.session_offers.release_private_moves(&id, None);
        }
        drop(retired);
        if let Some(cid) = released {
            owner.session_idle_changed(&cid);
        }
        if wake {
            owner.store_changed(&[crate::StoreChange::RecordWork], false, &[]);
        }
        Ok(())
    }

    /// The finished activation of this directory watches it from here on, and
    /// answers for every roster of the conversation once it is retired.
    pub fn watch_runtime_rosters(&self, directory: &crate::RuntimeSessionDirectory) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let _settled = crate::wake::Released(self.authority.release_signal().clone());
        let room = Key::new("conversation", &directory.conversation, None);
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let entries = &mut *entries;
        directory.set_watched(true);
        for id in entries.dependents.get(&room).into_iter().flatten() {
            let suspended = entries.suspended.contains_key(id.as_ref());
            let Some(session) = entries.sessions.get_mut(id) else {
                continue;
            };
            if session.owner != Owner::GaveUp {
                continue;
            }
            if session.generation.current() || suspended {
                session.owner = Owner::Watching;
            } else if !directory.current() {
                // Retired since it was published, together with the directory.
                session.owner = Owner::Publishing;
            }
        }
        Ok(())
    }

    /// The owner that watched this directory could not publish the next one.
    /// Saves that still name it start no new wait either.
    pub fn abandon_runtime_rosters(
        &self,
        directory: &crate::RuntimeSessionDirectory,
    ) -> Result<()> {
        directory.set_watched(false);
        self.refuse_awaited_rosters(&directory.conversation, None)
    }

    /// The owner cannot publish the rosters that a provisioning change retired.
    /// Their readers must learn that this is final instead of waiting for it.
    /// That holds for later changes too, because nobody watches for them any
    /// more. Only a later finished activation starts that again.
    pub fn refuse_awaited_rosters(&self, cid: &str, only: Option<&str>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let _settled = crate::wake::Released(self.authority.release_signal().clone());
        let room = Key::new("conversation", cid, None);
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let entries = &mut *entries;
        for id in entries.dependents.get(&room).into_iter().flatten() {
            if only.is_none_or(|sid| sid == id.as_ref()) {
                if let Some(session) = entries.sessions.get_mut(id) {
                    session.owner = Owner::GaveUp;
                }
            }
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn lose_next_runtime_roster_for_test(&self) {
        let owner = self.require_runtime_owner().unwrap();
        let index = owner.memberships.0.get().unwrap();
        assert!(!index.lose_next.swap(true, Ordering::AcqRel));
    }

    /// A change was saved or may have been saved, and its roster never came.
    /// Compare that roster with the one still installed here. Whatever it
    /// would have ended or narrowed ends now. Whatever it would have given
    /// is not given. Without a roster to compare, everybody loses.
    ///
    /// `projected` says that the owner's own projection holds the change.
    /// Then its next roster is true and decides. Otherwise the outcome is
    /// unclear, the owner may still project the old role, and no later
    /// roster brings these people back in the same appearance.
    /// Memory only, so it cannot fail because storage is slow or gone.
    pub fn lose_runtime_roster(
        &self,
        sid: &str,
        next: Option<RuntimeRoster>,
        projected: bool,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        // A roster that could not have been installed proves nothing.
        let next = next.and_then(|roster| roster.build(None).ok());
        let next = next.filter(|new| new.id.as_ref() == sid);
        let over = next.as_ref().is_none_or(|new| !new.blocks_idle());
        let mut ended = Withdrawals::default();
        // A writer that panicked must not keep anybody's audio open.
        let mut entries = index.directory.write().unwrap_or_else(|e| e.into_inner());
        let Directory {
            sessions, bindings, ..
        } = &mut *entries;
        if let Some(live) = sessions.get_mut(sid) {
            if live.lose(next.as_ref(), projected, &mut ended) {
                bindings.reconcile(live);
            }
        }
        drop(entries);
        if over {
            owner.session_offers.release_private_moves(sid, None);
        }
        drop(ended);
        Ok(())
    }

    /// An end (`None`, everybody) or a leave is admitted, and its record has
    /// to wait for an earlier change of this Session. Whoever goes has no
    /// media in either direction from here on. No later roster gives it back
    /// to the same appearance, also when that record fails: only the recorded
    /// departure ends this, and a new invitation starts a new presence.
    /// Memory only, so it cannot fail because storage is slow or gone.
    pub fn silence_runtime_roster(&self, sid: &str, who: Option<&str>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let _settled = crate::wake::Released(self.authority.release_signal().clone());
        let mut ended = Withdrawals::default();
        let mut entries = index.directory.write().unwrap_or_else(|e| e.into_inner());
        let Directory {
            sessions, bindings, ..
        } = &mut *entries;
        let live = sessions.get_mut(sid).ok_or_else(Error::forbidden)?;
        if live.silence(who, &mut ended)? {
            bindings.reconcile(live);
        }
        drop(entries);
        drop(ended);
        Ok(())
    }

    pub fn withdraw_runtime_roster(&self, sid: &str) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let _settled = crate::wake::Released(self.authority.release_signal().clone());
        let mut retired = Withdrawals::default();
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        entries.bindings.retire(sid);
        let removed = entries.remove(sid, &mut retired);
        if let Some(prior) = &removed {
            prior.withdraw_controls(&mut retired);
            prior.transfer_presence(None, false, &mut retired);
            prior.transfer_audience(None, &mut retired);
            if let Some(enrollment) = prior.enrollment.get() {
                retired.invalidate(enrollment);
            }
        }
        drop(entries);
        owner.session_offers.release_private_moves(sid, None);
        drop(retired);
        if let Some(prior) = removed.filter(Session::blocks_idle) {
            owner.session_idle_changed(&prior.view.session.conversation_id);
        }
        Ok(())
    }
}

impl Index {
    pub(crate) fn projected(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<crate::session_control::SessionProjection> {
        self.inspect(sid, |live| {
            if live.view.session.conversation_id != cid {
                return Err(Error::forbidden());
            }
            Ok((*live.view).clone())
        })?
        .ok_or_else(Error::forbidden)
    }

    /// Fault injection for a candidate whose Session kind disagrees with
    /// the directory. Either AI designation must require provider readiness.
    #[cfg(test)]
    pub(crate) fn phone_kind_for_test(
        &self,
        sid: &str,
        pid: &str,
        kind: connect_protocol::provisioning::IdentityKind,
    ) {
        let mut directory = self.0.get().unwrap().directory.write().unwrap();
        let member = directory
            .sessions
            .get_mut(sid)
            .unwrap()
            .original
            .get_mut(pid)
            .unwrap();
        assert!(member.active && !member.left);
        assert_ne!(member.kind, kind);
        member.kind = kind;
    }

    /// Replace only the accepted audio preference. Keep the same live
    /// appearance so signal and closure tests still exercise that original.
    #[cfg(test)]
    pub(crate) fn narrow_phone_codecs_for_test(&self, sid: &str, pid: &str) {
        let mut retire = Withdrawals::default();
        let mut directory = self.0.get().unwrap().directory.write().unwrap();
        let session = directory.sessions.get_mut(sid).unwrap();
        let member = session.original.get_mut(pid).unwrap();
        assert!(member.active && !member.left);
        let narrowed = Arc::new(serde_json::json!({"audio":["g.711-a"]}));
        assert_ne!(member.accepted.as_ref(), Some(&narrowed));
        member.accepted = Some(narrowed.clone());
        if let Some(status) = session.status_reads.take() {
            retire.invalidate(&status);
        }
        if let Some(offers) = session.offers.take() {
            retire.invalidate(&offers);
        }
        retire.invalidate(&session.generation);
        session.generation = Generation::default();
        if let Some(presence) = member.presence.get() {
            presence.narrow_for_test(narrowed, &mut retire);
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn withdraw_test_video(&self, sid: &str, pid: &str, epoch: u64) -> Result<()> {
        let index = self.0.get().ok_or_else(Error::storage)?;
        let mut retire = Withdrawals::default();
        let mut directory = index.directory.write().map_err(|_| Error::storage())?;
        let session = directory
            .sessions
            .get_mut(sid)
            .ok_or_else(Error::forbidden)?;
        let m = session
            .original
            .get_mut(pid)
            .filter(|p| p.epoch == epoch && p.present_role.is_some())
            .ok_or_else(Error::forbidden)?;
        let accepted = Arc::make_mut(m.accepted.as_mut().ok_or_else(Error::forbidden)?)
            .as_object_mut()
            .ok_or_else(Error::forbidden)?;
        if !["audio", "video"].iter().all(|kind| {
            accepted
                .get(*kind)
                .and_then(|v| v.as_array())
                .is_some_and(|v| !v.is_empty())
        }) {
            return Err(Error::forbidden());
        }
        accepted.remove("video");
        if let Some(status) = session.status_reads.take() {
            retire.invalidate(&status);
        }
        if let Some(offers) = session.offers.take() {
            retire.invalidate(&offers);
        }
        retire.invalidate(&session.generation);
        session.generation = Generation::default();
        if let Some(presence) = m.presence.get() {
            let narrowed = m.accepted.clone().ok_or_else(Error::storage)?;
            presence.narrow_for_test(narrowed, &mut retire);
        }
        Ok(())
    }
}
