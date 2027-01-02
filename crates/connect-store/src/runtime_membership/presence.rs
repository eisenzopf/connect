//! Preserve physical presence through a role change. A disappearing member,
//! a different epoch or revoked authority ends it. Another person's arrival
//! or departure does not, nor does adding media. A withdrawn RTP format ends
//! the routes that use it, and an unnamed use of the appearance as a whole.
//! An already issued media grant always belongs to one exact role revision.
use super::*;
use arc_swap::ArcSwap;
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) mod rights;
use rights::Formats;

struct Roles {
    session: Arc<crate::session_control::SessionProjection>,
    room: String,
    presence: String,
    accepted: Option<Arc<serde_json::Value>>,
    grant: Generation,
    /// Each RTP format this person may use, with its own lifetime.
    formats: Arc<Formats>,
}

pub(crate) struct Presence {
    pub(crate) life: Generation,
    suspended: AtomicBool,
    media_changed: OnceLock<event_listener::Event>,
    settling: std::sync::Mutex<Option<Generation>>,
    /// A telephone line or a movement holds this appearance as a whole and
    /// names no formats, so losing any format ends the appearance.
    whole: AtomicBool,
    roles: ArcSwap<Roles>,
    /// The role a movement is about to give, and the grant it will carry.
    next: std::sync::Mutex<Option<(String, Generation)>>,
}

/// One physical presence in exactly one role. Media granted under it ends
/// with that role, whichever kind of offer opened the connection.
#[derive(Clone)]
pub(crate) struct RoleGrant {
    presence: Arc<Presence>,
    role: Generation,
    /// The grant ends when any of these formats is withdrawn. An installed
    /// route narrows them to the ones it uses.
    formats: Arc<Formats>,
}

/// How a packet path reads a right while a change of its Session is saved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    /// The right is in force now. Only this admits a packet.
    InForce,
    /// The right has not ended. It may be paused and resume unchanged, so a
    /// packet can wait for it within its own age.
    MayResume,
}

impl RoleGrant {
    pub(crate) fn watch_media(&self, watch: &mut crate::media_authorization::Watch) {
        watch.generation(&self.role);
        watch.generation(&self.presence.life);
        for lifetime in self.formats.values() {
            watch.generation(lifetime);
        }
        watch.listen(self.presence.media_changes());
    }
    pub(crate) fn current(&self) -> bool {
        self.role.current() && self.presence.active() && self.formats_current()
    }
    pub(crate) fn terminal(&self) -> bool {
        !self.role.current() || !self.presence.life.current() || !self.formats_current()
    }
    /// This person still appears in the Session, in whatever role. A read
    /// that the Store holds for a phone ends with that appearance even when
    /// nothing was written, as when an end waits for its record.
    pub(crate) fn appears(&self) -> bool {
        self.presence.life.current()
    }
    pub(crate) fn watch_appearance(&self, watch: &mut crate::media_authorization::Watch) {
        watch.generation(&self.presence.life);
    }
    fn formats_current(&self) -> bool {
        self.formats.values().all(Generation::current)
    }
    /// The same grant for a route that uses only `formats`. Withdrawing any
    /// other format leaves the route in place.
    pub(crate) fn selected(
        &self,
        formats: &std::collections::BTreeSet<crate::EstablishedRtpFormat>,
    ) -> Result<Self> {
        let mut held = Formats::new();
        for format in formats {
            let lifetime = self.formats.get(format).ok_or_else(Error::forbidden)?;
            held.insert(format.clone(), lifetime.clone());
        }
        Ok(Self {
            formats: Arc::new(held),
            ..self.clone()
        })
    }
    /// Whether this person may still use reliable Data. Withdrawing Data
    /// leaves the person's other media connected, so a Data read asks here.
    pub(crate) fn permits_data(&self) -> bool {
        let roles = self.presence.roles.load();
        let session = &roles.session.session;
        roles.accepted.as_deref().is_some_and(|accepted| {
            rights::data(
                &session.media,
                session.capabilities_offer.as_ref(),
                accepted,
            )
        })
    }
    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.presence, &other.presence) && self.role.same(&other.role)
    }

    /// The grant this presence holds once it has `role`. A cut seals its
    /// routes before the Session owner publishes the role it gives. If any
    /// other role is published first, this grant ends with it.
    pub(crate) fn given(&self, role: &str) -> Self {
        let mut overtaken = Withdrawals::default();
        let mut next = self.presence.next.lock().unwrap_or_else(|e| e.into_inner());
        let roles = self.presence.roles.load();
        let generation = if roles.presence == role {
            roles.grant.clone()
        } else {
            match next.as_ref().filter(|(expected, _)| expected == role) {
                Some((_, grant)) => grant.clone(),
                None => {
                    let grant = Generation::default();
                    if let Some((_, old)) = next.replace((role.into(), grant.clone())) {
                        overtaken.invalidate(&old);
                    }
                    grant
                }
            }
        };
        drop(next);
        Self {
            presence: self.presence.clone(),
            role: generation,
            formats: self.formats.clone(),
        }
    }
}

impl Member {
    /// The caller holds the directory, so the role cannot change meanwhile.
    pub(super) fn grant(&self, session: &Session, role: &str) -> RoleGrant {
        let presence = self.presence(session, role);
        let roles = presence.roles.load();
        RoleGrant {
            role: roles.grant.clone(),
            formats: roles.formats.clone(),
            presence: presence.clone(),
        }
    }

    pub(super) fn presence(&self, session: &Session, role: &str) -> Arc<Presence> {
        self.presence
            .get_or_init(|| {
                Arc::new(Presence {
                    life: Generation::default(),
                    suspended: AtomicBool::new(false),
                    media_changed: OnceLock::new(),
                    settling: std::sync::Mutex::default(),
                    whole: AtomicBool::new(false),
                    roles: ArcSwap::from_pointee(Roles {
                        session: session.view.clone(),
                        room: self.role.clone(),
                        presence: role.into(),
                        accepted: self.accepted.clone(),
                        grant: Generation::default(),
                        formats: Arc::new(rights::formats(
                            &session.view.session,
                            self.accepted.as_deref(),
                            &Formats::new(),
                        )),
                    }),
                    next: std::sync::Mutex::default(),
                })
            })
            .clone()
    }
}

impl Presence {
    /// The next settled change. Listen before reading `active`.
    pub(crate) fn media_changes(&self) -> event_listener::EventListener {
        self.media_changed.get_or_init(Default::default).listen()
    }
    pub(super) fn observe_telephone_role(self: &Arc<Self>) -> RuntimeTelephoneRole {
        RuntimeTelephoneRole {
            physical: self.clone(),
            roles: self.roles.load_full(),
        }
    }

    /// End this whole appearance when it loses any RTP format.
    pub(super) fn hold_whole(&self) {
        self.whole.store(true, Ordering::Release);
    }

    /// A scheduling witness only. Projection still rechecks the exact
    /// member, role and publication while the control grant is held.
    pub(crate) fn role_generation(&self) -> Generation {
        self.roles.load().grant.clone()
    }
    pub(crate) fn active(&self) -> bool {
        self.holds(Reading::InForce)
    }
    pub(super) fn holds(&self, reading: Reading) -> bool {
        (reading == Reading::MayResume || !self.suspended.load(Ordering::Acquire))
            && self.life.current()
    }
    // Only a watcher arriving during a write allocates a latch. Packet
    // checks remain atomic. Writer and watcher serialize the second check
    // with taking the latch, so a release before the first poll is safe.
    pub(super) fn settlement(&self) -> Option<Generation> {
        if !self.suspended.load(Ordering::Acquire) {
            return None;
        }
        let mut pending = self.settling.lock().unwrap_or_else(|e| e.into_inner());
        self.suspended
            .load(Ordering::Acquire)
            .then(|| pending.get_or_insert_with(Generation::default).clone())
    }

    pub(super) fn settle(&self, withdrawals: &mut Withdrawals) {
        self.suspended.store(false, Ordering::Release);
        if let Some(event) = self.media_changed.get() {
            event.notify(usize::MAX);
        }
        if let Some(waiter) = self
            .settling
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            withdrawals.invalidate(&waiter);
        }
    }

    pub(crate) fn require_active(&self) -> Result<()> {
        if !self.life.current() {
            return Err(Error::forbidden());
        }
        if self.suspended.load(Ordering::Acquire) {
            crate::installation_ownership::native_work_membership(|| self.settlement());
            return Err(Error::new("authority-busy", "Session presence is changing"));
        }
        Ok(())
    }

    /// The controlled subscription race narrows a live appearance. Preserve
    /// its physical grant and invalidate all work under the old acceptance.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn narrow_for_test(
        &self,
        accepted: Arc<serde_json::Value>,
        retire: &mut Withdrawals,
    ) {
        let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, pending)) = next.take() {
            retire.invalidate(&pending);
        }
        let prior = self.roles.load();
        retire.invalidate(&prior.grant);
        let formats = rights::formats(
            &prior.session.session,
            Some(accepted.as_ref()),
            &prior.formats,
        );
        rights::withdraw(&prior.formats, &formats, retire);
        self.roles.store(Arc::new(Roles {
            session: prior.session.clone(),
            room: prior.room.clone(),
            presence: prior.presence.clone(),
            accepted: Some(accepted),
            grant: Generation::default(),
            formats: Arc::new(formats),
        }));
    }
    pub(crate) fn project(
        self: &Arc<Self>,
        view: &mut crate::PeerConnectionProjection,
    ) -> Result<RoleGrant> {
        self.require_active()?;
        let roles = self.roles.load();
        // The answer can change while this appearance stays connected.
        let accepted = roles.accepted.as_deref().ok_or_else(Error::forbidden)?;
        if view.accepted_capabilities != *accepted {
            view.accepted_capabilities.clone_from(accepted);
        }
        view.presence_role.clone_from(&roles.presence);
        view.session.actor.role.clone_from(&roles.room);
        view.session.session.clone_from(&roles.session.session);
        view.session.conversation_revision = roles.session.conversation_revision;
        if !self.active() || !roles.grant.current() {
            crate::installation_ownership::native_work_membership(|| self.settlement());
            return Err(Error::new("authority-busy", "Session role is changing"));
        }
        Ok(RoleGrant {
            presence: self.clone(),
            role: roles.grant.clone(),
            formats: roles.formats.clone(),
        })
    }
}

#[cfg(test)]
impl Presence {
    pub(crate) fn grant_for_test(self: &Arc<Self>) -> RoleGrant {
        RoleGrant {
            presence: self.clone(),
            role: self.role_generation(),
            formats: self.roles.load().formats.clone(),
        }
    }
}

#[cfg(test)]
impl Index {
    pub(crate) fn present_for_test(&self, sid: &str, pid: &str) -> bool {
        let directory = self.0.get().unwrap().directory.read().unwrap();
        directory.sessions[sid].original[pid].present_role.is_some()
    }

    pub(crate) fn presence_for_test(&self, sid: &str, pid: &str) -> Arc<Presence> {
        self.inspect(sid, |live| {
            let member = live.original.get(pid).ok_or_else(Error::forbidden)?;
            let role = member.present_role.as_ref().ok_or_else(Error::forbidden)?;
            Ok(member.presence(live, role))
        })
        .unwrap()
        .unwrap()
    }

    /// The Session role as installed now, also while the room is ahead of it.
    pub(crate) fn installed_role_for_test(&self, sid: &str, pid: &str) -> String {
        let directory = self.0.get().unwrap().directory.read().unwrap();
        directory.sessions[sid].original[pid].session_role.clone()
    }
}

impl Session {
    pub(super) fn suspend_presence(&self) {
        for old in self.original.values().filter_map(|m| m.presence.get()) {
            old.suspended.store(true, Ordering::Release);
            if let Some(event) = old.media_changed.get() {
                event.notify(usize::MAX);
            }
        }
    }

    /// The same people in the same Session, still open for media.
    fn continues(&self, new: &Session) -> bool {
        self.id == new.id
            && self.tenant == new.tenant
            && self.source == new.source
            && self.view.initiator_identity == new.view.initiator_identity
            && self.view.session.conversation_id == new.view.session.conversation_id
            && self.view.conversation_k == new.view.conversation_k
            && new.view.is_open()
            && matches!(
                new.view.session.state.as_str(),
                "accepted" | "ready" | "active"
            )
    }

    /// The appearance of this member that lives on in `new`, and its role.
    fn carried<'a>(
        &self,
        new: &'a Session,
        pid: &str,
        prior: &Member,
    ) -> Option<(&'a Member, &'a String)> {
        let member = new.original.get(pid)?;
        let role = member.present_role.as_ref()?;
        (member.active
            && member.epoch == prior.epoch
            && member.identity == prior.identity
            && member.kind == prior.kind
            && rights::comparable(&self.view.session, prior, &new.view.session, member))
        .then_some((member, role))
    }

    /// Take away what a roster that never arrived would have taken. This
    /// roster stays installed for everybody else. True if anybody lost.
    pub(super) fn lose(
        &mut self,
        next: Option<&Session>,
        projected: bool,
        withdrawals: &mut Withdrawals,
    ) -> bool {
        let compatible = next.filter(|new| self.continues(new));
        let mut lost = Vec::new();
        for (pid, prior) in &self.original {
            if prior.kind == connect_protocol::provisioning::IdentityKind::Ai {
                self.transfer_assistant(pid, prior, next, withdrawals);
            }
            let Some(role) = &prior.present_role else {
                continue;
            };
            let same = compatible
                .and_then(|new| self.carried(new, pid, prior))
                .is_some_and(|(member, now)| {
                    now == role
                        && member.role == prior.role
                        && compatible.is_some_and(|new| {
                            // Its next roster withdraws only the lost media.
                            // Nobody can wait for that roster here.
                            rights::keeps(&self.view.session, prior, &new.view.session, member)
                        })
                });
            if !same {
                let presence = prior.presence(self, role);
                withdrawals.invalidate(&presence.life);
                presence.settle(withdrawals);
                lost.push(pid.clone());
            }
        }
        self.without(&lost, projected, withdrawals)
    }

    /// True if anybody lost their media by this.
    pub(super) fn silence(
        &mut self,
        who: Option<&str>,
        withdrawals: &mut Withdrawals,
    ) -> Result<bool> {
        let epoch = match who {
            Some(pid) => self.original.get(pid).ok_or_else(Error::forbidden)?.epoch,
            None => 0,
        };
        self.silent.insert(who.map(Into::into), epoch);
        let mut lost = Vec::new();
        for (pid, prior) in &self.original {
            if who.is_some_and(|id| id != pid) {
                continue;
            }
            if prior.kind == connect_protocol::provisioning::IdentityKind::Ai {
                self.transfer_assistant(pid, prior, None, withdrawals);
            }
            if let Some(role) = &prior.present_role {
                let presence = prior.presence(self, role);
                withdrawals.invalidate(&presence.life);
                presence.settle(withdrawals);
                lost.push(pid.clone());
            }
        }
        Ok(self.without(&lost, true, withdrawals))
    }

    /// The roster that replaces `old` still names people who go. They stay
    /// silent in it until their departure is recorded.
    pub(super) fn keep_silent(&mut self, old: &Session) {
        for (who, epoch) in &old.silent {
            match who {
                None => {
                    for member in self.original.values_mut() {
                        member.present_role = None;
                    }
                }
                Some(pid) => {
                    let Some(member) = self
                        .original
                        .get_mut(pid)
                        .filter(|m| m.active && m.epoch == *epoch && m.present_role.is_some())
                    else {
                        continue;
                    };
                    member.present_role = None;
                }
            }
            self.silent.insert(who.clone(), *epoch);
        }
    }

    fn without(&mut self, lost: &[String], projected: bool, withdrawals: &mut Withdrawals) -> bool {
        if lost.is_empty() {
            return false;
        }
        for pid in lost {
            if let Some(member) = self.original.get_mut(pid) {
                member.present_role = None;
                if projected {
                    member.presence.take();
                }
            }
        }
        // Commands, moves and calls prepared for the larger group end with
        // it. The people who stay prepare new ones.
        self.withdraw_controls(withdrawals);
        self.status_reads.take();
        self.connection_ends.take();
        self.offers.take();
        self.controls.take();
        for grant in [self.enrollment.take(), self.audience.take()]
            .into_iter()
            .flatten()
        {
            withdrawals.invalidate(&grant);
        }
        if self.generation.current() {
            withdrawals.invalidate(&self.generation);
            self.generation = Generation::default();
        }
        true
    }

    /// Everyone present, each in one appearance.
    fn present(&self) -> BTreeSet<(&str, &str, u64)> {
        self.original
            .iter()
            .filter(|(_, m)| m.active && m.present_role.is_some())
            .map(|(pid, m)| (pid.as_str(), m.identity.as_str(), m.epoch))
            .collect()
    }

    pub(super) fn transfer_audience(&self, next: Option<&Session>, withdrawals: &mut Withdrawals) {
        let Some(audience) = self.audience.get() else {
            return;
        };
        let kept = next.filter(|new| new.view.is_open() && new.present() == self.present());
        if !kept.is_some_and(|new| new.audience.set(audience.clone()).is_ok()) {
            withdrawals.invalidate(audience);
        }
    }

    /// A conversation movement holds the handoff until its exact writer settles.
    /// Installation happens before the old physical lifetime is continued.
    pub(super) fn transfer_presence(
        &self,
        next: Option<&Session>,
        defer_resume: bool,
        withdrawals: &mut Withdrawals,
    ) {
        if self
            .closing_hosts
            .load(std::sync::atomic::Ordering::Acquire)
        {
            if let Some(new) = next.filter(|s| {
                self.id == s.id
                    && self.tenant == s.tenant
                    && self.view.conversation_k == s.view.conversation_k
            }) {
                new.closing_hosts
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
        let compatible = next.filter(|new| self.continues(new));
        for (pid, prior) in &self.original {
            if prior.kind == connect_protocol::provisioning::IdentityKind::Ai {
                self.transfer_assistant(pid, prior, next, withdrawals);
            }
            let Some(shared) = prior.presence.get() else {
                continue;
            };
            let Some((new, member, role, formats)) = compatible.and_then(|new| {
                let (member, role) = self.carried(new, pid, prior)?;
                let old = shared.roles.load();
                let formats =
                    rights::formats(&new.view.session, member.accepted.as_deref(), &old.formats);
                let whole = shared.whole.load(Ordering::Acquire);
                (!whole || old.formats.keys().all(|f| formats.contains_key(f)))
                    .then_some((new, member, role, formats))
            }) else {
                withdrawals.invalidate(&shared.life);
                shared.settle(withdrawals);
                continue;
            };
            if member.presence.set(shared.clone()).is_err() {
                withdrawals.invalidate(&shared.life);
                shared.settle(withdrawals);
                continue;
            }
            let mut next = shared.next.lock().unwrap_or_else(|e| e.into_inner());
            let old = shared.roles.load();
            let grant = if role == &old.presence && member.role == old.room {
                old.grant.clone()
            } else {
                withdrawals.invalidate(&old.grant);
                match next.take() {
                    Some((given, grant)) if given == *role => grant,
                    overtaken => {
                        if let Some((_, grant)) = overtaken {
                            withdrawals.invalidate(&grant);
                        }
                        Generation::default()
                    }
                }
            };
            // Only the routes that use a withdrawn format end with it.
            rights::withdraw(&old.formats, &formats, withdrawals);
            shared.roles.store(Arc::new(Roles {
                session: new.view.clone(),
                room: member.role.clone(),
                presence: role.clone(),
                accepted: member.accepted.clone(),
                grant,
                formats: Arc::new(formats),
            }));
            drop(next);
            if !defer_resume {
                shared.settle(withdrawals);
            }
        }
    }
}

/// A role belongs to a single physical presence and one immutable role
/// generation. It cannot by itself authorize sending, receiving or redial.
#[derive(Clone)]
pub struct RuntimeTelephoneRole {
    physical: Arc<Presence>,
    roles: Arc<Roles>,
}

impl RuntimeTelephoneRole {
    pub(super) fn exact(&self, expected: &Arc<Presence>, reading: Reading) -> bool {
        Arc::ptr_eq(expected, &self.physical)
            && self.physical.holds(reading)
            && self.roles.grant.current()
    }

    /// Recheck the exact Session observation immediately around a role turn.
    /// A later compatible, unrelated change need not interrupt packet flow.
    pub fn observed(&self) -> bool {
        self.exact(&self.physical, Reading::InForce)
            && Arc::ptr_eq(&self.roles, &self.physical.roles.load())
    }

    pub fn role(&self) -> &str {
        &self.roles.presence
    }

    pub fn session(&self) -> &str {
        &self.roles.session.session.id
    }

    pub fn conversation(&self) -> &str {
        &self.roles.session.session.conversation_id
    }

    pub fn topology(&self) -> u64 {
        self.roles.session.session.topology_revision
    }

    pub async fn changed(&self) {
        self.roles.grant.invalidated().await;
    }
}
