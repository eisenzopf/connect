//! Preserve physical presence through a role change. A disappearing member,
//! a different epoch, revoked authority, or loss of accepted codecs ends it.
//! An already issued media grant always belongs to one exact role revision.
use super::*;
use arc_swap::ArcSwap;
use std::sync::atomic::{AtomicBool, Ordering};

struct Roles {
    session: Arc<crate::session_control::SessionProjection>,
    room: String,
    presence: String,
    grant: Generation,
}

pub(crate) struct Presence {
    pub(crate) life: Generation,
    suspended: AtomicBool,
    roles: ArcSwap<Roles>,
}

impl Member {
    pub(super) fn presence(&self, session: &Session, role: &str) -> Arc<Presence> {
        self.presence
            .get_or_init(|| {
                Arc::new(Presence {
                    life: Generation::default(),
                    suspended: AtomicBool::new(false),
                    roles: ArcSwap::from_pointee(Roles {
                        session: session.view.clone(),
                        room: self.role.clone(),
                        presence: role.into(),
                        grant: Generation::default(),
                    }),
                })
            })
            .clone()
    }
}

impl Presence {
    /// A scheduling witness only. Projection still rechecks the exact
    /// member, role and publication while the control grant is held.
    pub(crate) fn role_generation(&self) -> Generation {
        self.roles.load().grant.clone()
    }
    pub(crate) fn active(&self) -> bool {
        self.life.current() && !self.suspended.load(Ordering::Acquire)
    }
    pub(crate) fn project(&self, view: &mut crate::PeerConnectionProjection) -> Result<Generation> {
        if !self.life.current() {
            return Err(Error::forbidden());
        }
        if self.suspended.load(Ordering::Acquire) {
            return Err(Error::new("authority-busy", "Session presence is changing"));
        }
        let roles = self.roles.load();
        view.presence_role.clone_from(&roles.presence);
        view.session.actor.role.clone_from(&roles.room);
        view.session.session.clone_from(&roles.session.session);
        view.session.conversation_revision = roles.session.conversation_revision;
        if !self.active() || !roles.grant.current() {
            return Err(Error::new("authority-busy", "Session role is changing"));
        }
        Ok(roles.grant.clone())
    }
}

impl Session {
    pub(super) fn suspend_presence(&self) {
        for old in self.original.values().filter_map(|m| m.presence.get()) {
            old.suspended.store(true, Ordering::Release);
        }
    }

    /// The directory writer runs this only after the exact ticket settled.
    /// Installation happens before the old physical lifetime is continued.
    pub(super) fn transfer_presence(&self, next: Option<&Session>, withdrawals: &mut Withdrawals) {
        let compatible = next.filter(|new| {
            self.tenant == new.tenant
                && self.source == new.source
                && self.view.initiator_identity == new.view.initiator_identity
                && self.view.session.conversation_id == new.view.session.conversation_id
                && self.view.conversation_k == new.view.conversation_k
                && new.view.is_open()
                && matches!(
                    new.view.session.state.as_str(),
                    "accepted" | "ready" | "active"
                )
                && self.view.session.media == new.view.session.media
                && self.view.session.capabilities_offer == new.view.session.capabilities_offer
                && new
                    .original
                    .iter()
                    .filter(|(_, m)| m.active)
                    .all(|(pid, member)| {
                        self.original.get(pid).is_some_and(|old| {
                            old.active
                                && old.epoch == member.epoch
                                && old.identity == member.identity
                        })
                    })
        });
        for (pid, prior) in &self.original {
            let Some(shared) = prior.presence.get() else {
                continue;
            };
            let Some((new, member, role)) = compatible.and_then(|new| {
                let member = new.original.get(pid)?;
                let role = member.present_role.as_ref()?;
                (member.active
                    && member.epoch == prior.epoch
                    && member.identity == prior.identity
                    && member.kind == prior.kind
                    && member.accepted == prior.accepted)
                    .then_some((new, member, role))
            }) else {
                withdrawals.invalidate(&shared.life);
                continue;
            };
            if member.presence.set(shared.clone()).is_err() {
                withdrawals.invalidate(&shared.life);
                continue;
            }
            let old = shared.roles.load();
            let grant = if role == &old.presence && member.role == old.room {
                old.grant.clone()
            } else {
                withdrawals.invalidate(&old.grant);
                Generation::default()
            };
            shared.roles.store(Arc::new(Roles {
                session: new.view.clone(),
                room: member.role.clone(),
                presence: role.clone(),
                grant,
            }));
            shared.suspended.store(false, Ordering::Release);
        }
    }
}
