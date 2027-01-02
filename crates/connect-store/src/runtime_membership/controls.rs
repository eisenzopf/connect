//! Exact signed connection controls depend on the original audience and
//! current roles. A first-flow journal updates the public view independently.
//! A public offer likewise outlives a publication that changes nobody's access.
//! The broad Session generation still fences private offers, moves and Session End.
use super::*;
use crate::connection_control::private_consultation::session::Audience;

impl Index {
    /// Bind the result-free wake and its originating read to the same audience.
    /// Mutation, replay and physical control continue to use their own fences.
    pub(super) fn status_read(
        &self,
        sid: &str,
        permitted: impl FnOnce(&Session) -> bool,
    ) -> Result<Option<Generation>> {
        self.inspect(sid, |session| {
            if !permitted(session) {
                return Err(Error::forbidden());
            }
            let grant = session.status_reads.get_or_init(Generation::default);
            grant
                .current()
                .then(|| grant.clone())
                .ok_or_else(|| session.retired())
        })
    }

    pub(super) fn control_access(
        &self,
        sid: &str,
        permitted: impl FnOnce(&Session) -> bool,
    ) -> Result<Generation> {
        self.inspect_for(sid, true, |session| {
            if !permitted(session) {
                return Err(Error::forbidden());
            }
            let grant = session.controls.get_or_init(Generation::default);
            grant
                .current()
                .then(|| grant.clone())
                .ok_or_else(|| session.retired())
        })?
        .ok_or_else(Error::forbidden)
    }
}

impl Session {
    /// What a new offer depends on until its connection is ready. Only a
    /// public offer may outlive a publication. A private one stays bound to
    /// the exact roster that admitted it.
    pub(super) fn offer_access(&self, audience: &Audience) -> Result<Generation> {
        if !matches!(audience, Audience::Public) {
            return Ok(self.generation.clone());
        }
        let grant = self.offers.get_or_init(Generation::default);
        grant
            .current()
            .then(|| grant.clone())
            .ok_or_else(|| self.retired())
    }

    pub(super) fn withdraw_controls(&self, retired: &mut Withdrawals) {
        if let Some(grant) = self.offers.get() {
            retired.invalidate(grant);
        }
        if let Some(grant) = self.status_reads.get() {
            retired.invalidate(grant);
        }
        if let Some(grant) = self.connection_ends.get() {
            retired.invalidate(grant);
        }
        if let Some(grant) = self.controls.get() {
            retired.invalidate(grant);
        }
    }

    pub(super) fn transfer_controls(&self, next: Option<&Session>, retired: &mut Withdrawals) {
        // A completed cut advances topology while its status response or
        // wake can still be in flight. Reconnect grace can likewise be
        // retired by the very offer being observed. Preserve only reads,
        // only across these publications and only for the exact audience.
        if let Some(grant) = self.status_reads.get() {
            let preserved = grant.current()
                && next.is_some_and(|new| {
                    let a = &self.view.session;
                    let b = &new.view.session;
                    let grace = a == b && self.reconnect_deadline != new.reconnect_deadline;
                    (grace || self.cut(new))
                        && self.counterpart == new.counterpart
                        && self.same_audience(new)
                        && new.status_reads.set(grant.clone()).is_ok()
                });
            if !preserved {
                retired.invalidate(grant);
            }
        }
        // A final connection.end waits for its own journaled departure.
        // Arming reconnect grace republishes the same roster before the
        // reply, and somebody else's device move may come between as well.
        // Preserve only that connection's termination permission, across a
        // deadline-only refresh or that one cut. A role or membership change,
        // explicit withdrawal or other Session revision still fences it.
        if let Some(grant) = self.connection_ends.get() {
            let preserved = grant.current()
                && next.is_some_and(|new| {
                    let grace = self.reconnect_deadline != new.reconnect_deadline
                        && self.view.session == new.view.session
                        && self.same_access(new);
                    (grace || self.moved(new))
                        && self.counterpart == new.counterpart
                        && new.connection_ends.set(grant.clone()).is_ok()
                });
            if !preserved {
                retired.invalidate(grant);
            }
        }
        // Somebody else's return ends or moves the reconnect grace, and the
        // first sound makes the call active. An added medium and the codecs
        // preferred from now on are for later offers. None of them changes
        // what the caller of a pending offer may do or whom that offer
        // addresses. Its own credential, device and deadline are checked
        // beside this grant.
        if let Some(grant) = self.offers.get() {
            let preserved = grant.current()
                && next.is_some_and(|new| {
                    let (a, b) = (&self.view.session, &new.view.session);
                    let codecs = |s: &Session| s.codec_policy.as_ref().map(|p| p.revision);
                    let policy = a.media != b.media
                        || a.codec_preferences != b.codec_preferences
                        || codecs(self) != codecs(new);
                    new.generation.current()
                        && self.counterpart == new.counterpart
                        // One such change is one step. A device move in the
                        // same publication would be a second one.
                        && (a.topology_revision..=a.topology_revision + u64::from(policy))
                            .contains(&b.topology_revision)
                        && a.media.iter().all(|medium| b.media.contains(medium))
                        && self.same_people(new)
                        && new.offers.set(grant.clone()).is_ok()
                });
            if !preserved {
                retired.invalidate(grant);
            }
        }
        let Some(grant) = self.controls.get() else {
            return;
        };
        // A start or a later join republishes the roster without changing
        // what anyone may do, and so does the one cut that gives somebody's
        // place to their new device. The cut raises the stream revision, so
        // the engine still refuses what was asked for the streams before it.
        // A change of member or role, or any other topology, withdraws it.
        if grant.current()
            && next.is_some_and(|new| {
                self.reconnect_deadline == new.reconnect_deadline
                    && (self.same_access(new)
                        || self.moved(new) && self.counterpart == new.counterpart)
                    && new.controls.set(grant.clone()).is_ok()
            })
        {
            return;
        }
        retired.invalidate(grant);
    }

    /// The next published cut of a running call, and nothing beside it.
    fn cut(&self, next: &Session) -> bool {
        let a = &self.view.session;
        let b = &next.view.session;
        a.state == "active"
            && b.state == a.state
            && a.topology_revision.checked_add(1) == Some(b.topology_revision)
            && a.revision.checked_add(1) == Some(b.revision)
    }

    /// That cut changed nobody's place in the call but the mover's device.
    fn moved(&self, next: &Session) -> bool {
        self.reconnect_deadline == next.reconnect_deadline
            && self.cut(next)
            && self.same_audience(next)
    }

    // Verify the authoritative reread before continuing the grant. Only
    // state revision, update time and the observed activation may advance.
    fn same_access(&self, next: &Session) -> bool {
        self.view.session.topology_revision == next.view.session.topology_revision
            && self.same_audience(next)
    }

    /// The same people with the same rights, and the same Session policy.
    fn same_audience(&self, next: &Session) -> bool {
        self.view.session.media == next.view.session.media
            && self.view.session.codec_preferences == next.view.session.codec_preferences
            && self.same_people(next)
    }

    fn same_people(&self, next: &Session) -> bool {
        let a = &self.view.session;
        let b = &next.view.session;
        self.id == next.id
            && self.view.is_open()
            && next.view.is_open()
            && matches!(a.state.as_str(), "accepted" | "ready" | "active")
            && (a.state == b.state || b.state == "active")
            && a.conversation_id == b.conversation_id
            && self.view.conversation_k == next.view.conversation_k
            && self.view.conversation_revision == next.view.conversation_revision
            && self.view.initiator_identity == next.view.initiator_identity
            && self.tenant == next.tenant
            && self.source == next.source
            && a.intent == b.intent
            && a.capabilities_offer == b.capabilities_offer
            && a.ended_reason == b.ended_reason
            && a.created_at == b.created_at
            && a.is_main == b.is_main
            && self.identities == next.identities
            && self.original.len() == next.original.len()
            && self.original.iter().all(|(id, m)| {
                next.original.get(id).is_some_and(|n| {
                    m.identity == n.identity
                        && m.epoch == n.epoch
                        && m.active == n.active
                        && m.session_role == n.session_role
                        && m.left == n.left
                        && m.invited == n.invited
                        && m.enrolled == n.enrolled
                        && m.present_role == n.present_role
                        && m.kind == n.kind
                        && m.role == n.role
                        && m.pending_id() == n.pending_id()
                        && m.affected_by_end == n.affected_by_end
                        && m.accepted == n.accepted
                })
            })
    }
}
