//! Exact signed connection controls depend on the original audience and
//! current roles. A first-flow journal updates the public view independently.
//! The broad Session generation still fences original offers, moves and Session End.
use super::*;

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
    pub(super) fn withdraw_controls(&self, retired: &mut Withdrawals) {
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
                    let cut = a.state == "active"
                        && b.state == a.state
                        && a.topology_revision.checked_add(1) == Some(b.topology_revision)
                        && a.revision.checked_add(1) == Some(b.revision);
                    (grace || cut)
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
        // reply. Preserve only that connection's termination permission
        // across a deadline-only refresh. A role or membership change,
        // explicit withdrawal or new Session revision still fences it.
        if let Some(grant) = self.connection_ends.get() {
            let preserved = grant.current()
                && next.is_some_and(|new| {
                    self.reconnect_deadline != new.reconnect_deadline
                        && self.view.session == new.view.session
                        && self.counterpart == new.counterpart
                        && self.same_access(new)
                        && new.connection_ends.set(grant.clone()).is_ok()
                });
            if !preserved {
                retired.invalidate(grant);
            }
        }
        let Some(grant) = self.controls.get() else {
            return;
        };
        // A start or a later join republishes the roster without changing
        // what anyone may do. A change of member, role or topology does.
        if grant.current()
            && next.is_some_and(|new| {
                self.reconnect_deadline == new.reconnect_deadline
                    && self.same_access(new)
                    && new.controls.set(grant.clone()).is_ok()
            })
        {
            return;
        }
        retired.invalidate(grant);
    }

    // Verify the authoritative reread before continuing the grant. Only
    // state revision, update time and the observed activation may advance.
    fn same_access(&self, next: &Session) -> bool {
        self.view.session.topology_revision == next.view.session.topology_revision
            && self.same_audience(next)
    }

    fn same_audience(&self, next: &Session) -> bool {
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
            && a.media == b.media
            && a.intent == b.intent
            && a.capabilities_offer == b.capabilities_offer
            && a.codec_preferences == b.codec_preferences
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
