//! The Session authority transfer occurs on a confirmed private
//! consultation, before any handoff command exists. The Store retains the
//! original and effect journals. Its pre-commit hook invalidates this owner at
//! affected policy/topology changes. Media packets never enter this object.
use super::*;
use crate::media_authorization::established::Key;
use crate::peer_authority::OwnerSealFacts;
use connect_protocol::transitions::{RoleScope, TransitionIntent};
use std::sync::Mutex;
mod admission;
mod transfer;

struct Endpoint {
    source: Arc<NativeMediaOrigin>,
    view: PeerConnectionProjection,
    actor: crate::Actor,
    subscribes: bool,
    stream_revision: u64,
}

#[derive(Clone)]
struct Original {
    record: String,
    digest: String,
    expires_at: i64,
    movement: crate::runtime_membership::Generation,
}

impl Original {
    fn current(&self, now: i64) -> bool {
        now < self.expires_at && self.movement.current()
    }
}

#[derive(Default)]
struct Decisions {
    revoked: bool,
    original: Option<Original>,
    published: bool,
    signer: Option<String>,
    signed_record: Option<String>,
}

impl Decisions {
    fn reserve(&mut self, original: Original, now: i64) -> Result<()> {
        if self.revoked || !original.current(now) {
            return Err(Error::forbidden());
        }
        match &self.original {
            Some(bound) if bound.record != original.record || bound.digest != original.digest => {
                Err(Error::new(
                    "conflict",
                    "Session is owned by another handoff",
                ))
            }
            Some(bound)
                if self.published
                    || !bound.current(now)
                    || !bound.movement.same(&original.movement) =>
            {
                Err(Error::forbidden())
            }
            Some(_) => Ok(()),
            None => {
                self.original = Some(original);
                Ok(())
            }
        }
    }

    fn active(&self, record: &str, digest: &str, now: i64) -> bool {
        !self.revoked
            && !self.published
            && self
                .original
                .as_ref()
                .is_some_and(|o| o.record == record && o.digest == digest && o.current(now))
    }

    fn cut<T>(
        &mut self,
        record: &str,
        digest: &str,
        now: i64,
        cut: impl FnOnce() -> T,
        published: impl FnOnce(&T) -> bool,
    ) -> Result<T> {
        if !self.active(record, digest, now) {
            return Err(Error::forbidden());
        }
        let result = cut();
        if published(&result) {
            self.published = true;
        }
        Ok(result)
    }
}

/// One transferred Session. A private pair can be promoted exactly once to
/// the retained/incoming public pair with outgoing as receive-only Observer.
/// The next confirmed consultation installs a fresh incarnation. Reservations
/// on the previous incarnation can never publish through its successor.
pub struct NativeSessionOwner {
    session: String,
    tenant: String,
    incarnation: String,
    conversation: String,
    consultation: String,
    outgoing: Endpoint,
    incoming: Endpoint,
    retained: Endpoint,
    scopes: Vec<AuthorityScope>,
    installation: Weak<crate::InstallationOwnership>,
    registry: Weak<crate::media_authorization::Registry>,
    expires_at: i64,
    admission: admission::AdmissionFacts,
    seal_facts: OwnerSealFacts,
    keys: BTreeSet<Key>,
    command_keys: arc_swap::ArcSwapOption<[Key; 2]>,
    open: std::sync::atomic::AtomicBool,
    pending_writers: std::sync::atomic::AtomicUsize,
    published: std::sync::atomic::AtomicBool,
    decisions: Mutex<Decisions>,
}

#[derive(Clone)]
pub struct NativeSessionReservation {
    owner: Arc<NativeSessionOwner>,
    original: Original,
}

impl NativeSessionReservation {
    pub fn owner(&self) -> &Arc<NativeSessionOwner> {
        &self.owner
    }

    pub fn current(&self) -> bool {
        self.owner.eligible() && self.original.current(crate::now())
    }

    /// The switch was not made and can no longer be made: `cut` refuses for
    /// good. One of the three parties' own connections has ended, the
    /// requester lost permission, or the Session left the state in which the
    /// handoff was reserved. A reader that finds a writer busy, or a lease
    /// that ran out, proves none of these.
    pub(crate) fn withdrawn(&self) -> Result<bool> {
        let state = self.owner.decisions.lock().map_err(|_| Error::storage())?;
        // The endpoints keep the connections themselves, so no lookup can
        // answer for another device of the same person.
        let party_ended = || {
            self.owner
                .endpoints()
                .iter()
                .any(|e| e.source.session_active().is_some_and(|a| a.retired()))
        };
        Ok(!state.published
            && (state.revoked || !self.original.movement.current() || party_ended()))
    }

    /// Closure contains only the synchronous Core swap. No SQL, async waits,
    /// user callbacks or I/O are run under the Session control lock.
    pub fn with_cut<T>(
        &self,
        cut: impl FnOnce() -> T,
        published: impl FnOnce(&T) -> bool,
    ) -> Result<T> {
        let mut state = self.owner.decisions.lock().map_err(|_| Error::storage())?;
        if !self.owner.live() {
            return Err(Error::forbidden());
        }
        let result = state.cut(
            &self.original.record,
            &self.original.digest,
            crate::now(),
            cut,
            published,
        )?;
        if state.published {
            self.owner
                .open
                .store(false, std::sync::atomic::Ordering::Release);
            self.owner
                .published
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(result)
    }
}

impl NativeSessionOwner {
    pub fn session_id(&self) -> &str {
        &self.session
    }
    pub fn runtime_connection_ids(&self) -> [&str; 3] {
        self.endpoints().map(|e| e.source.runtime_connection_id())
    }
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    pub(crate) fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn incarnation(&self) -> &str {
        &self.incarnation
    }
    pub(crate) fn watch_keys(&self) -> BTreeSet<Key> {
        let mut keys = self.keys.clone();
        if let Some(command) = self.command_keys.load_full() {
            keys.extend(command.iter().cloned());
        }
        keys
    }
    pub(crate) fn retire(&self) -> Result<()> {
        let mut state = self.decisions.lock().map_err(|_| Error::storage())?;
        state.revoked = true;
        self.open.store(false, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    pub(crate) fn suspend(&self) -> Result<()> {
        let _decision = self.decisions.lock().map_err(|_| Error::storage())?;
        self.pending_writers
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Ok(())
    }

    pub(crate) fn resolve_writer(&self, committed: Option<&BTreeSet<Key>>) {
        let result = match committed {
            Some(keys) => self.revoke_if_changed(keys),
            None => self.retire(),
        };
        if result.is_ok() {
            self.pending_writers
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
    fn live(&self) -> bool {
        self.open.load(std::sync::atomic::Ordering::Acquire)
            && self
                .pending_writers
                .load(std::sync::atomic::Ordering::Acquire)
                == 0
            && crate::now() < self.expires_at
            && self.installation.upgrade().is_some_and(|i| i.current())
            && self
                .registry
                .upgrade()
                .is_some_and(|registry| !registry.stopped())
    }
    fn endpoints(&self) -> [&Endpoint; 3] {
        [&self.outgoing, &self.incoming, &self.retained]
    }

    pub(crate) fn seal_facts(&self) -> &OwnerSealFacts {
        &self.seal_facts
    }
    pub(crate) fn writer_scopes(&self) -> &[AuthorityScope] {
        &self.scopes
    }

    pub(crate) fn revoke_if_changed(&self, keys: &BTreeSet<Key>) -> Result<()> {
        let affected_scene = !self.keys.is_disjoint(keys);
        let move_changed = keys.iter().any(|k| k.owner_move(&self.session).is_some());
        let command_affected = |watched: &Option<Arc<[Key; 2]>>| {
            watched
                .as_ref()
                .is_some_and(|pair| pair.iter().any(|k| keys.contains(k)))
        };
        if !affected_scene && !move_changed && !command_affected(&self.command_keys.load()) {
            return Ok(());
        }
        let mut state = self.decisions.lock().map_err(|_| Error::storage())?;
        let foreign_move = keys.iter().any(|k| {
            k.owner_move(&self.session)
                .is_some_and(|id| state.original.as_ref().is_none_or(|o| o.record != id))
        });
        let command_changed = command_affected(&self.command_keys.load());
        if affected_scene || foreign_move || (command_changed && state.original.is_some()) {
            state.revoked = true;
            self.open.store(false, std::sync::atomic::Ordering::Release);
        } else if command_changed {
            // A cancelled/withdrawn command with no durable reservation has
            // no effect custody and does not retire the healthy private Session.
            state.signed_record = None;
            state.signer = None;
            if let Some(keys) = self.command_keys.swap(None) {
                let registry = self.registry.upgrade().ok_or_else(Error::storage)?;
                for key in keys.iter().filter(|key| !self.keys.contains(key)) {
                    registry.session_owners.unwatch(self, key)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn bind_origin(self: &Arc<Self>, origin: &NativeHandoffOrigin) -> Result<()> {
        let actor = origin.owner_actor.as_ref().ok_or_else(Error::forbidden)?;
        let mut state = self.decisions.lock().map_err(|_| Error::storage())?;
        self.check_context(origin, &state)?;
        if state
            .signed_record
            .as_deref()
            .is_some_and(|r| r != origin.record_id())
            || state
                .signer
                .as_deref()
                .is_some_and(|id| id != actor.credential_id)
        {
            return Err(Error::new("conflict", "Another handoff owns the Session"));
        }
        let watched = [
            Key::new("credential", &actor.credential_id, None),
            Key::new("owner-operation", origin.record_id(), None),
        ];
        let registry = self.registry.upgrade().ok_or_else(Error::forbidden)?;
        for key in &watched {
            registry.session_owners.watch(self, key.clone())?;
        }
        self.command_keys.store(Some(Arc::new(watched)));
        state.signer = Some(actor.credential_id.clone());
        state.signed_record = Some(origin.record_id().into());
        Ok(())
    }
    pub fn context(&self, origin: &NativeHandoffOrigin) -> Result<NativeHandoffContext> {
        let state = self.decisions.lock().map_err(|_| Error::storage())?;
        if state.signer.as_deref()
            != origin
                .owner_actor
                .as_ref()
                .map(|a| a.credential_id.as_str())
            || state.signed_record.as_deref() != Some(origin.record_id())
        {
            return Err(Error::forbidden());
        }
        self.check_context(origin, &state)
    }
    fn check_context(
        &self,
        origin: &NativeHandoffOrigin,
        state: &Decisions,
    ) -> Result<NativeHandoffContext> {
        let request = origin.request();
        let actor = origin.owner_actor.as_ref().ok_or_else(Error::forbidden)?;
        let TransitionIntent::Handoff {
            source_participant,
            target_participant,
            retained_connid,
            candidate_connid,
            outgoing,
            role_scope,
            ..
        } = &request.intent
        else {
            return Err(Error::forbidden());
        };
        if !self.live()
            || !origin.movement.current()
            || state
                .original
                .as_ref()
                .is_some_and(|bound| !bound.movement.same(&origin.movement))
            || state.revoked
            || state.published
            || !origin
                .owner
                .upgrade()
                .zip(self.installation.upgrade())
                .is_some_and(|(a, b)| Arc::ptr_eq(&a, &b))
            || !actor.permits("session.handoff")
            || self
                .endpoints()
                .iter()
                .any(|e| !actor.permits_recipient(&e.actor.identity_id))
            || actor.identity_id != self.outgoing.actor.identity_id
            || crate::now() >= actor.expires_at.min(request.expires_at)
            || origin.session_incarnation.as_deref() != Some(self.incarnation.as_str())
            || origin.tenant() != self.tenant
            || self.session != request.session_id
            || self.conversation != request.conversation_id
            || *outgoing != OutgoingDisposition::Observe
            || *role_scope != RoleScope::Session
            || source_participant != self.outgoing.source.participant_id()
            || target_participant != self.incoming.source.participant_id()
            || retained_connid != self.retained.source.connection_id()
            || candidate_connid
                .as_deref()
                .is_some_and(|id| id != self.incoming.source.connection_id())
            || request
                .connection_id
                .as_deref()
                .is_some_and(|id| id != self.outgoing.source.connection_id())
            || request
                .payload_extensions
                .get("policy_ref")
                .and_then(|v| v.as_str())
                != Some(self.incoming.source.offer_record_id())
            || request
                .payload_extensions
                .get("consultation_record_id")
                .and_then(|v| v.as_str())
                != Some(&self.consultation)
        {
            return Err(Error::forbidden());
        }
        Ok(NativeHandoffContext {
            operation_record_id: origin.record_id().into(),
            conversation_id: self.conversation.clone(),
            session_id: self.session.clone(),
            source_participant: source_participant.clone(),
            target_participant: target_participant.clone(),
            source_connection_id: Some(self.outgoing.source.connection_id().into()),
            target_connection_id: Some(self.incoming.source.connection_id().into()),
            retained_connection_id: retained_connid.clone(),
            policy_ref: self.incoming.source.offer_record_id().into(),
            consultation_record_id: Some(self.consultation.clone()),
            outgoing: *outgoing,
            role_scope: *role_scope,
        })
    }

    pub(crate) fn reserve(
        self: &Arc<Self>,
        origin: &NativeHandoffOrigin,
        digest: &str,
        expires_at: i64,
    ) -> Result<NativeSessionReservation> {
        if !self.live() {
            return Err(Error::forbidden());
        }
        let mut state = self.decisions.lock().map_err(|_| Error::storage())?;
        if state.signed_record.as_deref() != Some(origin.record_id()) {
            return Err(Error::forbidden());
        }
        let intent = Original {
            record: origin.record_id().into(),
            digest: digest.into(),
            expires_at: expires_at.min(self.expires_at),
            movement: origin.movement.clone(),
        };
        state.reserve(intent, crate::now())?;
        Ok(NativeSessionReservation {
            owner: self.clone(),
            original: state.original.clone().ok_or_else(Error::storage)?,
        })
    }
}

impl NativeSessionOwner {
    /// A control-plane observation of the last committed role transfer. A later
    /// stop or revocation cannot erase this original or authorize another send.
    pub fn published(&self) -> bool {
        self.published.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The private-pair → public-pair cut changes the former speaker and
    /// incoming speaker roles/routes, and the retained endpoint's route peers.
    /// Other accepted Session members keep their original local view.
    pub fn published_handoff_members(&self) -> Option<[(&str, u64); 3]> {
        self.published().then(|| {
            self.endpoints().map(|endpoint| {
                (
                    endpoint.source.participant_id(),
                    endpoint.source.membership_epoch(),
                )
            })
        })
    }

    /// The original speaker role transfers to the incoming participant in the
    /// same committed state that selects the four permitted directed routes.
    pub fn presence_role(&self, connection: &str) -> Option<&str> {
        let published = self.published();
        let endpoint = self
            .endpoints()
            .into_iter()
            .find(|e| e.source.connection_id() == connection)?;
        if published && connection == self.outgoing.source.connection_id() {
            Some("observer")
        } else if published && connection == self.incoming.source.connection_id() {
            Some(&self.outgoing.view.presence_role)
        } else {
            Some(&endpoint.view.presence_role)
        }
    }

    /// Logical sender/receiver pairs in the committed Session topology. Packet
    /// emission additionally requires the independently revocable installed route.
    pub fn routes(&self) -> BTreeSet<(String, String)> {
        let published = self.published();
        let endpoints = self.endpoints();
        let mut routes = BTreeSet::new();
        for source in endpoints {
            for receiver in endpoints {
                let allowed = if published {
                    self.permits(receiver, source)
                } else {
                    source.source.connection_id() != receiver.source.connection_id()
                        && source.source.connection_id() != self.retained.source.connection_id()
                        && receiver.source.connection_id() != self.retained.source.connection_id()
                };
                if allowed {
                    routes.insert((
                        source.source.connection_id().into(),
                        receiver.source.connection_id().into(),
                    ));
                }
            }
        }
        routes
    }
    fn require_selection(
        &self,
        selection: &NativeHandoffSelection,
    ) -> Result<NativeHandoffContext> {
        let context = self.context(&selection.origin)?;
        if selection.sources.len() != 3
            || self.endpoints().iter().any(|endpoint| {
                !selection
                    .sources
                    .iter()
                    .any(|source| Arc::ptr_eq(source, &endpoint.source))
            })
        {
            return Err(Error::forbidden());
        }
        Ok(context)
    }
    fn permits(&self, receiver: &Endpoint, sender: &Endpoint) -> bool {
        receiver.source.connection_id() != sender.source.connection_id()
            && sender.source.connection_id() != self.outgoing.source.connection_id()
            && receiver.subscribes
            && receiver.actor.permits_recipient(&sender.actor.identity_id)
            && sender.actor.permits_recipient(&receiver.actor.identity_id)
    }
    pub(crate) fn validate_plan(
        &self,
        selection: &NativeHandoffSelection,
        plan: &serde_json::Value,
    ) -> Result<()> {
        use serde_json::{json, Value};
        let context = self.require_selection(selection)?;
        let role = &self.outgoing.view.presence_role;
        if !plan.as_object().is_some_and(|o| o.len() == 7)
            || plan["operation_id"] != context.operation_record_id
            || !["audience_revision", "participant_revision"]
                .iter()
                .all(|k| {
                    (if *k == "audience_revision" {
                        &plan[*k]
                    } else {
                        &plan["handoff"][*k]
                    })
                    .as_u64()
                    .is_some_and(|r| r < 9_007_199_254_740_990)
                })
            || role == "observer"
            || plan["activate_muted"]
                != (if self.incoming.view.handoff_preparation {
                    json!(self.incoming.source.runtime_connection_id())
                } else {
                    Value::Null
                })
            || plan["handoff"]
                != json!({"outgoing":self.outgoing.source.runtime_connection_id(),
              "incoming":self.incoming.source.runtime_connection_id(),"retained":self.retained.source.runtime_connection_id(),
              "participant_revision":plan["handoff"]["participant_revision"],"incoming_role":role,"disposition":"observe"})
        {
            return Err(Error::forbidden());
        }
        let matches = |value: &Value, expected: BTreeSet<&str>| -> bool {
            value.as_array().is_some_and(|items| {
                items.len() == expected.len()
                    && items
                        .iter()
                        .map(Value::as_str)
                        .collect::<Option<BTreeSet<_>>>()
                        == Some(expected)
            })
        };
        let endpoints = self.endpoints();
        if !matches(
            &plan["private_connections"],
            endpoints
                .iter()
                .map(|e| e.source.runtime_connection_id())
                .collect(),
        ) || !plan["receivers"].as_object().is_some_and(|o| o.len() == 3)
            || !plan["expected_receiver_revisions"]
                .as_object()
                .is_some_and(|o| o.len() == 3)
        {
            return Err(Error::forbidden());
        }
        for target in endpoints {
            let id = target.source.runtime_connection_id();
            if plan["expected_receiver_revisions"][id].as_u64() != Some(target.stream_revision)
                || !matches(
                    &plan["receivers"][id],
                    endpoints
                        .iter()
                        .filter(|src| self.permits(target, src))
                        .map(|src| src.source.runtime_connection_id())
                        .collect(),
                )
            {
                return Err(Error::forbidden());
            }
        }
        Ok(())
    }

    pub fn planning_read(
        self: &Arc<Self>,
        store: &Store,
        origin: &NativeHandoffOrigin,
        sources: &[Arc<NativeMediaOrigin>],
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffRead> {
        wait.check()?;
        let scopes = self
            .scopes
            .iter()
            .map(AuthorityScope::read_scope)
            .collect::<Vec<_>>();
        let held = store.try_acquire_authority(&scopes)?;
        self.read_with_authority(
            store,
            NativeHandoffSelection {
                origin: origin.clone(),
                sources: sources.to_vec(),
            },
            held,
        )
    }

    pub(crate) fn read_with_authority(
        self: &Arc<Self>,
        store: &Store,
        selection: NativeHandoffSelection,
        held: Arc<crate::AuthorityGuardSet>,
    ) -> Result<NativeHandoffRead> {
        tracing::debug!(target: "connect_store::native_handoff_planner", lane = "rust", record = selection.origin.record_id(), "native handoff scene");
        let context = self.require_selection(&selection)?;
        let scopes = self
            .scopes
            .iter()
            .map(AuthorityScope::read_scope)
            .collect::<Vec<_>>();
        if !store.authority_covers(&held, &scopes) {
            return Err(Error::forbidden());
        }
        let installation = self.installation.upgrade().ok_or_else(Error::forbidden)?;
        let actor = selection
            .origin
            .owner_actor
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let expires_at = self
            .expires_at
            .min(actor.expires_at)
            .min(selection.origin.request().expires_at)
            .min(crate::now() + 5);
        let endpoints = self.endpoints();
        let mut reads = BTreeMap::new();
        for target in endpoints {
            let read = |source: Option<&Endpoint>| NativeMediaRead {
                _live: None,
                _source_live: None,
                established: None,
                target: target.view.clone(),
                source: source.map(|s| s.view.clone()),
                _scopes: held.clone(),
                owner: installation.clone(),
                expires_at,
                may_subscribe: target.subscribes,
            };
            reads.insert((target.source.connection_id().into(), None), read(None));
            for src in endpoints.iter().filter(|s| self.permits(target, s)) {
                reads.insert(
                    (
                        target.source.connection_id().into(),
                        Some(src.source.connection_id().into()),
                    ),
                    read(Some(src)),
                );
            }
        }
        Ok(NativeHandoffRead {
            selection,
            context,
            reads,
            expires_at,
            caller: self.outgoing.view.session.clone(),
            session_owner: Some(self.clone()),
        })
    }

    #[cfg(test)]
    pub(crate) fn receiver_revisions_for_test(&self) -> BTreeMap<String, u64> {
        self.endpoints()
            .map(|e| {
                (
                    e.source.runtime_connection_id().to_owned(),
                    e.stream_revision,
                )
            })
            .into()
    }
    pub(crate) fn eligible(&self) -> bool {
        self.live()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn original(record: &str) -> Original {
        Original {
            record: record.into(),
            digest: "plan".into(),
            expires_at: 60,
            movement: Default::default(),
        }
    }
    #[test]
    fn owner_decisions_keep_exact_original_across_busy_and_fence_publication_once() {
        let mut state = Decisions::default();
        let first = original("one");
        state.reserve(first.clone(), 1).unwrap();
        state.reserve(first, 2).unwrap();
        assert!(state.reserve(original("two"), 2).is_err());
        assert!(!state.cut("one", "plan", 3, || false, |v| *v).unwrap());
        assert!(state.cut("one", "plan", 4, || true, |v| *v).unwrap());
        assert!(state
            .cut(
                "one",
                "plan",
                5,
                || panic!("second physical effect"),
                |_: &()| true
            )
            .is_err());
        assert!(state.published);
    }
    #[test]
    fn handoff_rejects_a_withdrawn_generation_at_cut_and_cannot_rebind_a_reserved_original() {
        let mut state = Decisions::default();
        let first = original("one");
        state.reserve(first.clone(), 1).unwrap();
        assert!(!state.cut("one", "plan", 2, || false, |v| *v).unwrap());
        // A compatible roster can still have the same record, plan, role
        // and participants after reconnect. It cannot carry the old cut.
        let rejoined = original("one");
        assert!(state.reserve(rejoined.clone(), 3).is_err());
        let mut withdrawals = crate::runtime_membership::Withdrawals::default();
        withdrawals.invalidate(&first.movement);
        assert!(!first.current(4) && rejoined.current(4));
        assert!(state.reserve(first, 4).is_err());
        assert!(state.reserve(rejoined, 4).is_err());
        assert!(state
            .cut(
                "one",
                "plan",
                4,
                || panic!("withdrawn Session must not enter Core"),
                |_: &()| true,
            )
            .is_err());
        assert!(!state.published);
    }

    #[test]
    fn handoff_keeps_publication_if_the_session_changes_during_retirement() {
        let mut state = Decisions::default();
        let first = original("one");
        state.reserve(first.clone(), 1).unwrap();
        assert!(state.cut("one", "plan", 2, || true, |v| *v).unwrap());
        let mut withdrawals = crate::runtime_membership::Withdrawals::default();
        withdrawals.invalidate(&first.movement);
        assert!(!first.current(3));
        assert!(state.published);
        assert!(!state.active("one", "plan", 3));
        assert!(state.reserve(original("one"), 3).is_err());
    }

    #[test]
    fn owner_decisions_refuse_revocation_and_expiry_immediately_before_physical_entry() {
        for revoked in [false, true] {
            let mut state = Decisions::default();
            state.reserve(original("one"), 1).unwrap();
            state.revoked = revoked;
            let now = if revoked { 3 } else { 60 };
            assert!(state
                .cut(
                    "one",
                    "plan",
                    now,
                    || panic!("withdrawn authority"),
                    |_: &()| true
                )
                .is_err());
        }
    }
}
