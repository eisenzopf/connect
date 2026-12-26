//! Current purpose-bound handoff routes; no native effect or role commit.
mod phone;
mod session_owner;
use super::*;
use crate::{
    runtime_membership::topology::attempts::occupancy::{self, Lookup},
    NativeHandoffContext, NativeHandoffOrigin,
};
use connect_protocol::{provisioning::IdentityKind, transitions::OutgoingDisposition};
pub use session_owner::{NativeSessionOwner, NativeSessionReservation};
use std::collections::{BTreeMap, BTreeSet};

/// Immutable physical sources. This value holds no idle authority reader.
#[derive(Clone)]
pub struct NativeHandoffSelection {
    pub(crate) origin: NativeHandoffOrigin,
    sources: Vec<Arc<NativeMediaOrigin>>,
    phones: Vec<SipAudienceOrigin>,
    // The kept phone as the read that chose it described it.
    kept: Option<serde_json::Value>,
}
/// Owned, short current-authority interval for planning a handoff. It does not
/// prove decoded duplex readiness or authorize a native execution attempt.
pub struct NativeHandoffRead {
    session_owner: Option<Arc<crate::NativeSessionOwner>>,
    selection: NativeHandoffSelection,
    context: NativeHandoffContext,
    reads: BTreeMap<(String, Option<String>), NativeMediaRead>,
    phone: Option<phone::PhoneRead>,
    expires_at: i64,
    caller: PeerSessionProjection,
}
impl NativeHandoffRead {
    /// Metadata under this owned interval, never an independent caller grant.
    pub fn caller(&self) -> &PeerSessionProjection {
        &self.caller
    }
    pub(crate) fn limit(&mut self, deadline: i64) -> Result<()> {
        self.expires_at = self.expires_at.min(deadline);
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn selection(&self) -> &NativeHandoffSelection {
        &self.selection
    }
    pub fn current(&self) -> bool {
        if !self.selection.origin.movement.current()
            || self.session_owner.as_ref().is_some_and(|s| !s.eligible())
        {
            return false;
        }
        crate::now() < self.expires_at
            && self.reads.values().all(NativeMediaRead::current)
            && self.phone.as_ref().is_none_or(|p| p.read.current())
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn context(&self) -> &NativeHandoffContext {
        &self.context
    }
    pub fn media(&self, target: &str, source: Option<&str>) -> Option<&NativeMediaRead> {
        self.reads.get(&(target.into(), source.map(str::to_owned)))
    }
    /// The SQLite control-path optimization was verified on the three-leg native
    /// audio Session/Observe handoff. Read only already-loaded selection facts.
    pub(crate) fn supports_prepared_sql_handoff(&self) -> bool {
        self.context.role_scope == connect_protocol::transitions::RoleScope::Session
            && self.context.outgoing == OutgoingDisposition::Observe
            && self.selection.phones.is_empty()
            && self.selection.sources.len() == 3
            && self.selection.sources.iter().all(|source| {
                self.media(source.connection_id(), None)
                    .is_some_and(|read| {
                        let view = read.target();
                        view.endpoint_transport
                            == connect_protocol::provisioning::EndpointTransport::Quic
                            && view.offer["substrate"] == "quic"
                            && view.offer["streams_offered"]
                                .as_array()
                                .is_some_and(|streams| {
                                    !streams.is_empty()
                                        && streams.iter().all(|s| s["kind"] == "audio")
                                })
                    })
            })
    }

    pub fn into_selection(self) -> Result<NativeHandoffSelection> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(self.selection)
    }
    /// Names for a new writer acquisition. Drop this read before acquiring it;
    /// the reservation transaction must still derive and cover current scopes.
    pub(crate) fn reservation_scope_hint(&self) -> Result<Vec<AuthorityScope>> {
        let route = self.reads.values().next().ok_or_else(Error::forbidden)?;
        let mut scopes = route._scopes.read_scopes();
        scopes.push(AuthorityScope::identity(
            &self.caller.actor.identity_id,
            AuthorityMode::Write,
        )?);
        Ok(scopes)
    }
}
impl NativeHandoffSelection {
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        let mut slots = self
            .sources
            .iter()
            .map(|s| returns::describe(s))
            .chain(self.kept.clone())
            .collect::<Vec<_>>();
        slots.sort_by(|a, b| {
            a["connection_id"]
                .as_str()
                .cmp(&b["connection_id"].as_str())
        });
        serde_json::Value::Array(slots)
    }
    pub(crate) fn scopes(
        &self,
        store: &Store,
        c: &Connection,
        write: bool,
    ) -> Result<Vec<AuthorityScope>> {
        self.scopes_in(store, c, write, None)
    }
    pub(crate) fn scopes_for_attempt(
        &self,
        store: &Store,
        c: &Connection,
        attempt: &crate::NativeHandoffAdmission,
    ) -> Result<Vec<AuthorityScope>> {
        self.scopes_in(store, c, true, Some(attempt))
    }
    fn scopes_in(
        &self,
        store: &Store,
        c: &Connection,
        write: bool,
        attempt: Option<&crate::NativeHandoffAdmission>,
    ) -> Result<Vec<AuthorityScope>> {
        let scene = resolve_in(store, c, self, attempt)?;
        self.authority_scopes(store, c, scene.scopes, write)
    }

    fn authority_scopes(
        &self,
        store: &Store,
        c: &Connection,
        mut scopes: Vec<AuthorityScope>,
        write: bool,
    ) -> Result<Vec<AuthorityScope>> {
        if write {
            let actor = self.origin.require(store, c)?;
            scopes.push(AuthorityScope::identity(
                &actor.identity_id,
                AuthorityMode::Write,
            )?);
            scopes.extend(crate::authority_admission::conversation_scopes(
                c,
                &self.origin.request().conversation_id,
                AuthorityMode::Write,
            )?);
        }
        AuthorityScope::merged(&scopes)
    }
    pub(crate) fn validate_plan(
        &self,
        store: &Store,
        c: &Connection,
        plan: &serde_json::Value,
    ) -> Result<()> {
        let scene = resolve(store, c, self)?;
        self.validate_resolved_plan(store, c, plan, &scene)
    }

    pub(crate) fn validate_reservation_scene(
        &self,
        store: &Store,
        tx: &rusqlite::Transaction<'_>,
        plan: &serde_json::Value,
    ) -> Result<Vec<AuthorityScope>> {
        let scene = resolve(store, tx, self)?;
        self.validate_resolved_plan(store, tx, plan, &scene)?;
        let scopes = self.authority_scopes(store, tx, scene.scopes, true)?;
        if crate::now() >= scene.expires_at {
            return Err(Error::forbidden());
        }
        Ok(scopes)
    }

    fn validate_resolved_plan(
        &self,
        store: &Store,
        c: &Connection,
        plan: &serde_json::Value,
        scene: &Scene,
    ) -> Result<()> {
        let Scene {
            context: ctx,
            views,
            phone,
            ..
        } = scene;
        let h = &plan["handoff"];
        let keys = [
            "operation_id",
            "audience_revision",
            "private_connections",
            "receivers",
            "activate_muted",
            "expected_receiver_revisions",
            "handoff",
        ]
        .into_iter()
        .collect::<BTreeSet<_>>();
        if plan
            .as_object()
            .map(|o| o.keys().map(String::as_str).collect::<BTreeSet<_>>())
            != Some(keys)
            || plan["operation_id"] != self.origin.record_id()
            || !plan["audience_revision"]
                .as_u64()
                .is_some_and(|r| r < 9_007_199_254_740_990)
            || h.as_object().map(|o| o.len()) != Some(6)
            || !h["participant_revision"]
                .as_u64()
                .is_some_and(|r| r < 9_007_199_254_740_990)
        {
            return Err(Error::forbidden());
        }
        let source = self
            .sources
            .iter()
            .find(|s| Some(s.connection_id()) == ctx.source_connection_id.as_deref())
            .ok_or_else(Error::forbidden)?;
        let incoming = self
            .sources
            .iter()
            .find(|s| Some(s.connection_id()) == ctx.target_connection_id.as_deref())
            .ok_or_else(Error::forbidden)?;
        let kept = &ctx.retained_connection_id;
        let remote = self
            .sources
            .iter()
            .map(|s| (s.connection_id(), s.runtime_connection_id()))
            .chain(
                self.phones
                    .iter()
                    .map(|p| (p.connection_id(), p.runtime_connection_id())),
            )
            .find_map(|(id, runtime)| (id == kept).then_some(runtime))
            .ok_or_else(Error::forbidden)?;
        let prepared_target = views[&(incoming.connection_id().into(), None)]
            .0
            .handoff_preparation;
        if if prepared_target {
            plan["activate_muted"] != incoming.runtime_connection_id()
        } else {
            !plan["activate_muted"].is_null()
        } {
            return Err(Error::forbidden());
        }
        let source_role = &views[&(source.connection_id().into(), None)]
            .0
            .presence_role;
        if h["outgoing"] != source.runtime_connection_id()
            || h["incoming"] != incoming.runtime_connection_id()
            || h["retained"] != remote
            || h["incoming_role"] != *source_role
            || source_role == "observer"
            || h["disposition"]
                != serde_json::to_value(&ctx.outgoing).map_err(|_| Error::storage())?
        {
            return Err(Error::forbidden());
        }
        let mut group = BTreeSet::from([incoming.runtime_connection_id(), remote]);
        let outgoing = self
            .sources
            .iter()
            .filter(|s| s.participant_id() == ctx.source_participant)
            .collect::<Vec<_>>();
        if ctx.outgoing == OutgoingDisposition::Observe {
            group.extend(outgoing.iter().map(|s| s.runtime_connection_id()));
        }
        let declared = plan["private_connections"]
            .as_array()
            .ok_or_else(Error::forbidden)?;
        if declared.len() != group.len()
            || declared
                .iter()
                .map(|v| v.as_str().ok_or_else(Error::forbidden))
                .collect::<Result<BTreeSet<_>>>()?
                != group
        {
            return Err(Error::forbidden());
        }
        let mut required_receivers = BTreeSet::from([incoming.connection_id(), kept.as_str()]);
        required_receivers.extend(outgoing.iter().map(|s| s.connection_id()));
        let previous = handoff_lifetime::previous_members(
            store,
            c,
            &ctx.session_id,
            source.runtime_connection_id(),
            kept,
            ctx.consultation_record_id.as_deref(),
        )?;
        // Whoever only belonged to the audience being consumed hears nobody, not
        // even others who were left behind in the same way.
        let left_behind = self
            .sources
            .iter()
            .map(|s| s.connection_id())
            .filter(|id| !required_receivers.contains(id))
            .collect::<BTreeSet<_>>();
        for s in &self.sources {
            let quarantine:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_consultation_legs WHERE connection_id=?1 AND operation_record_id=?2)",params![s.connection_id(),ctx.consultation_record_id],|r|r.get(0)).map_err(|_|Error::storage())?;
            if quarantine || previous.contains(s.runtime_connection_id()) {
                required_receivers.insert(s.connection_id());
            }
        }
        let receivers = plan["receivers"].as_object().ok_or_else(Error::forbidden)?;
        let revisions = plan["expected_receiver_revisions"]
            .as_object()
            .ok_or_else(Error::forbidden)?;
        if receivers.len() != required_receivers.len()
            || revisions.len() != self.sources.len() + self.phones.len()
        {
            return Err(Error::forbidden());
        }
        // The exact programme of one receiver, at the revision it has now.
        let check = |runtime: &str, revision: u64, programme: Option<BTreeSet<&str>>| {
            if revision >= 9_007_199_254_740_990
                || revisions.get(runtime).and_then(|v| v.as_u64()) != Some(revision)
            {
                return Err(Error::forbidden());
            }
            let Some(expected) = programme else {
                return Ok(());
            };
            let actual = receivers
                .get(runtime)
                .and_then(|v| v.as_array())
                .ok_or_else(Error::forbidden)?;
            if actual.len() != expected.len()
                || actual
                    .iter()
                    .map(|v| v.as_str().ok_or_else(Error::forbidden))
                    .collect::<Result<BTreeSet<_>>>()?
                    != expected
            {
                return Err(Error::forbidden());
            }
            Ok(())
        };
        for receiver in &self.sources {
            let id = receiver.connection_id();
            let programme = required_receivers.contains(id).then(|| {
                self.sources
                    .iter()
                    .filter(|s| {
                        !left_behind.contains(id)
                            && views.contains_key(&(id.into(), Some(s.connection_id().into())))
                    })
                    .map(|s| s.runtime_connection_id())
                    .chain(
                        phone
                            .as_ref()
                            .is_some_and(|phone| phone.listeners.contains(id))
                            .then_some(remote),
                    )
                    .collect()
            });
            check(
                receiver.runtime_connection_id(),
                receiver_revision(c, receiver)?,
                programme,
            )?;
        }
        // The phone hears the incoming agent alone, also when others observe.
        for receiver in &self.phones {
            check(
                receiver.runtime_connection_id(),
                consultation_sip::receiver_revision(c, receiver)?,
                Some(BTreeSet::from([incoming.runtime_connection_id()])),
            )?;
        }
        Ok(())
    }
    /// Cold control-plane projection. Reserve a single query-only reader across
    /// the two short snapshots so status traffic cannot displace the second.
    pub fn planning_read(
        &self,
        store: &Store,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffRead> {
        if let Some(owner) = self.origin.session_owner(store)? {
            self.require_devices()?;
            return owner.planning_read(store, &self.origin, &self.sources, wait);
        }
        self.planning_read_checked(store, wait, |_| Ok(()))
    }

    pub(crate) fn planning_read_checked(
        &self,
        store: &Store,
        wait: &crate::AuthorityWait,
        validate: impl Fn(&Connection) -> Result<()>,
    ) -> Result<NativeHandoffRead> {
        let mut reader = crate::transitions::OperationSql::snapshot(store, Some(wait))?;
        let (scopes, original_expiry) = {
            let tx = reader.transaction().map_err(|_| Error::storage())?;
            validate(&tx)?;
            let scene = resolve(store, &tx, self)?;
            tx.commit().map_err(|_| Error::storage())?;
            (scene.scopes, scene.expires_at)
        };
        // No SQL transaction or read mark is retained during file admission.
        wait.check()?;
        let held = store.try_acquire_authority(&scopes)?;
        let tx = reader.transaction().map_err(|_| Error::storage())?;
        validate(&tx)?;
        let mut read = store.native_handoff_read_with_authority(&tx, self.clone(), held)?;
        tx.commit().map_err(|_| Error::storage())?;
        read.limit(original_expiry)?;
        wait.check()?;
        Ok(read)
    }

    pub fn read(&self, store: &Store) -> Result<NativeHandoffRead> {
        store.try_handoff_scene_read(self.clone())
    }

    /// A Session owner carries out only the handoff of three devices.
    fn require_devices(&self) -> Result<()> {
        if self.phones.is_empty() {
            return Ok(());
        }
        Err(Error::forbidden())
    }
}
type Views = BTreeMap<
    (String, Option<String>),
    (
        PeerConnectionProjection,
        Option<PeerConnectionProjection>,
        bool,
    ),
>;
struct Scene {
    context: NativeHandoffContext,
    views: Views,
    phone: Option<phone::Phone>,
    scopes: Vec<AuthorityScope>,
    expires_at: i64,
}

fn resolve(store: &Store, c: &Connection, selection: &NativeHandoffSelection) -> Result<Scene> {
    resolve_in(store, c, selection, None)
}
#[cfg(test)]
thread_local! {
    static SCENE_RESOLUTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
impl NativeHandoffSelection {
    pub(crate) fn count_resolutions<T>(read: impl FnOnce() -> T) -> (T, usize) {
        let before = SCENE_RESOLUTIONS.get();
        let value = read();
        (value, SCENE_RESOLUTIONS.get() - before)
    }
}

/// Consultation records of one private restriction on this Connection, other
/// than the consultation that the handoff itself ends.
fn records(
    c: &Connection,
    statement: &str,
    connection: &str,
    context: &NativeHandoffContext,
) -> Result<Vec<(String, bool)>> {
    c.prepare_cached(statement)
        .and_then(|mut query| {
            query
                .query_map(params![connection, context.consultation_record_id], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
                .collect()
        })
        .map_err(|_| Error::storage())
}

/// Refuse a private restriction that this handoff can't lift. Answers whether
/// an earlier handoff already spent the invitation that once held this party.
fn superseded(
    store: &Store,
    c: &Connection,
    context: &NativeHandoffContext,
    ended: &BTreeSet<String>,
    connection: &str,
    outgoing: &str,
    retained: &str,
) -> Result<bool> {
    let runtime = store.runtime_epoch();
    let mut passed_on = false;
    // A handoff may replace its own known private audience, never an
    // unrelated active/uncertain consultation or held remote route.
    // The invitation through which the outgoing speaker once joined is
    // spent when a completed handoff ended it by giving them the call.
    let floors = records(
        c,
        "SELECT operation_record_id,is_candidate FROM native_private_content_floors
         WHERE connection_id=?1 AND operation_record_id IS NOT ?2",
        connection,
        context,
    )?;
    for (floor, invited) in floors {
        let spent = invited
            && connection == outgoing
            && occupancy::admitted_from(c, runtime, &context.session_id, &floor, connection)?;
        if !spent {
            return Err(Error::forbidden());
        }
        passed_on = true;
    }
    let holds = records(c, "SELECT n.operation_record_id,0 FROM issued_native_consultations n JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state IN ('prepared','submitting','confirmed','unknown') LEFT JOIN confirmed_private_lifetimes l ON l.operation_record_id=n.operation_record_id WHERE json_extract(n.selection_json,'$.remote.connection_id')=?1 AND n.operation_record_id IS NOT ?2 AND l.restored_at IS NULL AND NOT EXISTS(SELECT 1 FROM issued_native_returns r JOIN issued_consultation_effects re ON re.id=r.effect_id AND re.state='confirmed' WHERE r.consultation_record_id=n.operation_record_id AND r.applied_json IS NOT NULL)", connection, context)?;
    if holds
        .iter()
        .any(|(hold, _)| connection != retained || !ended.contains(hold))
    {
        return Err(Error::forbidden());
    }
    Ok(passed_on)
}

fn resolve_in(
    store: &Store,
    c: &Connection,
    selection: &NativeHandoffSelection,
    attempt: Option<&crate::NativeHandoffAdmission>,
) -> Result<Scene> {
    if selection.origin.session_incarnation.is_some() {
        return Err(Error::forbidden());
    }
    tracing::debug!(target: "connect_store::native_handoff_planner", lane = "sqlite", record = selection.origin.record_id(), "native handoff scene");
    #[cfg(test)]
    SCENE_RESOLUTIONS.set(SCENE_RESOLUTIONS.get() + 1);
    if let Some(attempt) = attempt {
        if attempt.record_id() != selection.origin.record_id() {
            return Err(Error::forbidden());
        }
        attempt.require_unpublished(store, c)?;
    }
    let actor = selection.origin.require(store, c)?;
    let mut context = selection.origin.context(store, c)?;
    let mut scopes = vec![AuthorityScope::identity(
        &actor.identity_id,
        AuthorityMode::Read,
    )?];
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        &context.conversation_id,
        AuthorityMode::Read,
    )?);
    let mut expires_at = (crate::now() + 5)
        .min(actor.expires_at)
        .min(selection.origin.request().expires_at);
    let actual = selection
        .sources
        .iter()
        .map(|s| s.connection_id().to_owned())
        .collect::<BTreeSet<_>>();
    if actual.len() != selection.sources.len() {
        return Err(Error::forbidden());
    }
    let expected = installed_roster(store, c, &context.session_id)?;
    if actual != expected {
        return Err(Error::forbidden());
    }
    let select = |pid: &str, explicit: &Option<String>| -> Result<String> {
        let candidates = selection
            .sources
            .iter()
            .filter(|s| {
                s.participant_id() == pid
                    && explicit.as_ref().is_none_or(|id| id == s.connection_id())
            })
            .collect::<Vec<_>>();
        if candidates.len() != 1 {
            return Err(Error::forbidden());
        }
        Ok(candidates[0].connection_id().into())
    };
    let outgoing = select(&context.source_participant, &context.source_connection_id)?;
    let incoming = select(&context.target_participant, &context.target_connection_id)?;
    let retained = context.retained_connection_id.clone();
    if outgoing == incoming || outgoing == retained || incoming == retained {
        return Err(Error::forbidden());
    }
    context.source_connection_id = Some(outgoing.clone());
    context.target_connection_id = Some(incoming.clone());
    let mut phone = phone::resolve(store, c, selection, &context, &actual, &mut scopes)?;
    let mut snapshots = BTreeMap::new();
    let mut actors = BTreeMap::new();
    let mut subscriptions = BTreeMap::new();
    let mut quarantined = BTreeSet::new();
    let runtime = store.runtime_epoch();
    // Private consultations that an earlier completed handoff ended while it
    // kept this caller. They no longer hold the caller; any other one does.
    let ended = match occupancy::ended_beside(c, runtime, &context.session_id, &retained)? {
        Lookup::Mounted(ended) => ended,
        Lookup::Historical => BTreeSet::new(),
    };
    for source in &selection.sources {
        if source.session_id() != context.session_id
            || source.conversation_id() != context.conversation_id
        {
            return Err(Error::forbidden());
        }
        let mut passed_on = false;
        if source.participant_id() == context.source_participant
            || source.connection_id() == incoming
            || source.connection_id() == retained
        {
            passed_on = superseded(
                store,
                c,
                &context,
                &ended,
                source.connection_id(),
                &outgoing,
                &retained,
            )?;
        }
        let physical = crate::identity::actor_from_connection(
            c,
            source
                .binding
                .credentials
                .last()
                .ok_or_else(Error::forbidden)?,
        )?;
        let candidate_context: Option<String> = c
            .query_row(
                "SELECT operation_record_id FROM issued_native_consultation_legs WHERE connection_id=?1",
                [source.connection_id()],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?;
        let member =
            crate::audience::member(c, &physical.identity_id, source.conversation_id(), true)?;
        if source.participant_id() == context.source_participant
            && context.outgoing == OutgoingDisposition::Observe
        {
            physical.require("session.observation")?;
        }
        if source.connection_id() == incoming {
            // The exact incoming signed offer identifies a current explicit
            // target policy. Neither a copied reference nor the caller's grant
            // can replace the target's independently current named grant.
            if context.policy_ref != source.offer_record_id() {
                return Err(Error::forbidden());
            }
            physical.require("session.handoff")?;
            // Private model memory must never become a public speaker. The
            // caller must select a fresh safe public AI instance instead.
            if member.kind == IdentityKind::Ai
                && crate::connection_control::private_consultation::private_partner(
                    c,
                    source.connection_id(),
                )?
                .is_some()
            {
                return Err(Error::new(
                    "private-context-required",
                    "Handoff requires a fresh public AI instance",
                ));
            }
        }
        // An unselected old private candidate is closed to all handoff media.
        // Its provider may already be unavailable; use current physical closure
        // facts rather than borrowing the private provider's readiness/grant.
        let own_candidate = candidate_context
            .as_ref()
            .is_some_and(|record| Some(record) == context.consultation_record_id.as_ref());
        let isolate = own_candidate
            && source.connection_id() != incoming
            && (source.participant_id() != context.source_participant
                || context.outgoing == OutgoingDisposition::Leave)
            && source.connection_id() != retained;
        let (view, required, expiry) = if isolate {
            quarantined.insert(source.connection_id().to_owned());
            returns::closure_facts(store, c, source)?
        } else if passed_on {
            // This speaker's private offer is superseded by the handoff that
            // gave them the call. No other handoff may be unfinished on it.
            let own = attempt.map(|attempt| attempt.record_id());
            handoff_lifetime::require_no_other(store, c, source, own)?;
            returns::handoff_facts(store, c, source)?
        } else if let Some(attempt) = attempt {
            facts_for_handoff_cut(store, c, source, attempt)?
        } else {
            facts(store, c, source)?
        };
        if !actor.permits_recipient(&view.session.actor.identity_id) {
            return Err(Error::forbidden());
        }
        subscriptions.insert(
            source.connection_id().to_owned(),
            !isolate && subscription_permission(c, source)?,
        );
        actors.insert(source.connection_id().to_owned(), physical);
        snapshots.insert(source.connection_id().to_owned(), view);
        scopes.extend(required);
        expires_at = expires_at.min(expiry);
    }
    if let Some(phone) = &mut phone {
        superseded(store, c, &context, &ended, &retained, &outgoing, &retained)?;
        expires_at = expires_at.min(phone.expires_at);
        if !actor.permits_recipient(&phone.identity) || !phone.may_receive() {
            return Err(Error::forbidden());
        }
        // Everyone in the switch hears the phone by a right of their own. The
        // ones outside it get none here, whatever they may hear today.
        for source in &selection.sources {
            let id = source.connection_id();
            let observes = source.participant_id() == context.source_participant
                && context.outgoing == OutgoingDisposition::Observe;
            if id != incoming && !observes {
                continue;
            }
            if quarantined.contains(id)
                || !subscriptions[id]
                || !actors[id].permits_recipient(&phone.identity)
                || !phone.permits_recipient(&snapshots[id].session.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            phone.listeners.insert(id.to_owned());
        }
    } else {
        let remote = snapshots.get(&retained).ok_or_else(Error::forbidden)?;
        if remote.connection.participant_id == context.source_participant
            || remote.connection.participant_id == context.target_participant
        {
            return Err(Error::forbidden());
        }
    }
    let mut views = BTreeMap::new();
    for target in &selection.sources {
        let tid = target.connection_id();
        let target_view = &snapshots[tid];
        let outgoing_target = target.participant_id() == context.source_participant;
        let affected_target = outgoing_target || tid == incoming || tid == retained;
        views.insert(
            (tid.into(), None),
            (target_view.clone(), None, subscriptions[tid]),
        );
        for source in &selection.sources {
            let sid = source.connection_id();
            if tid == sid || quarantined.contains(tid) || quarantined.contains(sid) {
                continue;
            }
            let outgoing_source = source.participant_id() == context.source_participant;
            let affected_source = outgoing_source || sid == incoming || sid == retained;
            let intended = (tid == incoming && sid == retained)
                || (tid == retained && sid == incoming)
                || (outgoing_target
                    && context.outgoing == OutgoingDisposition::Observe
                    && (sid == incoming || sid == retained));
            let allowed = if affected_target || affected_source {
                intended
            } else {
                // Unrelated independently prepared peers remain closed even
                // inside the complete scene read for another handoff.
                let mut allowed =
                    !target_view.handoff_preparation && !snapshots[sid].handoff_preparation;
                for (private, other) in [(target, source), (source, target)] {
                    if crate::connection_control::private_consultation::private_partner(
                        c,
                        private.connection_id(),
                    )?
                    .is_some_and(|partner| partner != other.connection_id())
                    {
                        allowed = false;
                    }
                }
                allowed
            };
            if !allowed {
                continue;
            }
            let publisher = &snapshots[sid];
            let permitted = subscriptions[tid]
                && actors[tid].permits_recipient(&publisher.session.actor.identity_id)
                && actors[sid].permits_recipient(&target_view.session.actor.identity_id);
            if intended && !permitted {
                return Err(Error::forbidden());
            }
            if permitted {
                views.insert(
                    (tid.into(), Some(sid.into())),
                    (target_view.clone(), Some(publisher.clone()), true),
                );
            }
        }
    }
    Ok(Scene {
        context,
        views,
        phone,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
    })
}
impl Store {
    /// Whether a private consultation took over the audience that this handoff
    /// left, and has returned. Nothing of that audience is left to consume.
    /// This is planning metadata and never a route or media grant.
    pub fn native_handoff_audience_replaced(&self, handoff: &str, retained: &str) -> Result<bool> {
        let c = self.try_connection()?;
        crate::transitions::private_execution::floor::returned_after(&c, retained, handoff)
    }

    /// Read a handoff's original scene from the cold control metadata pool.
    pub fn native_handoff_planning_read(
        &self,
        origin: &NativeHandoffOrigin,
        sources: &[Arc<NativeMediaOrigin>],
        phones: &[SipAudienceOrigin],
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffRead> {
        NativeHandoffSelection::new(origin.clone(), sources.to_vec(), phones.to_vec())
            .planning_read(self, wait)
    }

    pub fn try_native_handoff_read(
        &self,
        origin: &NativeHandoffOrigin,
        sources: &[Arc<NativeMediaOrigin>],
    ) -> Result<NativeHandoffRead> {
        self.try_handoff_scene_read(NativeHandoffSelection::new(
            origin.clone(),
            sources.to_vec(),
            Vec::new(),
        ))
    }

    fn try_handoff_scene_read(
        &self,
        selection: NativeHandoffSelection,
    ) -> Result<NativeHandoffRead> {
        if let Some(owner) = selection.origin.session_owner(self)? {
            selection.require_devices()?;
            return owner.planning_read(
                self,
                &selection.origin,
                &selection.sources,
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            );
        }
        let scopes = {
            let c = self.try_connection()?;
            resolve(self, &c, &selection)?.scopes
        };
        let held = self.try_acquire_authority(&scopes)?;
        let c = self.try_connection()?;
        self.native_handoff_read_with_authority(&c, selection, held)
    }
    // Reuse one already-owned interval at the actual handoff cut. In particular,
    // a supplied Writer must not recursively acquire a nested packet Read.
    pub(crate) fn native_handoff_read_with_authority(
        &self,
        c: &Connection,
        selection: NativeHandoffSelection,
        held: Arc<crate::AuthorityGuardSet>,
    ) -> Result<NativeHandoffRead> {
        let scene = resolve(self, c, &selection)?;
        self.native_handoff_read_from_scene(c, selection, held, scene)
    }

    /// One post-admission transaction supplies both the complete purpose
    /// Writer check and the route projection. A scene never crosses snapshots.
    pub(crate) fn native_handoff_read_for_attempt(
        &self,
        tx: &rusqlite::Transaction<'_>,
        selection: NativeHandoffSelection,
        held: Arc<crate::AuthorityGuardSet>,
        attempt: &crate::NativeHandoffAdmission,
        plan: &serde_json::Value,
    ) -> Result<NativeHandoffRead> {
        self.fresh_handoff_cut_view(tx, selection, held, Some(attempt), plan)
    }

    /// Derive authority coverage, the validated plan and the usable route
    /// projection from one scene in the same transaction under a real Writer.
    pub(crate) fn fresh_handoff_cut_view(
        &self,
        tx: &rusqlite::Transaction<'_>,
        selection: NativeHandoffSelection,
        held: Arc<crate::AuthorityGuardSet>,
        attempt: Option<&crate::NativeHandoffAdmission>,
        plan: &serde_json::Value,
    ) -> Result<NativeHandoffRead> {
        let scene = resolve_in(self, tx, &selection, attempt)?;
        let required = selection.authority_scopes(self, tx, scene.scopes.clone(), true)?;
        if !self.authority_covers(&held, &required) {
            return Err(Error::forbidden());
        }
        selection.validate_resolved_plan(self, tx, plan, &scene)?;
        self.native_handoff_read_from_scene(tx, selection, held, scene)
    }

    fn native_handoff_read_from_scene(
        &self,
        c: &Connection,
        mut selection: NativeHandoffSelection,
        held: Arc<crate::AuthorityGuardSet>,
        scene: Scene,
    ) -> Result<NativeHandoffRead> {
        let Scene {
            context,
            views,
            phone,
            scopes,
            expires_at,
        } = scene;
        if !self.authority_covers(&held, &scopes) || crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        let owner = self.require_runtime_owner()?;
        let actor = selection.origin.require(self, &c)?;
        let member =
            crate::audience::member(&c, &actor.identity_id, &context.conversation_id, true)?;
        let mut caller = views
            .values()
            .next()
            .ok_or_else(Error::forbidden)?
            .0
            .session
            .clone();
        caller.present = crate::runtime_membership::adapters::present(
            c,
            &context.session_id,
            &member.participant_id,
            member.membership_epoch,
        )?
        .is_some_and(|m| m.identity == member.identity_id);
        caller.actor = member;
        let phone = phone
            .map(|phone| {
                let kept = phone::kept(&selection.phones, &context)?.ok_or_else(Error::storage)?;
                let read = kept.read(self, c, held.clone(), expires_at)?;
                selection.kept = Some(phone.slot);
                Ok(phone::PhoneRead {
                    connection: phone.connection,
                    incoming: context
                        .target_connection_id
                        .clone()
                        .ok_or_else(Error::storage)?,
                    listeners: phone.listeners,
                    read: Arc::new(read),
                })
            })
            .transpose()?;
        let reads = views
            .into_iter()
            .map(|(key, (target, source, may_subscribe))| {
                (
                    key,
                    NativeMediaRead {
                        _live: None,
                        _source_live: None,
                        established: None,
                        target,
                        source,
                        _scopes: held.clone(),
                        owner: owner.clone(),
                        expires_at,
                        may_subscribe,
                    },
                )
            })
            .collect();
        Ok(NativeHandoffRead {
            session_owner: None,
            selection,
            context,
            reads,
            phone,
            expires_at,
            caller,
        })
    }
}
