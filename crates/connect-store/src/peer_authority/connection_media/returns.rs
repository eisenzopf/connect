//! Purpose-bound fresh native views for restoring one captured audience.
//! No view here permits private-candidate content to enter a public receiver.
use super::consultation_sip;
use super::*;
use crate::transitions::{native_command, private_execution};
use crate::{NativeConsultationReturnOrigin, SipAudienceOrigin, SipAudienceRead};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

fn control_read_refused(stage: &'static str, error: Error) -> Error {
    tracing::debug!(target: "connect_store::native_return::admission", stage, code=%error.code,
        "Original native return control read refused");
    error
}
fn phase_error(name: &str, mut error: Error) -> Error {
    error.message = format!("Return {name}: {}", error.message);
    error
}

#[derive(Clone)]
pub struct NativeReturnSelection {
    pub(crate) origin: NativeConsultationReturnOrigin,
    sources: Vec<Arc<NativeMediaOrigin>>,
    sips: Vec<SipAudienceOrigin>,
    sip_snapshots: Vec<serde_json::Value>,
}
pub struct NativeReturnRead {
    selection: NativeReturnSelection,
    reads: BTreeMap<(String, Option<String>), Arc<NativeMediaRead>>,
    expires_at: i64,
    sip_reads: BTreeMap<String, Arc<SipAudienceRead>>,
    sip_send: BTreeSet<(String, String)>,
    candidate: String,
    interval: Arc<AuthorityGuardSet>,
    mutation_routing: Vec<AuthorityScope>,
    pub(crate) drain_readers: bool,
}
impl NativeReturnRead {
    /// The owned control worker can wait for other readers to leave after
    /// consuming this view. Its original AuthorityWait and expiry still apply.
    /// This choice grants no scope and never follows the resulting media read.
    pub fn drain_readers_on_contention(mut self) -> Self {
        self.drain_readers = true;
        self
    }

    pub(crate) fn limit(&mut self, deadline: i64) -> Result<()> {
        self.expires_at = self.expires_at.min(deadline);
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn selection(&self) -> &NativeReturnSelection {
        &self.selection
    }
    pub(crate) fn origin(&self) -> &NativeConsultationReturnOrigin {
        &self.selection.origin
    }

    pub fn consultation_record_id(&self) -> &str {
        self.origin().consultation_record_id()
    }
    pub fn is_primary_sip(&self, id: &str) -> bool {
        self.selection.origin.request.connection_id.as_deref() == Some(id)
            && self.sip_reads.contains_key(id)
    }
    /// Bind a retirement listener to the exact native transport selected
    /// for this return. SIP and previously departed candidates have none.
    pub fn native_candidate_runtime_id(&self) -> Option<&str> {
        self.selection
            .sources
            .iter()
            .find(|source| source.connection_id() == self.candidate)
            .map(|source| source.runtime_connection_id())
    }
    pub fn is_candidate_sip(&self, id: &str) -> bool {
        self.candidate == id && self.sip_reads.contains_key(id)
    }
    pub fn current(&self) -> bool {
        crate::now() < self.expires_at
            && self.reads.values().all(|r| r.current())
            && self.sip_reads.values().all(|r| r.current())
    }
    pub fn sip(&self, id: &str) -> Option<Arc<SipAudienceRead>> {
        self.sip_reads.get(id).cloned()
    }
    pub fn sip_receive(
        &self,
        native: &str,
        sip: &str,
    ) -> Option<(&SipAudienceRead, &NativeMediaRead)> {
        if !self.current() || self.candidate == sip {
            return None;
        }
        let phone = self.sip_reads.get(sip)?;
        let target = self.reads.get(&(native.into(), Some(sip.into())))?;
        Some((phone.as_ref(), target.as_ref()))
    }
    /// Separately authorized SIP-target/native-source return edge. This never
    /// converts the phone into a native projection or reuses receive permission.
    pub fn sip_send(
        &self,
        sip: &str,
        native: &str,
    ) -> Option<(&SipAudienceRead, &NativeMediaRead)> {
        if !self.current() || !self.sip_send.contains(&(sip.into(), native.into())) {
            return None;
        }
        Some((
            self.sip_reads.get(sip)?.as_ref(),
            self.reads.get(&(native.into(), None))?.as_ref(),
        ))
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn media(&self, target: &str, source: Option<&str>) -> Option<&NativeMediaRead> {
        // SIP edges are available only as their typed source/target pair;
        // they must never masquerade as a native source projection.
        if source.is_some_and(|id| self.sip_reads.contains_key(id)) {
            return None;
        }
        self.reads
            .get(&(target.into(), source.map(str::to_owned)))
            .map(Arc::as_ref)
    }
    pub(crate) fn into_mutation_selection(
        self,
        store: &Store,
    ) -> Result<(NativeReturnSelection, Vec<AuthorityScope>, i64)> {
        if !self.current() || !store.authority_covers(&self.interval, &[]) {
            return Err(Error::forbidden());
        }
        // Scope metadata routes fresh admission only. Dropping this consumed
        // value releases every old Read before the caller acquires Write.
        Ok((
            self.selection.clone(),
            self.mutation_routing.clone(),
            self.expires_at,
        ))
    }
    pub(crate) fn into_selection(self) -> Result<NativeReturnSelection> {
        if !self.current() {
            return Err(Error::new(
                "forbidden",
                "Native return planning read expired",
            ));
        }
        Ok(self.selection.clone())
    }
}
impl NativeReturnSelection {
    // Original owned CONTROL resolution only. Both captures use one primary
    // interval each; SQL is released before file admission. No packet API waits.
    pub(crate) fn read_with_wait(
        &self,
        store: &Store,
        original_until: &mut i64,
        wait: &crate::AuthorityWait,
        validate: impl Fn(&Connection) -> Result<()>,
    ) -> Result<NativeReturnRead> {
        let wait = wait.bounded(std::time::Duration::from_secs(
            (*original_until).saturating_sub(crate::now()).max(0) as u64,
        ));
        let scopes = {
            let c = store
                .try_connection_with_wait(&wait)
                .map_err(|e| control_read_refused("control-first-sql", e))?;
            validate(&c).map_err(|e| control_read_refused("control-bound", e))?;
            let selected = store
                .native_return_selection_in(&c, &self.origin, &self.sources, &self.sips)
                .map_err(|e| control_read_refused("control-selection", e))?;
            let (_, scopes, expires, _) = resolve(store, &c, &selected)
                .map_err(|e| control_read_refused("control-facts", e))?;
            // Preserve first facts' cutoff even if a later admission refuses.
            *original_until = (*original_until).min(expires);
            scopes
        };
        let wait = wait.bounded(std::time::Duration::from_secs(
            (*original_until).saturating_sub(crate::now()).max(0) as u64,
        ));
        let held = store
            .acquire_authority(&scopes, &wait)
            .map_err(|e| control_read_refused("control-file-read", e))?;
        let c = store
            .try_connection_with_wait(&wait)
            .map_err(|e| control_read_refused("control-current-sql", e))?;
        validate(&c).map_err(|e| control_read_refused("control-current-bound", e))?;
        let selected = store
            .native_return_selection_in(&c, &self.origin, &self.sources, &self.sips)
            .map_err(|e| control_read_refused("control-current-selection", e))?;
        let read = store
            .native_return_read_in(&c, selected, held, *original_until)
            .map_err(|e| control_read_refused("control-current", e))?;
        *original_until = (*original_until).min(read.expires_at());
        wait.check()?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
    pub(crate) fn read(&self, store: &Store) -> Result<NativeReturnRead> {
        store.try_native_return_read(&self.origin, &self.sources, &self.sips)
    }
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        let mut sources = self.sources.iter().collect::<Vec<_>>();
        sources.sort_by_key(|s| s.connection_id());
        let mut selected = sources.into_iter().map(|s| describe(s)).collect::<Vec<_>>();
        selected.extend(self.sip_snapshots.clone());
        serde_json::json!(selected)
    }
    pub(crate) fn scopes(
        &self,
        store: &Store,
        c: &Connection,
        write: bool,
    ) -> Result<Vec<AuthorityScope>> {
        let (_, mut scopes, _, _) = resolve(store, c, self)?;
        if write {
            scopes.extend(store.native_return_mutation_scopes(
                c,
                self.origin.record_id(),
                false,
            )?);
        }
        AuthorityScope::merged(&scopes)
    }
    pub(crate) fn validate_plan(&self, c: &Connection, plan: &serde_json::Value) -> Result<()> {
        if plan["operation_id"] != self.origin.record
            || plan["consultation_record_id"] != self.origin.consultation_record_id()
            || plan["restore"] != true
            || !plan["audience_revision"]
                .as_u64()
                .is_some_and(|v| v < 9_007_199_254_740_990)
            || !plan["activate_muted"].is_null()
            || !plan["receivers"].as_object().is_some_and(|v| v.is_empty())
        {
            return Err(Error::forbidden());
        }
        let context: serde_json::Value = match private_execution::issued_return(c, &self.origin.record)? {
            Some(a) => serde_json::from_str(&a.target.context),
            None => {
                let json = c.query_row(
                    "SELECT context_selection_json FROM issued_native_returns WHERE operation_record_id=?1",
                    [&self.origin.record], |r| r.get::<_,String>(0),
                ).map_err(|_|Error::storage())?;
                serde_json::from_str(&json)
            }
        }.map_err(|_|Error::storage())?;
        let selected_ids = self
            .sources
            .iter()
            .map(|s| s.connection_id())
            .chain(self.sips.iter().map(|s| s.connection_id()))
            .collect::<BTreeSet<_>>();
        let mut departed = BTreeSet::<String>::new();
        for port in context["private"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .chain(std::iter::once(&context["remote"]))
        {
            let id = port["connection_id"].as_str().ok_or_else(Error::storage)?;
            if selected_ids.contains(id) {
                continue;
            }
            let ended = if port.get("source_kind").is_some() {
                Store::recorded_sip_departure(c, port, &self.origin.runtime)?
            } else if let Some(state) =
                native_command::captured_port(c, &self.origin.request, &self.origin.runtime, port)?
            {
                matches!(state, native_command::CapturedPort::Retired)
            } else if let Some(retired) = SessionOffers::private_departure(
                c,
                &self.origin.request.session_id,
                self.origin.consultation_record_id(),
                port,
            )? {
                retired
            } else {
                let historical = crate::operations::application::history::installed(c)?
                    .is_none_or(|names| names.prior_connection(id));
                let recorded: bool = historical && c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_lifetimes l JOIN current_native_connections v ON v.id=l.connection_id JOIN current_native_offers m ON m.connection_id=v.id WHERE l.connection_id=?1 AND l.generation=?2 AND l.runtime_epoch=?3 AND l.retired=1 AND v.state IN ('retired','failed') AND v.participant_id=?4 AND v.membership_epoch=?5 AND m.runtime_connection_id=?6)",params![id,port["generation"].as_u64().ok_or_else(Error::storage)?,self.origin.runtime,port["participant_id"].as_str().ok_or_else(Error::storage)?,port["membership_epoch"].as_u64().ok_or_else(Error::storage)?,port["runtime_connection_id"].as_str().ok_or_else(Error::storage)?],|r|r.get(0)).map_err(|_|Error::storage())?;
                recorded
                    || held_port_ended(
                        c,
                        &self.origin.request.session_id,
                        id,
                        port["runtime_connection_id"]
                            .as_str()
                            .ok_or_else(Error::storage)?,
                    )?
            };
            if !ended {
                return Err(Error::new(
                    "forbidden",
                    "Native return departure is not recorded",
                ));
            }
            departed.insert(
                port["runtime_connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?
                    .into(),
            );
        }
        let declared = plan["known_departed_connections"]
            .as_array()
            .ok_or_else(Error::forbidden)?;
        let declared_ids = declared
            .iter()
            .map(|v| v.as_str().map(str::to_owned).ok_or_else(Error::forbidden))
            .collect::<Result<BTreeSet<_>>>()?;
        if declared_ids != departed || declared.len() != departed.len() {
            return Err(Error::new(
                "forbidden",
                "Native return departures differ from the original context",
            ));
        }
        let original = context["private"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .map(|s| {
                s["runtime_connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)
            })
            .collect::<Result<BTreeSet<_>>>()?;
        let selected = plan["private_connections"]
            .as_array()
            .ok_or_else(Error::forbidden)?
            .iter()
            .map(|s| s.as_str().ok_or_else(Error::forbidden))
            .collect::<Result<BTreeSet<_>>>()?;
        if original != selected
            || selected.len() != 2
            || plan["private_connections"].as_array().map(Vec::len) != Some(2)
        {
            return Err(Error::forbidden());
        }
        let revisions = plan["expected_receiver_revisions"]
            .as_object()
            .ok_or_else(Error::forbidden)?;
        if revisions.len() != self.sources.len() + self.sips.len() {
            return Err(Error::new(
                "forbidden",
                "Native return receiver and source sets differ",
            ));
        }
        for source in &self.sources {
            let revision = receiver_revision(c, source)?;
            if revision >= 9_007_199_254_740_990 {
                return Err(Error::forbidden());
            }
            if revisions
                .get(source.runtime_connection_id())
                .and_then(|v| v.as_u64())
                != Some(revision)
            {
                return Err(Error::new(
                    "forbidden",
                    "Native return stream revision changed",
                ));
            }
        }
        consultation_sip::validate_revisions(c, &self.sips, plan)?;
        Ok(())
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
fn resolve(
    store: &Store,
    c: &Connection,
    selection: &NativeReturnSelection,
) -> Result<(Views, Vec<AuthorityScope>, i64, String)> {
    let (actor, _, issued) = selection
        .origin
        .require_issued(store, c)
        .map_err(|e| phase_error("origin", e))?;
    let mut scopes = vec![
        AuthorityScope::identity(&actor.identity_id, AuthorityMode::Read)?,
        AuthorityScope::conversation(
            &selection.origin.request.conversation_id,
            AuthorityMode::Read,
        )?,
    ];
    let mut expires_at = (crate::now() + 5)
        .min(actor.expires_at)
        .min(selection.origin.request.expires_at);
    let (candidate, context): (String, serde_json::Value) = match issued {
        Some(a) => (
            a.candidate,
            serde_json::from_str(&a.target.context).map_err(|_| Error::storage())?,
        ),
        None => {
            let (id, json): (String, String) = c.query_row(
                "SELECT l.connection_id,n.context_selection_json FROM issued_native_returns n
                 JOIN consultation_candidate_bindings l ON l.operation_record_id=n.consultation_record_id
                 WHERE n.operation_record_id=?1",
                [&selection.origin.record], |r| Ok((r.get(0)?,r.get(1)?)),
            ).map_err(|_|Error::storage())?;
            (
                id,
                serde_json::from_str(&json).map_err(|_| Error::storage())?,
            )
        }
    };
    let primary =
        crate::connection_control::private_consultation::replacement_lineage::primary_for_return(
            c,
            selection.origin.consultation_record_id(),
            store.runtime_epoch(),
        )?;
    let actual = selection
        .sources
        .iter()
        .map(|s| s.connection_id().to_owned())
        .collect::<BTreeSet<_>>();
    if actual.len() != selection.sources.len() {
        return Err(Error::forbidden());
    }
    let mut runtime_ids = selection
        .sources
        .iter()
        .map(|s| s.runtime_connection_id())
        .collect::<BTreeSet<_>>();
    if runtime_ids.len() != selection.sources.len()
        || selection
            .sips
            .iter()
            .any(|s| !runtime_ids.insert(s.runtime_connection_id()))
    {
        return Err(Error::forbidden());
    }
    let expected = installed_roster(store, c, &selection.origin.request.session_id)?;
    if actual != expected {
        return Err(Error::new("forbidden", "Native return source set changed"));
    }
    for source in &selection.sips {
        for original in context["private"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .chain(std::iter::once(&context["remote"]))
        {
            if original["connection_id"] == source.connection_id()
                && original != &source.return_facts(store, c, &candidate)?.1
            {
                return Err(Error::forbidden());
            }
        }
    }
    let (sip_scopes, sip_expiry) = store.sip_audience_facts_with_closure(
        c,
        &selection.origin.request.conversation_id,
        &selection.origin.request.session_id,
        &selection.sips,
        selection
            .sources
            .iter()
            .map(|s| s.connection_id().to_owned()),
        Some(&candidate),
    )?;
    scopes.extend(sip_scopes);
    expires_at = expires_at.min(sip_expiry);
    let mut snapshots = BTreeMap::new();
    let mut may_subscribe = BTreeMap::new();
    for source in &selection.sources {
        if source.session_id() != selection.origin.request.session_id
            || source.conversation_id() != selection.origin.request.conversation_id
        {
            return Err(Error::forbidden());
        }
        for original in context["private"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .chain(std::iter::once(&context["remote"]))
        {
            if original["connection_id"] == source.connection_id() {
                let deadline = captured_deadline(
                    original,
                    describe(source),
                    source.credential_epoch(),
                    || {
                        // An RTP-only projection precedes Applied. It cannot authorize a return.
                        if source.rtp_credential_projection.is_some() {
                            return Err(Error::forbidden());
                        }
                        let (offer, signer, expiry) = store.current_return_signer(
                            c,
                            &selection.origin.request,
                            original,
                            source.session_active().is_some(),
                        )?;
                        if offer != source.offer_record_id() {
                            return Err(Error::forbidden());
                        }
                        Ok((signer, expiry))
                    },
                )?;
                expires_at = expires_at.min(deadline);
            }
        }
        let (view, required, expiry) =
            if source.connection_id() == candidate || source.connection_id() == primary {
                // This fresh return already validated the original captured context.
                // Restore its primary without reopening the old private media grant;
                // its partner may have lost receive rights or already departed.
                closure_facts(store, c, source).map_err(|e| phase_error("native closure", e))?
            } else {
                facts(store, c, source).map_err(|e| phase_error("native programme", e))?
            };
        if !actor.permits_recipient(&view.session.actor.identity_id) {
            return Err(Error::forbidden());
        }
        scopes.extend(required);
        expires_at = expires_at.min(expiry);
        may_subscribe.insert(
            source.connection_id().to_owned(),
            subscription_permission(c, source)?,
        );
        snapshots.insert(source.connection_id().to_owned(), view);
    }
    let mut views = BTreeMap::new();
    for target in &selection.sources {
        views.insert(
            (target.connection_id().into(), None),
            (
                snapshots[target.connection_id()].clone(),
                None,
                may_subscribe[target.connection_id()],
            ),
        );
        for source in &selection.sources {
            if target.connection_id() == source.connection_id()
                || target.connection_id() == candidate
                || source.connection_id() == candidate
            {
                continue;
            }
            let mut allowed = true;
            for (private, other) in [(target, source), (source, target)] {
                if private.connection_id() != primary {
                    if let Some(partner) =
                        crate::connection_control::private_consultation::private_partner(
                            c,
                            private.connection_id(),
                        )?
                    {
                        if partner != other.connection_id() {
                            allowed = false;
                        }
                    }
                }
            }
            if allowed {
                let receiver = &snapshots[target.connection_id()];
                let publisher = &snapshots[source.connection_id()];
                if !crate::audience::member(
                    c,
                    &receiver.session.actor.identity_id,
                    target.conversation_id(),
                    true,
                )?
                .active
                {
                    return Err(Error::forbidden());
                }
                let target_credential = target
                    .binding
                    .credentials
                    .last()
                    .ok_or_else(Error::forbidden)?;
                let source_credential = source
                    .binding
                    .credentials
                    .last()
                    .ok_or_else(Error::forbidden)?;
                let receiver_actor = crate::identity::actor_from_connection(c, target_credential)?;
                let publisher_actor = crate::identity::actor_from_connection(c, source_credential)?;
                if receiver_actor.permits_recipient(&publisher.session.actor.identity_id)
                    && publisher_actor.permits_recipient(&receiver.session.actor.identity_id)
                {
                    views.insert(
                        (
                            target.connection_id().into(),
                            Some(source.connection_id().into()),
                        ),
                        (
                            receiver.clone(),
                            Some(publisher.clone()),
                            may_subscribe[target.connection_id()],
                        ),
                    );
                }
            }
        }
    }
    Ok((
        views,
        AuthorityScope::merged(&scopes)?,
        expires_at,
        candidate,
    ))
}
impl Store {
    /// Original CONTROL planning only. The seed carries no SIP facts/grant:
    /// read_with_wait rebuilds the exact SIP selection and current scopes in
    /// its first SQL unit and again under the complete final Read interval.
    pub fn native_return_planning_read_with_wait(
        &self,
        origin: &NativeConsultationReturnOrigin,
        sources: &[Arc<NativeMediaOrigin>],
        sips: &[SipAudienceOrigin],
        original_until: &mut i64,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeReturnRead> {
        NativeReturnSelection {
            origin: origin.clone(),
            sources: sources.to_vec(),
            sips: sips.to_vec(),
            sip_snapshots: Vec::new(),
        }
        .read_with_wait(self, original_until, wait, |_| Ok(()))
    }
    pub fn try_native_return_read(
        &self,
        origin: &NativeConsultationReturnOrigin,
        sources: &[Arc<NativeMediaOrigin>],
        sips: &[SipAudienceOrigin],
    ) -> Result<NativeReturnRead> {
        let selection = {
            let c = self.try_connection()?;
            self.native_return_selection_in(&c, origin, sources, sips)?
        };
        let scopes = {
            let c = self.try_connection()?;
            resolve(self, &c, &selection)
                .map_err(|e| phase_error("scope derivation", e))?
                .1
        };
        let held = self.try_acquire_authority(&scopes)?;
        let c = self.try_connection()?;
        self.native_return_read_in(&c, selection, held, i64::MAX)
    }
    fn native_return_selection_in(
        &self,
        c: &Connection,
        origin: &NativeConsultationReturnOrigin,
        sources: &[Arc<NativeMediaOrigin>],
        sips: &[SipAudienceOrigin],
    ) -> Result<NativeReturnSelection> {
        // Native-only returns have no SIP snapshot to construct. resolve()
        // still checks the signed candidate, the full roster and the current
        // primary under the acquired scopes.
        let sip_snapshots = if sips.is_empty() {
            Vec::new()
        } else {
            let candidate = match private_execution::issued_return(c, &origin.record)? {
                Some(issued) => issued.candidate,
                None => c.query_row(
                    "SELECT connection_id FROM consultation_candidate_bindings WHERE operation_record_id=?1",
                    [origin.consultation_record_id()],
                    |r| r.get::<_, String>(0),
                ).map_err(|_| Error::storage())?,
            };
            consultation_sip::return_snapshot(self, c, sips, &candidate)
                .map_err(|e| phase_error("SIP snapshot", e))?
        };
        Ok(NativeReturnSelection {
            origin: origin.clone(),
            sources: sources.to_vec(),
            sips: sips.to_vec(),
            sip_snapshots,
        })
    }
    pub(crate) fn native_return_read_in(
        &self,
        c: &Connection,
        selection: NativeReturnSelection,
        held: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<NativeReturnRead> {
        let origin = &selection.origin;
        let sources = &selection.sources;
        let sips = &selection.sips;
        let (views, current, expires_at, candidate) =
            resolve(self, c, &selection).map_err(|e| phase_error("current views", e))?;
        let expires_at = expires_at.min(until);
        if !self.authority_covers(&held, &current) || crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        let mut mutation_routing = current.clone();
        mutation_routing.extend(self.native_return_mutation_scopes(
            c,
            origin.record_id(),
            false,
        )?);
        let mutation_routing = AuthorityScope::merged(&mutation_routing)?;
        let owner = self.require_runtime_owner()?;
        let mut reads = views
            .into_iter()
            .map(|(key, (target, source, may_subscribe))| {
                (
                    key,
                    Arc::new(NativeMediaRead {
                        _live: None,
                        _source_live: None,
                        established: None,
                        target,
                        source,
                        _scopes: held.clone(),
                        owner: owner.clone(),
                        expires_at,
                        may_subscribe,
                    }),
                )
            })
            .collect();
        let sip_reads =
            consultation_sip::return_reads(self, &c, sips, origin, held.clone(), expires_at)
                .map_err(|e| phase_error("SIP control", e))?;
        let primary = crate::connection_control::private_consultation::replacement_lineage::primary_for_return(
            c, origin.consultation_record_id(), self.runtime_epoch(),
        )?;
        let sip_send = consultation_sip::return_edges(
            self, &c, sources, &sip_reads, &mut reads, &primary, &candidate,
        )
        .map_err(|e| phase_error("return edges", e))?;
        Ok(NativeReturnRead {
            candidate,
            sip_send,
            selection,
            reads,
            expires_at,
            sip_reads,
            interval: held,
            mutation_routing,
            drain_readers: false,
        })
    }
}

/// A return still names the immutable consultation slot. Only the owner
/// of that same physical leg may attest a later signer and its new cutoff.
/// The original private lifetime remains an upper bound on the admission.
fn captured_deadline(
    original: &serde_json::Value,
    mut current: serde_json::Value,
    epoch: u64,
    rotation: impl FnOnce() -> Result<(String, i64)>,
) -> Result<i64> {
    let until = original["physical_expires_at"]
        .as_i64()
        .ok_or_else(Error::forbidden)?;
    if original == &current {
        return Ok(until);
    }
    if epoch == 0 {
        return Err(Error::forbidden());
    }
    let (signer, expires) = rotation()?;
    if current["credential_id"] != signer || current["physical_expires_at"] != expires {
        return Err(Error::forbidden());
    }
    current["credential_id"] = original["credential_id"].clone();
    current["physical_expires_at"] = original["physical_expires_at"].clone();
    if current != *original {
        return Err(Error::forbidden());
    }
    Ok(until.min(expires))
}

impl Store {
    /// Read the signer from the same owner used to prove the port live.
    /// This is identity evidence only. The caller must verify current rights.
    pub(crate) fn current_return_signer(
        &self,
        c: &Connection,
        request: &connect_protocol::transitions::TransitionRequest,
        port: &serde_json::Value,
        session_owned: bool,
    ) -> Result<(String, String, i64)> {
        let text = |key: &str| {
            port[key]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(Error::forbidden)
        };
        let connection = text("connection_id")?;
        let runtime = text("runtime_connection_id")?;
        let participant = (
            text("participant_id")?,
            port["membership_epoch"]
                .as_u64()
                .ok_or_else(Error::forbidden)?,
        );
        let generation = port["generation"].as_u64().ok_or_else(Error::forbidden)?;
        let endpoint = text("endpoint_id")?;
        let device = text("device_id")?;
        let key = text("key_id")?;
        let original = text("credential_id")?;
        if session_owned {
            let live = held_connection(c, &request.session_id, connection)?
                .ok_or_else(Error::forbidden)?;
            if !live.is_incarnation(
                &request.conversation_id,
                runtime,
                participant,
                generation,
                (endpoint, device, key),
                original,
            ) {
                return Err(Error::forbidden());
            }
            return Ok((
                live.origin().offer_record_id().to_owned(),
                live.credential()?.to_owned(),
                live.origin().expires_at,
            ));
        }
        let leg = native_command::consultation_leg(
            c,
            self.runtime_epoch(),
            &request.session_id,
            &request.conversation_id,
            connection,
            runtime,
            participant,
            generation,
            endpoint,
            device,
            key,
            original,
        )?;
        Ok((leg.offer, leg.credential, leg.expires))
    }
}

pub(super) fn describe(s: &NativeMediaOrigin) -> serde_json::Value {
    serde_json::json!({"connection_id":s.connection_id(),"runtime_connection_id":s.runtime_connection_id(),"participant_id":s.participant_id(),"membership_epoch":s.membership_epoch(),"generation":s.generation(),"credential_id":s.binding.credentials.last(),"key_id":s.binding.key_id,"key_algorithm":s.binding.algorithm,"public_key_sha256":hex::encode(Sha256::digest(&s.public_key)),"device_id":s.binding.device.id,"device_kind":s.binding.device.kind,"device_platform":s.binding.device.platform,"endpoint_id":s.endpoint_id,"physical_expires_at":s.expires_at})
}

// Candidate closure uses current physical facts, independent of an ended parent
// media wait. This view grants no receive pair involving the private candidate.
pub(super) fn closure_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    physical_facts(store, c, origin, true, true)
}
/// Only a validated current handoff lifetime can replace old offer recipients.
pub(super) fn handoff_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    physical_facts(store, c, origin, false, true)
}
pub(super) fn signal_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    physical_facts(store, c, origin, false, false)
}
fn physical_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    original_resources: bool,
    require_media: bool,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    current_owner(store, origin)?;
    if let Some(active) = origin.session_active() {
        crate::authority_facts::used_process_state();
        if !origin.credential_matches() {
            return Err(Error::forbidden());
        }
        return if require_media {
            active.media_facts()
        } else {
            active.facts()
        };
    }
    super::credential_refresh::require_epoch(store, c, origin)?;
    let attempt_expiry = origin.attempt.current(c, store)?;
    let (meta, key, mut scopes, expires_at) = checked(store, c, &origin.binding)?;
    scopes.push(AuthorityScope::connection(
        origin.connection_id(),
        AuthorityMode::Read,
    )?);
    if require_media {
        meta.actor.require("connection.offer")?;
    }
    if key.public_key != origin.public_key {
        return Err(Error::forbidden());
    }
    if original_resources {
        let recipients =
            crate::connection_control::intent_resources(c, &meta.actor, &origin.intent)?;
        if recipients
            .iter()
            .any(|id| !meta.actor.permits_recipient(id))
        {
            return Err(Error::forbidden());
        }
    }
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        &origin.intent.conversation_id,
        AuthorityMode::Read,
    )?);
    let projection = super::connection_projection::current_projection(
        c,
        &meta.actor,
        &origin.intent,
        &origin.endpoint_id,
        &origin.binding.device.id,
        store.runtime_epoch(),
        false,
    )?;
    if projection.runtime_connection_id != origin.runtime_connection_id
        || projection.connection.participant_id != origin.participant_id
        || projection.connection.membership_epoch != origin.membership_epoch
        || projection.connection.generation != origin.generation
    {
        return Err(Error::forbidden());
    }
    Ok((
        projection,
        scopes,
        expires_at
            .min(origin.expires_at)
            .min(attempt_expiry.unwrap_or(i64::MAX)),
    ))
}

#[cfg(test)]
#[test]
fn return_rotation_requires_an_observed_signer_on_the_identical_physical_leg() {
    use serde_json::json;
    let original = json!({
        "connection_id":"first", "runtime_connection_id":"core", "participant_id":"p",
        "membership_epoch":1, "generation":2, "credential_id":"previous", "key_id":"k",
        "key_algorithm":"EdDSA", "public_key_sha256":"hash", "device_id":"d",
        "device_kind":"desktop", "device_platform":"platform", "endpoint_id":"ep",
        "physical_expires_at":300
    });
    let mut now = original.clone();
    now["credential_id"] = json!("successor");
    now["physical_expires_at"] = json!(400);
    let proof = || Ok(("successor".to_owned(), 400));
    assert_eq!(
        captured_deadline(&original, original.clone(), 0, || unreachable!()).unwrap(),
        300
    );
    assert_eq!(
        captured_deadline(&original, now.clone(), 1, proof).unwrap(),
        300
    );
    assert!(captured_deadline(&original, now.clone(), 0, || unreachable!()).is_err());
    assert!(captured_deadline(&original, now.clone(), 1, || Err(Error::forbidden())).is_err());
    for key in now.as_object().unwrap().keys() {
        let mut changed = now.clone();
        changed[key] = json!("other");
        assert!(
            captured_deadline(&original, changed, 1, proof).is_err(),
            "{key}"
        );
    }
    now["physical_expires_at"] = json!(200);
    assert_eq!(
        captured_deadline(&original, now, 1, || Ok(("successor".to_owned(), 200))).unwrap(),
        200
    );
}
