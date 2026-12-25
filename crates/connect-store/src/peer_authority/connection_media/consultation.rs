//! Fresh complete private-route planning views. These do not reserve an engine attempt.
use super::consultation_sip;
use super::*;
use crate::{NativeConsultationOrigin, SipAudienceOrigin, SipAudienceRead};
use std::collections::{BTreeMap, BTreeSet};

type ReadKey = (String, Option<String>);
type Views = BTreeMap<
    ReadKey,
    (
        PeerConnectionProjection,
        Option<PeerConnectionProjection>,
        bool,
    ),
>;
/// One bounded current planning interval. This is not a native execution lease;
/// the coordinator must durably reserve its exact attempt before any Core call.
pub struct NativeConsultationRead {
    origin: NativeConsultationOrigin,
    reads: BTreeMap<ReadKey, Arc<NativeMediaRead>>,
    pub(super) private_audio: std::sync::OnceLock<super::established::PreparedPrivateAudio>,
    sip_reads: BTreeMap<String, Arc<SipAudienceRead>>,
    sip_receive: BTreeSet<(String, String)>,
    sip_send: BTreeSet<(String, String)>,
    expires_at: i64,
    selection: NativeConsultationSelection,
}
/// Immutable selected origins, never an owned reader or execution permission.
#[derive(Clone)]
pub struct NativeConsultationSelection {
    pub(crate) origin: NativeConsultationOrigin,
    remote: ConsultationMediaOrigin,
    remote_snapshot: serde_json::Value,
    private: Vec<ConsultationMediaOrigin>,
    private_snapshots: Vec<serde_json::Value>,
    outside: Vec<Arc<NativeMediaOrigin>>,
    outside_sip: Vec<SipAudienceOrigin>,
    outside_sip_snapshots: Vec<serde_json::Value>,
    predecessor: Option<ConsultationPredecessor>,
}
fn phase_error(name: &str, mut error: Error) -> Error {
    error.message = format!("Consultation {name}: {}", error.message);
    error
}
impl NativeConsultationSelection {
    pub(crate) fn scopes(
        &self,
        store: &Store,
        c: &Connection,
        write: bool,
    ) -> Result<Vec<AuthorityScope>> {
        let (_, mut scopes, _, predecessor) = selected_views(
            store,
            c,
            &self.origin,
            &self.remote,
            &self.private,
            &self.outside,
            &self.outside_sip,
        )?;
        self.require_same_predecessor(predecessor.as_ref())?;
        if write {
            let (actor, _) = self.origin.require(store, c)?;
            scopes.extend([
                AuthorityScope::identity(&actor.identity_id, AuthorityMode::Write)?,
                AuthorityScope::conversation(
                    &self.origin.request.conversation_id,
                    AuthorityMode::Write,
                )?,
            ]);
        }
        AuthorityScope::merged(&scopes)
    }
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        let describe = |s: &NativeMediaOrigin| super::returns::describe(s);
        {
            let mut outside = self.outside.iter().collect::<Vec<_>>();
            outside.sort_by_key(|s| s.connection_id());
            let mut value = serde_json::json!({"remote":self.remote_snapshot,"private":self.private_snapshots,"outside":outside.into_iter().map(|s|describe(s)).collect::<Vec<_>>()});
            if let Some(prior) = &self.predecessor {
                value["predecessor_handoff_record"] = serde_json::json!(prior.record);
            }
            if !self.outside_sip_snapshots.is_empty() {
                value["outside_sip"] = serde_json::json!(self.outside_sip_snapshots);
            }
            value
        }
    }
    pub(crate) fn validate_plan(&self, plan: &serde_json::Value) -> Result<()> {
        let invalid = || Error::new("invalid-request", "Invalid native consultation plan");
        if plan["operation_id"] != self.origin.record
            || !plan["audience_revision"]
                .as_u64()
                .is_some_and(|r| r < 9_007_199_254_740_991)
        {
            return Err(invalid());
        }
        let expected = self
            .private
            .iter()
            .map(|s| s.runtime_connection_id())
            .collect::<BTreeSet<_>>();
        let ids = plan["private_connections"].as_array().ok_or_else(invalid)?;
        let selected = ids
            .iter()
            .map(|v| v.as_str().ok_or_else(invalid))
            .collect::<Result<BTreeSet<_>>>()?;
        if selected != expected || selected.len() != ids.len() {
            return Err(invalid());
        }
        let activated = plan["activate_muted"].as_str().ok_or_else(invalid)?;
        if !expected.contains(activated)
            || self
                .origin
                .request
                .connection_id
                .as_ref()
                .is_some_and(|id| {
                    self.private
                        .iter()
                        .any(|p| p.connection_id() == id && p.runtime_connection_id() == activated)
                })
        {
            return Err(invalid());
        }
        let receivers = plan["receivers"].as_object().ok_or_else(invalid)?;
        if receivers.len() != expected.len() + 1
            || !receivers
                .get(self.remote.runtime_connection_id())
                .is_some_and(|r| r.as_array().is_some_and(Vec::is_empty))
        {
            return Err(invalid());
        }
        for id in &expected {
            let sources = receivers
                .get(*id)
                .and_then(|r| r.as_array())
                .ok_or_else(invalid)?;
            let actual = sources
                .iter()
                .map(|v| v.as_str().ok_or_else(invalid))
                .collect::<Result<BTreeSet<_>>>()?;
            if actual.len() != sources.len()
                || actual != expected.iter().copied().filter(|s| s != id).collect()
            {
                return Err(invalid());
            }
        }
        let revisions = plan["expected_receiver_revisions"]
            .as_object()
            .ok_or_else(invalid)?;
        let complete = expected
            .iter()
            .copied()
            .chain(std::iter::once(self.remote.runtime_connection_id()))
            .chain(self.outside.iter().map(|p| p.runtime_connection_id()))
            .chain(self.outside_sip.iter().map(|p| p.runtime_connection_id()))
            .collect::<BTreeSet<_>>();
        if revisions.len() > 512
            || revisions
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>()
                != complete
            || !expected
                .iter()
                .copied()
                .chain(std::iter::once(self.remote.runtime_connection_id()))
                .all(|s| revisions.contains_key(s))
        {
            return Err(invalid());
        }
        for (id, revision) in revisions {
            connect_protocol::transitions::id(id)?;
            if !revision.as_u64().is_some_and(|r| r < 9_007_199_254_740_991) {
                return Err(invalid());
            }
        }
        Ok(())
    }
    pub(crate) fn validate_revisions(
        &self,
        c: &Connection,
        plan: &serde_json::Value,
    ) -> Result<()> {
        for source in self
            .remote
            .native()
            .into_iter()
            .chain(
                self.private
                    .iter()
                    .filter_map(ConsultationMediaOrigin::native),
            )
            .chain(self.outside.iter().map(Arc::as_ref))
        {
            let revision = receiver_revision(c, source)?;
            if plan["expected_receiver_revisions"][source.runtime_connection_id()].as_u64()
                != Some(revision)
            {
                return Err(Error::new(
                    "conflict",
                    "Native consultation receiver revision changed",
                ));
            }
        }
        let sips = self
            .remote
            .sip()
            .cloned()
            .into_iter()
            .chain(
                self.private
                    .iter()
                    .filter_map(ConsultationMediaOrigin::sip)
                    .cloned(),
            )
            .chain(self.outside_sip.iter().cloned())
            .collect::<Vec<_>>();
        consultation_sip::validate_revisions(c, &sips, plan)?;
        Ok(())
    }
    fn require_same_predecessor(&self, current: Option<&ConsultationPredecessor>) -> Result<()> {
        if current.map(|p| &p.record) == self.predecessor.as_ref().map(|p| &p.record) {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
    pub(crate) fn read_with_authority(
        &self,
        store: &Store,
        c: &Connection,
        held: Arc<crate::AuthorityGuardSet>,
    ) -> Result<NativeConsultationRead> {
        let read = store.native_consultation_scene_read_with_authority(
            c,
            &self.origin,
            &self.remote,
            &self.private,
            &self.outside,
            &self.outside_sip,
            held,
        )?;
        self.require_same_predecessor(read.predecessor())?;
        Ok(read)
    }
    pub(crate) fn read(&self, store: &Store) -> Result<NativeConsultationRead> {
        let read = store.try_native_consultation_scene_read(
            &self.origin,
            &self.remote,
            &self.private,
            &self.outside,
            &self.outside_sip,
        )?;
        self.require_same_predecessor(read.predecessor())?;
        Ok(read)
    }
}
impl NativeConsultationRead {
    pub(super) fn predecessor(&self) -> Option<&ConsultationPredecessor> {
        self.selection.predecessor.as_ref()
    }

    /// Original whose published public pair the new private cut must consume.
    pub fn predecessor_handoff_record(&self) -> Option<&str> {
        self.selection
            .predecessor
            .as_ref()
            .and_then(ConsultationPredecessor::standing)
    }

    pub(super) fn private_native_origins(&self) -> impl Iterator<Item = &NativeMediaOrigin> {
        self.selection
            .private
            .iter()
            .filter_map(ConsultationMediaOrigin::native)
    }

    /// The person consulted, unless a telephone carries them.
    pub fn native_candidate(&self) -> Option<&NativeMediaOrigin> {
        let primary = self.selection.origin.request().connection_id.as_deref();
        self.private_native_origins()
            .find(|origin| Some(origin.connection_id()) != primary)
    }

    /// Each private phone beside each signed native member of the same pair.
    pub(super) fn private_sip_pairs(
        &self,
    ) -> impl Iterator<Item = (crate::SipCutPeer, Arc<NativeMediaOrigin>)> + '_ {
        let phones = self
            .selection
            .private
            .iter()
            .filter_map(ConsultationMediaOrigin::sip);
        phones.flat_map(|phone| {
            self.selection
                .private
                .iter()
                .filter_map(move |member| match member {
                    ConsultationMediaOrigin::Native(native) => {
                        Some((phone.cut_peer(), native.clone()))
                    }
                    ConsultationMediaOrigin::Sip(_) => None,
                })
        })
    }

    pub fn is_private_sip(&self, id: &str) -> bool {
        self.selection
            .private
            .iter()
            .filter_map(ConsultationMediaOrigin::sip)
            .any(|s| s.connection_id() == id)
    }
    pub fn sip_receive(
        &self,
        native: &str,
        sip: &str,
    ) -> Option<(&SipAudienceRead, &NativeMediaRead)> {
        if !self.current() || !self.sip_receive.contains(&(native.into(), sip.into())) {
            return None;
        }
        Some((
            self.sip_reads.get(sip)?.as_ref(),
            self.reads.get(&(native.into(), None))?.as_ref(),
        ))
    }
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
    pub fn is_retained_sip(&self, id: &str) -> bool {
        self.selection
            .remote
            .sip()
            .is_some_and(|o| o.connection_id() == id)
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub(crate) fn into_selection(self) -> Result<NativeConsultationSelection> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(self.selection.clone())
    }
    pub(crate) fn limit(&mut self, expires: i64) -> Result<()> {
        self.expires_at = self.expires_at.min(expires);
        for read in self.reads.values_mut() {
            let read = Arc::get_mut(read).ok_or_else(Error::forbidden)?;
            read.expires_at = read.expires_at.min(expires);
        }
        Ok(())
    }
    pub(crate) fn selection(&self) -> &NativeConsultationSelection {
        &self.selection
    }

    pub fn current(&self) -> bool {
        crate::now() < self.expires_at
            && self.reads.values().all(|r| r.current())
            && self.sip_reads.values().all(|r| r.current())
    }
    pub fn sip(&self, connection: &str) -> Option<Arc<SipAudienceRead>> {
        self.sip_reads.get(connection).cloned()
    }
    pub fn origin(&self) -> &NativeConsultationOrigin {
        &self.origin
    }
    pub fn media(&self, target: &str, source: Option<&str>) -> Option<&NativeMediaRead> {
        if source.is_some_and(|id| self.sip_reads.contains_key(id)) {
            return None;
        }
        self.reads
            .get(&(target.into(), source.map(str::to_owned)))
            .map(Arc::as_ref)
    }
}
/// Who a bystander of a consultation or its return is talking to in another
/// private one. A talk that a completed handoff ended is over: its two people
/// are ordinary bystanders, whoever has the call since.
pub(super) fn other_private_partner(
    store: &Store,
    c: &Connection,
    session: &str,
    bystander: &str,
) -> Result<Option<String>> {
    use crate::connection_control::private_consultation::private_partner;
    use crate::runtime_membership::topology::attempts::occupancy::{consumed, Lookup};
    use crate::transitions::private_execution::floor;
    if !floor::mounted(c, bystander)? {
        return private_partner(c, bystander);
    }
    let mut partner = None;
    for claim in floor::restrictions(c, bystander)? {
        match consumed(c, store.runtime_epoch(), session, &claim.record)? {
            Lookup::Mounted(true) => {}
            Lookup::Historical => return private_partner(c, bystander),
            Lookup::Mounted(false) => {
                if partner.replace(claim.partner).is_some() {
                    return Err(Error::forbidden());
                }
            }
        }
    }
    Ok(partner)
}
#[cfg(test)]
impl Store {
    pub(crate) fn other_private_partner_for_test(
        &self,
        bystander: &NativeMediaOrigin,
    ) -> Result<Option<String>> {
        let c = self.connection()?;
        other_private_partner(self, &c, bystander.session_id(), bystander.connection_id())
    }
}
fn selected_views(
    store: &Store,
    c: &Connection,
    origin: &NativeConsultationOrigin,
    remote: &ConsultationMediaOrigin,
    private: &[ConsultationMediaOrigin],
    outside: &[Arc<NativeMediaOrigin>],
    outside_sip: &[SipAudienceOrigin],
) -> Result<(
    Views,
    Vec<AuthorityScope>,
    i64,
    Option<ConsultationPredecessor>,
)> {
    let (actor, mut scopes) = origin
        .require(store, c)
        .map_err(|e| phase_error("origin", e))?;
    let request = &origin.request;
    let connect_protocol::transitions::TransitionIntent::Consult {
        private_participants,
        retained_connid,
        hold_treatment,
    } = &request.intent
    else {
        return Err(Error::forbidden());
    };
    if *hold_treatment != connect_protocol::transitions::HoldTreatment::Silence {
        return Err(Error::new(
            "unsupported-media-profile",
            "Configured consultation hold source is not installed",
        ));
    }
    if private.len() > 16 {
        return Err(Error::new(
            "unsupported-media-profile",
            "Private native audience exceeds the engine profile",
        ));
    }
    let selected = private
        .iter()
        .map(|p| p.participant_id())
        .collect::<BTreeSet<_>>();
    if selected.len() != private.len()
        || selected != private_participants.iter().map(String::as_str).collect()
        || remote.connection_id() != retained_connid
        || selected.contains(remote.participant_id())
        || request
            .connection_id
            .as_ref()
            .is_some_and(|id| !private.iter().any(|p| p.connection_id() == id))
    {
        return Err(Error::forbidden());
    }
    let predecessor = store.consultation_predecessor(
        c,
        &request.session_id,
        request.connection_id.as_deref(),
        retained_connid,
    )?;
    let new_pair = if let Some(prior) = &predecessor {
        // Only a renewed, two-member native consultation can consume a published Session/Observe pair.
        if private.len() != 2
            || private.iter().any(|endpoint| endpoint.native().is_none())
            || remote.native().is_none()
        {
            return Err(Error::forbidden());
        }
        let candidate = private
            .iter()
            .find(|s| !prior.outgoing(s.connection_id()))
            .ok_or_else(Error::forbidden)?;
        Some((prior, candidate.connection_id()))
    } else {
        None
    };
    // Read this exact admission once. Mounted originals have no operation
    // member rows and must not be inferred from other Session appearances.
    let admission =
        crate::runtime_membership::topology::attempts::control::admission(c, origin.record_id())?;
    let original_member = |participant: &str, epoch: u64| -> Result<bool> {
        if let Some(issued) = &admission {
            return Ok(issued
                .members
                .get(participant)
                .is_some_and(|(_, e)| *e == epoch));
        }
        if origin
            .owner
            .upgrade()
            .is_some_and(|o| o.session_writer.get().is_some())
        {
            return Err(Error::forbidden());
        }
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM operation_members WHERE operation_record_id=?1 AND participant_id=?2 AND membership_epoch=?3)",
            params![origin.record, participant, epoch],
            |r| r.get(0),
        ).map_err(|_| Error::storage())
    };
    if !original_member(remote.participant_id(), remote.membership_epoch())? {
        return Err(Error::forbidden());
    }
    // The signed native primary and the private SIP leg share one original
    // consultation admission. Only selected members need to be in that
    // admission. A public sibling still needs its own current route below.
    for phone in private.iter().filter_map(ConsultationMediaOrigin::sip) {
        if !original_member(phone.participant_id(), phone.membership_epoch())? {
            return Err(Error::forbidden());
        }
    }
    let sips = remote
        .sip()
        .cloned()
        .into_iter()
        .chain(
            private
                .iter()
                .filter_map(ConsultationMediaOrigin::sip)
                .cloned(),
        )
        .chain(outside_sip.iter().cloned())
        .collect::<Vec<_>>();
    let (sip_scopes, sip_expiry) = store.sip_audience_facts(
        c,
        &request.conversation_id,
        &request.session_id,
        &sips,
        remote
            .native()
            .into_iter()
            .map(|o| o.connection_id().to_owned())
            .chain(
                private
                    .iter()
                    .filter_map(ConsultationMediaOrigin::native)
                    .chain(outside.iter().map(Arc::as_ref))
                    .map(|s| s.connection_id().to_owned()),
            ),
    )?;
    scopes.extend(sip_scopes);
    let mut result = BTreeMap::new();
    let mut expiry = request
        .expires_at
        .min(actor.expires_at)
        .min(crate::now() + 5)
        .min(sip_expiry);
    for source in outside_sip {
        let (needed, _, until) = source.current_facts(store, c)?;
        scopes.extend(needed);
        expiry = expiry.min(until);
    }
    let mut connections = BTreeSet::new();
    let mut runtime_ids = BTreeSet::new();
    for target in remote
        .native()
        .into_iter()
        .chain(private.iter().filter_map(ConsultationMediaOrigin::native))
        .chain(outside.iter().map(Arc::as_ref))
    {
        if target.conversation_id() != request.conversation_id
            || target.session_id() != request.session_id
            || !connections.insert(target.connection_id())
        {
            return Err(Error::forbidden());
        }
        if !original_member(target.participant_id(), target.membership_epoch())?
            && !outside
                .iter()
                .any(|p| p.connection_id() == target.connection_id())
        {
            return Err(Error::forbidden());
        }
        if !runtime_ids.insert(target.runtime_connection_id().to_owned()) {
            return Err(Error::forbidden());
        }
        let role = if remote.connection_id() == target.connection_id() {
            "native retained view"
        } else if private
            .iter()
            .any(|p| p.connection_id() == target.connection_id())
        {
            "native private view"
        } else {
            "native outside view"
        };
        let (target_view, source_view, needed, until) =
            match new_pair.filter(|(prior, candidate)| {
                prior.outgoing(target.connection_id())
                    || prior.retained(target.connection_id())
                    || target.connection_id() == *candidate
            }) {
                Some((prior, candidate)) => prior.views(
                    store,
                    c,
                    origin.record_id(),
                    candidate,
                    target,
                    None,
                    ReadPurpose::Media,
                    None,
                ),
                None => views(store, c, target, None),
            }
            .map_err(|e| phase_error(role, e))?;
        if target.session_active().is_none()
            && !crate::transitions::consultation_source::ready(
                store,
                c,
                target.connection_id(),
                &target_view.connection.state,
            )?
        {
            return Err(Error::forbidden());
        }
        scopes.extend(needed);
        expiry = expiry.min(until);
        let subscriptions = subscription_permission(c, target)?;
        result.insert(
            (target.connection_id().into(), None),
            (target_view, source_view, subscriptions),
        );
    }
    if sips
        .iter()
        .any(|s| runtime_ids.contains(s.runtime_connection_id()))
    {
        return Err(Error::forbidden());
    }
    let actual = installed_roster(store, c, &request.session_id)?;
    if !actual
        .iter()
        .map(String::as_str)
        .eq(connections.iter().copied())
    {
        return Err(Error::new(
            "authority-unavailable",
            "Native consultation scene selection changed",
        ));
    }
    for target in private.iter().filter_map(ConsultationMediaOrigin::native) {
        for source in private
            .iter()
            .filter_map(ConsultationMediaOrigin::native)
            .filter(|source| source.connection_id() != target.connection_id())
        {
            let (target_view, source_view, needed, until) = match new_pair {
                Some((prior, candidate)) => prior.views(
                    store,
                    c,
                    origin.record_id(),
                    candidate,
                    target,
                    Some(source),
                    ReadPurpose::Media,
                    None,
                ),
                None => views(store, c, target, Some(source)),
            }?;
            if !subscription_permission(c, target)? {
                return Err(Error::forbidden());
            }
            scopes.extend(needed);
            expiry = expiry.min(until);
            result.insert(
                (
                    target.connection_id().into(),
                    Some(source.connection_id().into()),
                ),
                (target_view, source_view, true),
            );
        }
    }
    // The exact new audience plan keeps other private groups' programs. Carry
    // only their already authorized physical partner pairs, under fresh current
    // views; never add a route from either group into the new private pair.
    for target in outside {
        let Some(partner) =
            other_private_partner(store, c, &request.session_id, target.connection_id())?
        else {
            continue;
        };
        if let Some(source) = outside.iter().find(|s| s.connection_id() == partner) {
            let (target_view, source_view, needed, until) = views(store, c, target, Some(source))?;
            if !subscription_permission(c, target)? {
                return Err(Error::forbidden());
            }
            scopes.extend(needed);
            expiry = expiry.min(until);
            result.insert(
                (
                    target.connection_id().into(),
                    Some(source.connection_id().into()),
                ),
                (target_view, source_view, true),
            );
        }
    }
    let (private_scopes, private_expiry) =
        consultation_sip::private::private_facts(store, c, origin, private)
            .map_err(|e| phase_error("private pair", e))?;
    scopes.extend(private_scopes);
    expiry = expiry.min(private_expiry);
    if crate::now() >= expiry {
        return Err(Error::forbidden());
    }
    Ok((
        result,
        AuthorityScope::merged(&scopes)?,
        expiry,
        predecessor,
    ))
}
impl Store {
    /// Resolve the complete selected private set and retained native remote,
    /// acquire their merged readers once, then resolve everything again. There
    /// is no weaker fallback when an origin, original epoch or grant changed.
    pub fn try_native_consultation_read(
        &self,
        origin: &NativeConsultationOrigin,
        remote: &NativeMediaOrigin,
        private: &[Arc<NativeMediaOrigin>],
    ) -> Result<NativeConsultationRead> {
        self.try_native_consultation_scene_read(
            origin,
            &ConsultationMediaOrigin::Native(Arc::new(remote.clone())),
            &private
                .iter()
                .cloned()
                .map(ConsultationMediaOrigin::Native)
                .collect::<Vec<_>>(),
            &[],
            &[],
        )
    }
    /// Outside routes keep their programmes. Their owned current views permit
    /// only the exact private-audience exclusion fence, never private receipt.
    pub fn try_native_consultation_scene_read(
        &self,
        origin: &NativeConsultationOrigin,
        remote: &ConsultationMediaOrigin,
        private: &[ConsultationMediaOrigin],
        outside: &[Arc<NativeMediaOrigin>],
        outside_sip: &[SipAudienceOrigin],
    ) -> Result<NativeConsultationRead> {
        if private.len() + outside.len() + outside_sip.len() + 1 > self.limits.connections {
            return Err(Error::forbidden());
        }
        let scopes = {
            let c = self.try_connection()?;
            selected_views(self, &c, origin, remote, private, outside, outside_sip)
                .map_err(|e| phase_error("scope derivation", e))?
                .1
        };
        let held = self.try_acquire_authority(&scopes)?;
        let c = self.try_connection()?;
        self.native_consultation_scene_read_with_authority(
            &c,
            origin,
            remote,
            private,
            outside,
            outside_sip,
            held,
        )
    }
    // Same exact current views, under an already-held cut Writer. This never
    // reacquires a nested reader or performs transport/codec preparation.
    pub(crate) fn native_consultation_scene_read_with_authority(
        &self,
        c: &Connection,
        origin: &NativeConsultationOrigin,
        remote: &ConsultationMediaOrigin,
        private: &[ConsultationMediaOrigin],
        outside: &[Arc<NativeMediaOrigin>],
        outside_sip: &[SipAudienceOrigin],
        held: Arc<crate::AuthorityGuardSet>,
    ) -> Result<NativeConsultationRead> {
        if private.len() + outside.len() + outside_sip.len() + 1 > self.limits.connections {
            return Err(Error::forbidden());
        }
        let (current, needed, expiry, predecessor) =
            selected_views(self, &c, origin, remote, private, outside, outside_sip)
                .map_err(|e| phase_error("current views", e))?;
        if !self.authority_covers(&held, &needed) {
            return Err(Error::forbidden());
        }
        let owner = self.require_runtime_owner()?;
        let reads = current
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
                        expires_at: expiry,
                        may_subscribe,
                    }),
                )
            })
            .collect();
        let sips = remote
            .sip()
            .cloned()
            .into_iter()
            .chain(
                private
                    .iter()
                    .filter_map(ConsultationMediaOrigin::sip)
                    .cloned(),
            )
            .chain(outside_sip.iter().cloned())
            .collect::<Vec<_>>();
        let sip_reads = consultation_sip::consultation_reads(
            self,
            &c,
            &sips,
            origin,
            private,
            held.clone(),
            expiry,
        )
        .map_err(|e| phase_error("SIP reads", e))?;
        let (sip_receive, sip_send) = consultation_sip::private::edges(
            self,
            &c,
            origin,
            private,
            outside,
            outside_sip,
            &sip_reads,
            &reads,
        )
        .map_err(|e| phase_error("SIP pair edges", e))?;
        let mut private_snapshots = private
            .iter()
            .map(|s| s.snapshot(self, &c))
            .collect::<Result<Vec<_>>>()?;
        private_snapshots.sort_by(|a, b| {
            a["connection_id"]
                .as_str()
                .cmp(&b["connection_id"].as_str())
        });
        let result = NativeConsultationRead {
            origin: origin.clone(),
            reads,
            sip_reads,
            private_audio: Default::default(),
            sip_receive,
            sip_send,
            expires_at: expiry,
            selection: NativeConsultationSelection {
                origin: origin.clone(),
                remote: remote.clone(),
                remote_snapshot: remote.snapshot(self, &c)?,
                private: private.to_vec(),
                private_snapshots,
                outside: outside.to_vec(),
                outside_sip: outside_sip.to_vec(),
                outside_sip_snapshots: consultation_sip::snapshot(self, &c, outside_sip)?,
                predecessor,
            },
        };
        if !result.current() {
            return Err(Error::forbidden());
        }
        Ok(result)
    }
}
