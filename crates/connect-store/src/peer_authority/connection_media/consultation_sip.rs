//! Typed original public and private SIP incarnations. Metadata snapshots never
//! grant IO, public readiness, or a substitute native signing identity.
use super::*;
use crate::transitions::private_execution::sip::{captured, Captured};
use crate::{InitialTelephoneMediaOrigin, InitialTelephoneMediaRead};
use std::collections::{BTreeMap, BTreeSet};

mod completion;
mod origins;
pub(super) mod private;
mod revisions;
pub use origins::{SipAudienceOrigin, SipAudienceRead};
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "source_kind", rename_all = "kebab-case", deny_unknown_fields)]
#[allow(dead_code)] // Historical metadata grants no private slot.
pub(crate) enum SipSnapshot {
    InitialSip {
        record_id: String,
        connection_id: String,
        runtime_connection_id: String,
        sip_call_id: String,
        generation: u64,
        participant_id: String,
        membership_epoch: u64,
        identity_id: String,
        endpoint_id: String,
        endpoint_revision: u64,
        device_id: String,
        route_credential_id: String,
        route_owner_id: String,
        physical_expires_at: i64,
        endpoint_credential_id: String,
    },
    PrivateInitialSip {
        consultation_record_id: String,
        record_id: String,
        connection_id: String,
        runtime_connection_id: String,
        sip_call_id: String,
        generation: u64,
        participant_id: String,
        membership_epoch: u64,
        identity_id: String,
        endpoint_id: String,
        endpoint_revision: u64,
        device_id: String,
        route_credential_id: String,
        route_owner_id: String,
        physical_expires_at: i64,
        endpoint_credential_id: String,
    },
    EstablishedSip {
        record_id: String,
        connection_id: String,
        runtime_connection_id: String,
        sip_call_id: String,
        generation: u64,
        participant_id: String,
        membership_epoch: u64,
        identity_id: String,
        endpoint_id: String,
        endpoint_revision: u64,
        device_id: String,
        route_credential_id: String,
        route_owner_id: String,
        physical_expires_at: i64,
    },
    /// A line that the running Session moved a call to. It is on no row, so
    /// after a restart nothing is found under it.
    InstalledSip {
        record_id: String,
        session_id: String,
        connection_id: String,
        runtime_connection_id: String,
        sip_call_id: String,
        generation: u64,
        participant_id: String,
        membership_epoch: u64,
        identity_id: String,
        endpoint_id: String,
        endpoint_revision: u64,
        device_id: String,
        route_credential_id: String,
        route_owner_id: String,
        physical_expires_at: i64,
    },
}
/// The line of a completed move is bound to the person it moved beside. It can
/// wait for them, but nobody else can take them over yet.
pub(crate) fn moved_telephone_stays() -> Error {
    Error::new(
        "telephone-audience-unsupported",
        "A call that moved to a phone can't be handed to somebody else yet",
    )
}
/// Whether a recorded slot describes a phone call and not a device.
pub(crate) fn is_phone(slot: &serde_json::Value) -> bool {
    matches!(
        slot["source_kind"].as_str(),
        Some("initial-sip" | "private-initial-sip" | "established-sip" | "installed-sip")
    )
}
impl SipSnapshot {
    pub(crate) fn connection_id(&self) -> &str {
        match self {
            Self::InitialSip { connection_id, .. }
            | Self::PrivateInitialSip { connection_id, .. }
            | Self::EstablishedSip { connection_id, .. }
            | Self::InstalledSip { connection_id, .. } => connection_id,
        }
    }
    /// The same call on the same line, as the live Session has it now. `None`
    /// for every other kind of phone.
    fn installed_live(&self, c: &Connection) -> Result<Option<bool>> {
        let Self::InstalledSip {
            record_id,
            session_id,
            connection_id,
            runtime_connection_id,
            sip_call_id,
            generation,
            ..
        } = self
        else {
            return Ok(None);
        };
        let line = crate::transitions::waiting_telephone::on_call(c, session_id, connection_id)?;
        Ok(Some(line.is_some_and(|line| {
            let f = line.facts();
            f.record_id == *record_id
                && f.runtime_connection_id == *runtime_connection_id
                && f.sip_call_id == *sip_call_id
                && f.generation == *generation
        })))
    }
}
impl Store {
    /// Historical source discrimination: a public receipt and a private receipt
    /// cannot describe the same call, even after revocation or physical cleanup.
    pub(crate) fn initial_sip_snapshot_kind_matches(
        c: &Connection,
        binding: &serde_json::Value,
    ) -> Result<bool> {
        let snapshot: SipSnapshot =
            serde_json::from_value(binding.clone()).map_err(|_| Error::storage())?;
        if matches!(snapshot, SipSnapshot::InstalledSip { .. }) {
            return Ok(false);
        }
        if !matches!(snapshot, SipSnapshot::EstablishedSip { .. }) {
            if let Some(call) = captured(c, binding, None, None)? {
                return Ok(call != Captured::Mismatch);
            }
        }
        let text = |key: &str| binding[key].as_str().ok_or_else(Error::storage);
        match snapshot {
            SipSnapshot::InitialSip { .. } => c.query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_operations n JOIN issued_initial_telephone_answers a ON a.operation_record_id=n.operation_record_id WHERE n.operation_record_id=?1 AND n.parent_kind='invitation' AND a.accepted=1 AND a.acceptance_kind='public-session')",
                [text("record_id")?], |r|r.get(0),
            ).map_err(|_| Error::storage()),
            SipSnapshot::PrivateInitialSip { consultation_record_id, .. } => c.query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_operations n
                 JOIN private_execution_operations child ON child.record_id=n.operation_record_id
                 JOIN issued_initial_telephone_answers a ON a.operation_record_id=n.operation_record_id
                 JOIN issued_initial_telephone_private_acceptances own ON own.operation_record_id=n.operation_record_id
                 JOIN issued_sip_consultation_reservations reserved ON reserved.operation_record_id=n.parent_record_id AND reserved.connection_id=child.connection_id
                 WHERE n.operation_record_id=?1 AND n.parent_kind='consultation' AND n.parent_record_id=?2
                 AND child.connection_id=?3 AND n.runtime_connection_id=?4 AND n.sip_call_id=?5
                 AND a.accepted=1 AND a.acceptance_kind='private-connection' AND a.acceptance_record_id=n.operation_record_id
                 AND own.consultation_record_id=?2 AND own.endpoint_id=?6 AND own.endpoint_revision=?7
                 AND own.participant_id=?8 AND own.membership_epoch=?9 AND own.endpoint_credential_id=?10
                 AND json_extract(n.source_json,'$.target.identity_id')=?11 AND json_extract(n.source_json,'$.device_id')=?12
                 AND json_extract(n.policy_json,'$.route_credential_id')=?13 AND json_extract(n.source_json,'$.route_owner_id')=?14
                 AND json_extract(a.connected_json,'$.private_audio')=1
                 AND json_extract(a.connected_json,'$.private_consultation_record_id')=?2
                 AND json_extract(a.connected_json,'$.connection_id')=?3
                 AND json_extract(a.connected_json,'$.runtime_connection_id')=?4
                 AND json_extract(a.connected_json,'$.call_id')=?5)",
                params![text("record_id")?, consultation_record_id, text("connection_id")?, text("runtime_connection_id")?, text("sip_call_id")?, text("endpoint_id")?, binding["endpoint_revision"].as_u64().ok_or_else(Error::storage)?, text("participant_id")?, binding["membership_epoch"].as_u64().ok_or_else(Error::storage)?, text("endpoint_credential_id")?, text("identity_id")?, text("device_id")?, text("route_credential_id")?, text("route_owner_id")?],
                |r|r.get(0),
            ).map_err(|_| Error::storage()),
            SipSnapshot::EstablishedSip { .. } | SipSnapshot::InstalledSip { .. } => Ok(false),
        }
    }
    /// Historical absence only, bound to the captured physical call and original
    /// member epoch. This supplies no current media or command authority.
    pub(crate) fn recorded_sip_departure(
        c: &Connection,
        binding: &serde_json::Value,
        runtime: &str,
    ) -> Result<bool> {
        let snapshot: SipSnapshot =
            serde_json::from_value(binding.clone()).map_err(|_| Error::storage())?;
        if let Some(live) = snapshot.installed_live(c)? {
            // The Session keeps a completed move's line until it has ended.
            return Ok(!live);
        }
        if !matches!(snapshot, SipSnapshot::EstablishedSip { .. }) {
            if let Some(call) = captured(c, binding, Some(runtime), None)? {
                return Ok(call == Captured::Retired);
            }
        }
        let text = |key: &str| binding[key].as_str().ok_or_else(Error::storage);
        let generation = binding["generation"].as_u64().ok_or_else(Error::storage)?;
        let epoch = binding["membership_epoch"]
            .as_u64()
            .ok_or_else(Error::storage)?;
        let exact: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1 AND participant_id=?2 AND membership_epoch=?3 AND identity_id=?4 AND endpoint_id=?5 AND (observed_runtime_id=?6 OR observed_runtime_id IS NULL) AND generation>=?7 AND state IN ('retired','failed'))",params![snapshot.connection_id(),text("participant_id")?,epoch,text("identity_id")?,text("endpoint_id")?,runtime,generation],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Ok(false);
        }
        match snapshot {
            SipSnapshot::InitialSip { .. } | SipSnapshot::PrivateInitialSip { .. } => {
                if generation != 1 || !Self::initial_sip_snapshot_kind_matches(c, binding)? {
                    return Ok(false);
                }
                c.query_row("SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_operations n JOIN private_execution_operations o ON o.record_id=n.operation_record_id JOIN issued_initial_telephone_answers a ON a.operation_record_id=n.operation_record_id WHERE n.operation_record_id=?1 AND o.connection_id=?2 AND n.attempt_runtime=?3 AND n.runtime_connection_id=?4 AND n.sip_call_id=?5 AND n.signaling_started=1 AND a.accepted=1 AND a.connected_at IS NOT NULL AND a.retired_at IS NOT NULL)",params![text("record_id")?,text("connection_id")?,runtime,text("runtime_connection_id")?,text("sip_call_id")?],|r|r.get(0)).map_err(|_|Error::storage())
            }
            SipSnapshot::EstablishedSip { .. } => {
                if generation < 2 {
                    return Ok(false);
                }
                c.query_row("SELECT EXISTS(SELECT 1 FROM telephone_connection_lifetimes l JOIN telephone_replacement_commits t ON t.operation_record_id=l.operation_record_id AND t.runtime_epoch=l.runtime_epoch JOIN native_replacements n ON n.operation_record_id=l.operation_record_id JOIN private_execution_operations o ON o.record_id=l.operation_record_id AND o.state='completed' JOIN current_native_effects e ON e.id=t.effect_id AND e.state='confirmed' WHERE l.operation_record_id=?1 AND l.connection_id=?2 AND l.runtime_epoch=?3 AND l.generation=?4 AND l.retired=1 AND n.candidate_runtime_id=?5 AND json_extract(t.descriptor_json,'$.media.call_id')=?6)",params![text("record_id")?,text("connection_id")?,runtime,generation,text("runtime_connection_id")?,text("sip_call_id")?],|r|r.get(0)).map_err(|_|Error::storage())
            }
            SipSnapshot::InstalledSip { .. } => Err(Error::storage()),
        }
    }
    /// Resolve only a previously observed metadata origin in this runtime,
    /// then check the complete captured shape against fresh current facts.
    /// The bounded readiness registry owns no reader; it cannot authorize IO.
    pub(crate) fn sip_audience_snapshot_facts(
        &self,
        c: &Connection,
        binding: &serde_json::Value,
        conversation: &str,
        session: &str,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        self.sip_audience_snapshot_facts_for(
            c,
            binding,
            conversation,
            session,
            crate::connection_control::private_consultation::Purpose::Media,
        )
    }
    pub(crate) fn sip_audience_snapshot_facts_for(
        &self,
        c: &Connection,
        binding: &serde_json::Value,
        conversation: &str,
        session: &str,
        purpose: crate::connection_control::private_consultation::Purpose,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        let snapshot: SipSnapshot =
            serde_json::from_value(binding.clone()).map_err(|_| Error::storage())?;
        crate::authority_facts::used_process_state();
        let origin = if matches!(snapshot, SipSnapshot::InstalledSip { .. }) {
            crate::transitions::waiting_telephone::on_call(c, session, snapshot.connection_id())?
                .map(SipAudienceOrigin::Installed)
                .ok_or_else(Error::forbidden)?
        } else if matches!(snapshot, SipSnapshot::PrivateInitialSip { .. }) {
            let cached = self
                .private_initial_telephone_origins
                .lock()
                .map_err(|_| Error::storage())?
                .get(snapshot.connection_id())
                .cloned()
                .ok_or_else(Error::forbidden)?;
            SipAudienceOrigin::Initial(cached)
        } else {
            let cached = self
                .session_ready_origins
                .lock()
                .map_err(|_| Error::storage())?
                .get(snapshot.connection_id())
                .cloned()
                .ok_or_else(Error::forbidden)?;
            match cached {
                crate::session_lifecycle::ReadyOrigin::InitialTelephone(o) => {
                    SipAudienceOrigin::Initial(o)
                }
                crate::session_lifecycle::ReadyOrigin::Telephone(o) => {
                    SipAudienceOrigin::Established(o)
                }
            }
        };
        if origin.conversation_id() != conversation || origin.session_id() != session {
            return Err(Error::forbidden());
        }
        let (scopes, current, expiry) = origin.facts_for(self, c, purpose)?;
        if current != *binding {
            return Err(Error::forbidden());
        }
        Ok((scopes, expiry))
    }
    pub(crate) fn sip_audience_facts(
        &self,
        c: &Connection,
        conversation: &str,
        session: &str,
        sources: &[SipAudienceOrigin],
        native_ids: impl IntoIterator<Item = String>,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        self.sip_audience_facts_with_closure(
            c,
            conversation,
            session,
            sources,
            native_ids,
            None,
            false,
        )
    }
    /// `leaving`: a call that Core no longer connects may be missing from
    /// `sources` although its end isn't recorded yet.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn sip_audience_facts_with_closure(
        &self,
        c: &Connection,
        conversation: &str,
        session: &str,
        sources: &[SipAudienceOrigin],
        native_ids: impl IntoIterator<Item = String>,
        candidate: Option<&str>,
        leaving: bool,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        let store = self;
        let mut ids = native_ids.into_iter().collect::<BTreeSet<_>>();
        let mut actual = BTreeSet::new();
        let mut scopes = Vec::new();
        let mut expiry = crate::now() + 5;
        if sources.len() > store.limits.connections {
            return Err(Error::forbidden());
        }
        for source in sources {
            if source.conversation_id() != conversation
                || source.session_id() != session
                || !ids.insert(source.connection_id().into())
                || !actual.insert(source.runtime_connection_id().to_owned())
            {
                return Err(Error::forbidden());
            }
            let (needed, _, until) = match candidate {
                Some(candidate) => source.return_facts(store, c, candidate)?,
                None => source.facts(store, c)?,
            };
            scopes.extend(needed);
            expiry = expiry.min(until);
        }
        self.require_sip_roster(c, conversation, session, &actual, leaving)?;
        Ok((scopes, expiry))
    }

    /// Every phone of the Session is named, and nothing else is. `leaving`: a
    /// call that Core no longer connects may be missing.
    pub(super) fn require_sip_roster(
        &self,
        c: &Connection,
        conversation: &str,
        session: &str,
        actual: &BTreeSet<String>,
        leaving: bool,
    ) -> Result<()> {
        let mut expected = match crate::transitions::private_execution::sip::installed_roster(
            c,
            conversation,
            session,
            self.runtime_epoch(),
        )? {
            Some(ports) => ports,
            None => historical_roster(c, conversation, session, self.runtime_epoch())?,
        };
        expected.extend(crate::transitions::waiting_telephone::roster(
            c,
            conversation,
            session,
        )?);
        if *actual != expected && !(leaving && actual.is_subset(&expected)) {
            return Err(Error::new(
                "authority-unavailable",
                "SIP audience source set changed",
            ));
        }
        Ok(())
    }
}

fn historical_roster(
    c: &Connection,
    conversation: &str,
    session: &str,
    runtime: &str,
) -> Result<BTreeSet<String>> {
    let mut q=c.prepare("SELECT p.runtime_connection_id FROM issued_initial_telephone_operations p JOIN issued_initial_telephone_answers a ON a.operation_record_id=p.operation_record_id JOIN private_execution_operations o ON o.record_id=p.operation_record_id JOIN current_native_connections v ON v.id=o.connection_id WHERE o.conversation_id=?1 AND o.session_id=?2 AND p.attempt_runtime=?3 AND v.observed_runtime_id=?3 AND v.generation=1 AND v.state IN ('ready','active') AND a.accepted=1 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL").map_err(|_|Error::storage())?;
    let mut expected = q
        .query_map(params![conversation, session, runtime], |r| {
            r.get::<_, String>(0)
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<BTreeSet<_>>>()
        .map_err(|_| Error::storage())?;
    let mut q=c.prepare("SELECT n.candidate_runtime_id FROM telephone_connection_lifetimes l JOIN native_replacements n ON n.operation_record_id=l.operation_record_id JOIN private_execution_operations o ON o.record_id=l.operation_record_id JOIN current_native_connections v ON v.id=l.connection_id WHERE o.conversation_id=?1 AND o.session_id=?2 AND l.runtime_epoch=?3 AND v.observed_runtime_id=?3 AND v.generation=l.generation AND v.state IN ('ready','active') AND l.retired=0 AND o.state='completed'").map_err(|_|Error::storage())?;
    let established = q
        .query_map(params![conversation, session, runtime], |r| {
            r.get::<_, String>(0)
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<BTreeSet<_>>>()
        .map_err(|_| Error::storage())?;
    expected.extend(established);
    Ok(expected)
}

pub(super) fn return_reads(
    store: &Store,
    c: &Connection,
    sources: &[SipAudienceOrigin],
    origin: &crate::NativeConsultationReturnOrigin,
    held: Arc<AuthorityGuardSet>,
    until: i64,
) -> Result<BTreeMap<String, Arc<SipAudienceRead>>> {
    sources
        .iter()
        .map(|s| {
            let read = match s {
                SipAudienceOrigin::Initial(o)
                    if o.source().is_private_candidate()
                        && o.source().parent.record_id() == origin.consultation_record_id() =>
                {
                    SipAudienceRead::Initial(Arc::new(store.initial_telephone_return_in(
                        c,
                        o.clone(),
                        origin,
                        held.clone(),
                        until,
                    )?))
                }
                _ => s.read(store, c, held.clone(), until)?,
            };
            Ok((s.connection_id().into(), Arc::new(read)))
        })
        .collect()
}
/// Freshly selected private candidates use their original consultation's
/// complete interval. Unselected private origins get no public-reader fallback.
pub(super) fn consultation_reads(
    store: &Store,
    c: &Connection,
    sources: &[SipAudienceOrigin],
    origin: &crate::NativeConsultationOrigin,
    private: &[ConsultationMediaOrigin],
    held: Arc<AuthorityGuardSet>,
    until: i64,
) -> Result<BTreeMap<String, Arc<SipAudienceRead>>> {
    sources
        .iter()
        .map(|s| {
            let read = match s {
                SipAudienceOrigin::Initial(o)
                    if o.source().is_private_candidate()
                        && private
                            .iter()
                            .any(|p| p.connection_id() == o.connection_id()) =>
                {
                    SipAudienceRead::Initial(Arc::new(store.initial_telephone_consultation_in(
                        c,
                        o.clone(),
                        origin,
                        held.clone(),
                        until,
                    )?))
                }
                _ => s.read(store, c, held.clone(), until)?,
            };
            Ok((s.connection_id().into(), Arc::new(read)))
        })
        .collect()
}
/// Return grants restore only the original primary's public programmes. Other
/// private pairs keep their own physical floors and current registered context.
pub(super) fn return_edges(
    store: &Store,
    c: &Connection,
    natives: &[Arc<NativeMediaOrigin>],
    phones: &BTreeMap<String, Arc<SipAudienceRead>>,
    targets: &mut BTreeMap<(String, Option<String>), Arc<NativeMediaRead>>,
    primary: &str,
    candidate: &str,
) -> Result<BTreeSet<(String, String)>> {
    let mut send = BTreeSet::new();
    for native in natives {
        let target = targets
            .get(&(native.connection_id().into(), None))
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let view = target.target();
        if native.connection_id() == candidate
            || view.handoff_preparation
            || view.publication_suspended
        {
            continue;
        }
        let actor = store.native_media_route_actor(c, native)?;
        for (id, phone) in phones {
            if id == candidate {
                continue;
            }
            if !phone.current()
                || !target.current()
                || !private::return_pair(
                    store,
                    c,
                    native,
                    view.private_consultation.as_deref(),
                    id,
                    primary,
                )?
                || !actor.permits_recipient(&phone.member().identity_id)
                || !phone.permits_recipient(&view.session.actor.identity_id)
            {
                continue;
            }
            if target.permits_subscriptions() {
                targets.insert(
                    (native.connection_id().into(), Some(id.clone())),
                    target.clone(),
                );
            }
            if phone.may_receive() {
                send.insert((id.clone(), native.connection_id().into()));
            }
        }
    }
    Ok(send)
}
pub(super) fn snapshot(
    store: &Store,
    c: &Connection,
    sources: &[SipAudienceOrigin],
) -> Result<Vec<serde_json::Value>> {
    let mut sorted = sources.iter().collect::<Vec<_>>();
    sorted.sort_by_key(|s| s.connection_id());
    sorted
        .into_iter()
        .map(|s| s.facts(store, c).map(|(_, v, _)| v))
        .collect()
}
pub(super) fn return_snapshot(
    store: &Store,
    c: &Connection,
    sources: &[SipAudienceOrigin],
    candidate: &str,
) -> Result<Vec<serde_json::Value>> {
    let mut sorted = sources.iter().collect::<Vec<_>>();
    sorted.sort_by_key(|s| s.connection_id());
    sorted
        .into_iter()
        .map(|s| s.return_facts(store, c, candidate).map(|(_, v, _)| v))
        .collect()
}
pub(super) fn validate_revisions(
    c: &Connection,
    sources: &[SipAudienceOrigin],
    plan: &serde_json::Value,
) -> Result<()> {
    for source in sources {
        let current = receiver_revision(c, source)?;
        if plan["expected_receiver_revisions"][source.runtime_connection_id()].as_u64()
            != Some(current)
        {
            return Err(Error::new("conflict", "SIP audience revision changed"));
        }
    }
    Ok(())
}

/// The audience revision that this phone has now, as its owner recorded it.
pub(super) fn receiver_revision(c: &Connection, source: &SipAudienceOrigin) -> Result<u64> {
    let recorded = match source {
        SipAudienceOrigin::Initial(phone) => {
            crate::transitions::private_execution::sip::receiver_revision(c, phone)?
        }
        SipAudienceOrigin::Established(_) => None,
        // No row describes the line. Its Session knows the revision.
        SipAudienceOrigin::Installed(line) => {
            let named = line.facts();
            let now = crate::transitions::waiting_telephone::on_call(
                c,
                &named.session_id,
                &named.connection_id,
            )?
            .ok_or_else(Error::forbidden)?;
            let now = now.facts();
            if now.runtime_connection_id != named.runtime_connection_id
                || now.generation != named.generation
            {
                return Err(Error::forbidden());
            }
            Some(now.receiver_revision)
        }
    };
    if let Some(revision) = recorded {
        return Ok(revision);
    }
    crate::authority_facts::one(
        c,
        "SELECT connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision')) FROM current_native_connections WHERE id=?1 AND generation=?2",
        params![source.connection_id(), source.generation()],
        |r| r.get(0),
    )
}
