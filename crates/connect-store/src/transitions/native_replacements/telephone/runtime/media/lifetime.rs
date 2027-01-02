//! Established telephone authority is independent of the retired source/operation reader.
use super::commit::{TelephoneConnectionSnapshot, TelephoneReplacementCommitted};
use super::*;
use std::sync::{Arc, Weak};
pub struct TelephoneMediaOrigin {
    pub(super) record: String,
    pub(super) runtime: String,
    pub(super) owner: Weak<crate::InstallationOwnership>,
    pub(super) snapshot: TelephoneConnectionSnapshot,
    pub(super) observation: String,
}
pub struct TelephoneMediaRead {
    origin: Arc<TelephoneMediaOrigin>,
    owner: Arc<crate::InstallationOwnership>,
    _interval: Arc<crate::AuthorityGuardSet>,
    actor: Actor,
    member: connect_protocol::membership::MemberView,
    session: connect_protocol::session_control::SessionView,
    conversation_revision: u64,
    role: String,
    grant: crate::runtime_membership::RoleGrant,
    accepted: serde_json::Value,
    expires: i64,
}
#[derive(Clone, Copy)]
pub(crate) enum ProjectionPurpose {
    Media,
    Signal,
}
pub(crate) struct TelephoneProjection {
    pub(crate) actor: Actor,
    pub(crate) member: connect_protocol::membership::MemberView,
    pub(crate) session: connect_protocol::session_control::SessionView,
    conversation_revision: u64,
    pub(crate) role: String,
    pub(crate) grant: crate::runtime_membership::RoleGrant,
    accepted: serde_json::Value,
    pub(crate) expires: i64,
}
/// Whose telephone this is and through which account it is reached. These
/// names select current rows; they grant nothing on their own.
pub(crate) struct TelephoneRoute<'a> {
    pub(crate) conversation_id: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) participant_id: &'a str,
    pub(crate) membership_epoch: u64,
    pub(crate) identity_id: &'a str,
    pub(crate) endpoint_id: &'a str,
    pub(crate) device_id: &'a str,
    pub(crate) endpoint_address: &'a str,
    pub(crate) route_reference: &'a str,
    pub(crate) route_owner_id: &'a str,
    pub(crate) route_credential_id: &'a str,
    /// Needed only to read media. A signal has none.
    pub(crate) codec: Option<&'a str>,
}
impl TelephoneConnectionSnapshot {
    pub(super) fn route(&self) -> TelephoneRoute<'_> {
        TelephoneRoute {
            conversation_id: &self.conversation_id,
            session_id: &self.session_id,
            participant_id: &self.participant_id,
            membership_epoch: self.membership_epoch,
            identity_id: &self.identity_id,
            endpoint_id: &self.endpoint_id,
            device_id: &self.device_id,
            endpoint_address: &self.endpoint_address,
            route_reference: &self.route_reference,
            route_owner_id: &self.route_owner_id,
            route_credential_id: &self.route_credential_id,
            codec: Some(&self.media.codec),
        }
    }
}
pub trait TelephoneConnectionRuntimeObservation {
    fn observe_absent(&self, runtime_connection_id: &str, generation: u64) -> Result<()>;
    /// The SIP status with which the far end refused the dial, when that reply
    /// was received. None when the dial only ended on this side. Our own end
    /// of a dial is no proof of what the phone did.
    fn refused(&self) -> Option<u16> {
        None
    }
}
redacted!(TelephoneMediaOrigin, TelephoneMediaRead);
impl TelephoneMediaOrigin {
    pub fn snapshot(&self) -> &TelephoneConnectionSnapshot {
        &self.snapshot
    }
    pub fn record_id(&self) -> &str {
        &self.record
    }
}
impl TelephoneMediaOrigin {
    pub(crate) fn publication_ack_facts(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<(
        crate::authority_writer_boundary::phase_ledger::Key,
        Vec<crate::AuthorityScope>,
        i64,
    )> {
        use crate::authority_writer_boundary::phase_ledger::{Key, Stage};
        let live =
            store.telephone_projection(c, self, crate::now() + 5, ProjectionPurpose::Media)?;
        let row = rows::by_record(c, &self.record)?;
        let mut required = admission::row_scopes(&row)?;
        required.extend(store.telephone_established_scopes(c, self)?);
        required.push(crate::AuthorityScope::record(
            &self.record,
            crate::AuthorityMode::Write,
        )?);
        let key = c.query_row(
            "SELECT t.attempt_id,t.effect_id,p.result_json,n.reservation_id,n.plan_digest
             FROM telephone_route_publications p JOIN telephone_replacement_commits t ON t.operation_record_id=p.operation_record_id
             JOIN native_replacements n ON n.operation_record_id=t.operation_record_id
             JOIN current_native_operations o ON o.record_id=p.operation_record_id
             JOIN native_replacement_steps s ON s.operation_record_id=t.operation_record_id AND s.phase='commit' AND s.attempt_id=t.attempt_id AND s.effect_id=t.effect_id
             JOIN current_native_effects e ON e.id=t.effect_id AND e.operation_record_id=o.record_id
             WHERE o.record_id=?1 AND n.runtime_epoch=?2 AND t.runtime_epoch=?2 AND s.started=1 AND t.observation_json=?3 AND s.observation_json=?3
             AND e.state='confirmed' AND e.provider='native-replacement-commit' AND e.attempt=1 AND e.submission_generation=1
             AND o.command_type='connection.replace' AND o.ledger_version=1 AND o.state IN ('committing','unknown') AND o.result_json IS NULL AND o.tombstoned=0",
            params![self.record, self.runtime, self.observation],
            |r| Ok(Key {record:self.record.clone(),runtime:self.runtime.clone(),phase:"telephone-route-ack",stage:Stage::Confirm,
                attempt:r.get(0)?,effect:r.get(1)?,expected:r.get(2)?,reservation:r.get(3)?,digest:r.get(4)?}),
        ).optional().map_err(|_| Error::storage())?.ok_or_else(Error::forbidden)?;
        Ok((key, crate::AuthorityScope::merged(&required)?, live.expires))
    }
}

impl TelephoneMediaRead {
    pub(crate) fn origin(&self) -> &TelephoneMediaOrigin {
        &self.origin
    }

    pub(crate) fn interval(&self) -> &Arc<crate::AuthorityGuardSet> {
        &self._interval
    }

    pub fn current(&self) -> bool {
        self.owner.current() && crate::now() < self.expires && self.grant.appears()
    }
    pub(crate) fn watch(&self, watch: &mut crate::media_authorization::Watch) {
        self.grant.watch_appearance(watch);
    }
    pub fn snapshot(&self) -> &TelephoneConnectionSnapshot {
        &self.origin.snapshot
    }
    pub fn route_actor(&self) -> &Actor {
        &self.actor
    }
    pub fn member(&self) -> &connect_protocol::membership::MemberView {
        &self.member
    }
    pub fn session(&self) -> &connect_protocol::session_control::SessionView {
        &self.session
    }
    pub fn conversation_revision(&self) -> u64 {
        self.conversation_revision
    }
    pub fn role(&self) -> &str {
        &self.role
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
    pub fn accepted_capabilities(&self) -> &serde_json::Value {
        &self.accepted
    }
}
fn require_origin(c: &Connection, origin: &TelephoneMediaOrigin, live: bool) -> Result<()> {
    let s = &origin.snapshot;
    let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM telephone_connection_lifetimes l JOIN telephone_replacement_commits t ON t.operation_record_id=l.operation_record_id JOIN native_replacements n ON n.operation_record_id=t.operation_record_id JOIN current_native_effects e ON e.id=t.effect_id JOIN current_native_operations o ON o.record_id=t.operation_record_id WHERE l.operation_record_id=?1 AND l.connection_id=?2 AND l.runtime_epoch=?3 AND l.generation=?4 AND t.runtime_epoch=?3 AND n.candidate_runtime_id=?5 AND n.candidate_connection_id=?2 AND n.generation=?4 AND t.observation_json=?6 AND e.state='confirmed' AND (o.state='completed' OR (o.state IN ('committing','unknown') AND EXISTS(SELECT 1 FROM telephone_route_publications p WHERE p.operation_record_id=t.operation_record_id))) AND (?7=0 OR l.retired=0))",params![origin.record,s.connection_id,origin.runtime,s.generation,s.runtime_connection_id,origin.observation,live],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !exact {
        return Err(Error::forbidden());
    }
    Ok(())
}
pub(super) fn scopes(
    c: &Connection,
    s: &TelephoneConnectionSnapshot,
) -> Result<Vec<crate::AuthorityScope>> {
    let mut scopes = crate::authority_admission::conversation_scopes(
        c,
        &s.conversation_id,
        crate::AuthorityMode::Read,
    )?;
    scopes.push(crate::AuthorityScope::identity(
        &s.route_owner_id,
        crate::AuthorityMode::Read,
    )?);
    scopes.push(crate::AuthorityScope::identity(
        &s.identity_id,
        crate::AuthorityMode::Read,
    )?);
    crate::AuthorityScope::merged(&scopes)
}
impl Store {
    pub(crate) fn replacement_sip_established_facts(
        &self,
        c: &Connection,
        origin: &TelephoneMediaOrigin,
        peer: Option<&crate::peer_authority::EstablishedSipPeer>,
    ) -> Result<crate::sip_established::PhoneFacts> {
        use crate::sip_established::PhoneFacts;
        let s = origin.snapshot();
        let p = self.telephone_projection(c, origin, i64::MAX, ProjectionPurpose::Media)?;
        if let Some(peer) = peer {
            let id = &peer.view.session.actor.identity_id;
            if peer.view.session.session.id != s.session_id
                || peer.view.session.session.conversation_id != s.conversation_id
                || !peer.actor.permits_recipient(&s.identity_id)
                || !p.actor.permits_recipient(id)
            {
                return Err(Error::forbidden());
            }
        }
        Ok(PhoneFacts {
            role: p.role,
            grant: p.grant,
            member: p.member,
            expires_at: p.expires,
            may_receive: p.actor.permits("stream.subscribe"),
            keys: PhoneFacts::capture_keys(
                c,
                origin.record_id(),
                &s.connection_id,
                &s.conversation_id,
                &s.session_id,
                &s.participant_id,
                &s.identity_id,
                &s.endpoint_id,
                &s.device_id,
                &s.media.codec,
                &[&p.actor],
            )?,
            scopes: scopes(c, s)?,
        })
    }

    pub(crate) fn telephone_established_scopes(
        &self,
        c: &Connection,
        origin: &TelephoneMediaOrigin,
    ) -> Result<Vec<crate::AuthorityScope>> {
        local_owner(self, &origin.owner, &origin.runtime)?;
        require_origin(c, origin, true)?;
        scopes(c, &origin.snapshot)
    }
    /// Current exact media facts for an unchanged committed SIP outsider.
    /// The configured route is independent of the retired native source.
    pub(crate) fn telephone_audience_facts(
        &self,
        c: &Connection,
        origin: &TelephoneMediaOrigin,
    ) -> Result<(Vec<crate::AuthorityScope>, serde_json::Value, i64)> {
        self.telephone_audience_facts_for(
            c,
            origin,
            crate::connection_control::private_consultation::Purpose::Media,
        )
    }
    pub(crate) fn telephone_audience_facts_for(
        &self,
        c: &Connection,
        origin: &TelephoneMediaOrigin,
        purpose: crate::connection_control::private_consultation::Purpose,
    ) -> Result<(Vec<crate::AuthorityScope>, serde_json::Value, i64)> {
        let needed = self.telephone_established_scopes(c, origin)?;
        let p = self.telephone_projection(
            c,
            origin,
            crate::now() + 5,
            if purpose.media() {
                ProjectionPurpose::Media
            } else {
                ProjectionPurpose::Signal
            },
        )?;
        let s = origin.snapshot();
        let endpoint_revision:u64=c.query_row("SELECT e.revision FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.device_id=?3 AND e.verification_state='verified'",params![s.endpoint_id,s.identity_id,s.device_id],|r|r.get(0)).map_err(|_|Error::forbidden())?;
        let value = serde_json::json!({"source_kind":"established-sip","record_id":origin.record_id(),"connection_id":s.connection_id,"runtime_connection_id":s.runtime_connection_id,"sip_call_id":s.media.call_id,"generation":s.generation,"participant_id":p.member.participant_id,"membership_epoch":p.member.membership_epoch,"identity_id":p.member.identity_id,"endpoint_id":s.endpoint_id,"endpoint_revision":endpoint_revision,"device_id":s.device_id,"route_credential_id":p.actor.credential_id,"route_owner_id":s.route_owner_id,"physical_expires_at":p.actor.expires_at});
        Ok((needed, value, p.expires))
    }
    pub fn try_telephone_media_read(
        &self,
        origin: Arc<TelephoneMediaOrigin>,
    ) -> Result<TelephoneMediaRead> {
        let c = self.try_connection()?;
        let required = scopes(&c, &origin.snapshot)?;
        let held = self.try_acquire_authority(&required)?;
        self.telephone_media_established_in(&c, origin, held, crate::now() + 5)
    }
    pub(crate) fn telephone_media_established_in(
        &self,
        c: &Connection,
        origin: Arc<TelephoneMediaOrigin>,
        held: Arc<crate::AuthorityGuardSet>,
        until: i64,
    ) -> Result<TelephoneMediaRead> {
        if !self.authority_covers(&held, &scopes(c, &origin.snapshot)?) {
            return Err(Error::forbidden());
        }
        let p = self.telephone_projection(c, &origin, until, ProjectionPurpose::Media)?;
        let owner = self.require_runtime_owner()?;
        Ok(TelephoneMediaRead {
            origin,
            owner,
            _interval: held,
            actor: p.actor,
            member: p.member,
            session: p.session,
            conversation_revision: p.conversation_revision,
            role: p.role,
            grant: p.grant,
            accepted: p.accepted,
            expires: p.expires,
        })
    }
    pub(super) fn telephone_projection(
        &self,
        c: &Connection,
        origin: &TelephoneMediaOrigin,
        until: i64,
        purpose: ProjectionPurpose,
    ) -> Result<TelephoneProjection> {
        local_owner(self, &origin.owner, &origin.runtime)?;
        require_origin(c, &origin, true)?;
        let s = &origin.snapshot;
        let installed: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM current_native_connections n
             WHERE n.id=?1 AND n.session_id=?2 AND n.participant_id=?3 AND n.membership_epoch=?4
             AND n.identity_id=?5 AND n.endpoint_id=?6 AND n.generation=?7
             AND n.state IN ('ready','active') AND n.observed_runtime_id=?8
             AND n.readiness_json IS NOT NULL)",
                params![
                    s.connection_id,
                    s.session_id,
                    s.participant_id,
                    s.membership_epoch,
                    s.identity_id,
                    s.endpoint_id,
                    s.generation,
                    origin.runtime
                ],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !installed {
            return Err(Error::forbidden());
        }
        self.telephone_route_projection(c, &s.route(), until, purpose)
    }

    /// Current route and participation rights independent of the route journal.
    /// A caller separately proves exact installed or committed runtime custody.
    pub(crate) fn telephone_route_projection(
        &self,
        c: &Connection,
        s: &TelephoneRoute<'_>,
        until: i64,
        purpose: ProjectionPurpose,
    ) -> Result<TelephoneProjection> {
        let actor = actor_from_connection(c, s.route_credential_id)?;
        actor.require("sip_dial")?;
        if actor.identity_id != s.route_owner_id || !actor.permits_recipient(s.identity_id) {
            return Err(Error::forbidden());
        }
        // Require the live writer before endpoint lookup. With no installation
        // the directory also supports bootstrap reads, never valid for a line.
        let rooms = crate::membership::journal::resident(c)?;
        let endpoint = crate::endpoint_directory::current_in(c, s.endpoint_id)?
            .ok_or_else(Error::forbidden)?;
        rooms.require_open_room(s.conversation_id, &endpoint.tenant)?;
        if endpoint.identity != s.identity_id
            || endpoint.device != s.device_id
            || endpoint.transport != connect_protocol::provisioning::EndpointTransport::Telephone
            || endpoint.address != s.endpoint_address
            || endpoint.secret_ref.as_deref() != Some(s.route_reference)
            || endpoint.route_owner != s.route_owner_id
            || !endpoint.capabilities.iter().any(|v| v == "audio")
        {
            return Err(Error::forbidden());
        }
        let member = crate::audience::member(c, s.identity_id, s.conversation_id, true)?;
        if member.participant_id != s.participant_id
            || member.membership_epoch != s.membership_epoch
            || !crate::audience::visible_to_identity(
                c,
                s.identity_id,
                s.conversation_id,
                connect_protocol::membership::ContentKind::Session,
                s.session_id,
            )?
        {
            return Err(Error::forbidden());
        }
        let session = crate::session_control::view(c, s.conversation_id, s.session_id)?;
        if matches!(
            session.state.as_str(),
            "ended" | "failed" | "cancelled" | "rejected"
        ) || !session.media.iter().any(|v| v == "audio")
        {
            return Err(Error::forbidden());
        }
        let (appearance, grant) = crate::runtime_membership::adapters::granted(
            c,
            s.session_id,
            s.participant_id,
            s.membership_epoch,
        )?;
        if appearance.identity != s.identity_id {
            return Err(Error::forbidden());
        }
        let role = appearance.role;
        let accepted = appearance
            .accepted
            .ok_or_else(Error::forbidden)?
            .as_ref()
            .clone();
        let conversation_revision =
            crate::runtime_membership::adapters::ready(c, s.conversation_id, s.session_id)?
                .conversation_revision;
        let equivalent = |name: &str| {
            let normalize = |s: &str| match s.to_ascii_lowercase().as_str() {
                "pcmu" | "g.711-mu" => "pcmu".to_owned(),
                "pcma" | "g.711-a" => "pcma".to_owned(),
                other => other.to_owned(),
            };
            s.codec
                .is_some_and(|codec| normalize(name) == normalize(codec))
        };
        let contains = |v: &serde_json::Value| {
            v["audio"]
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v.as_str().is_some_and(equivalent)))
        };
        if matches!(purpose, ProjectionPurpose::Media)
            && (!contains(&accepted) || !session.capabilities_offer.as_ref().is_some_and(contains))
        {
            return Err(Error::forbidden());
        }
        let expires = until.min(actor.expires_at);
        if crate::now() >= expires {
            return Err(Error::forbidden());
        }
        Ok(TelephoneProjection {
            actor,
            member,
            session,
            conversation_revision,
            role,
            grant,
            accepted,
            expires,
        })
    }

    pub(crate) fn telephone_session_readiness(
        &self,
        c: &Connection,
        origin: &TelephoneMediaOrigin,
    ) -> Result<crate::session_lifecycle::ReadyConnection> {
        let p = self.telephone_projection(c, origin, i64::MAX, ProjectionPurpose::Media)?;
        let s = &origin.snapshot;
        let observed:i64=c.query_row("SELECT observed_at FROM current_native_connections WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3 AND state IN ('ready','active') AND readiness_json IS NOT NULL",params![s.connection_id,s.generation,self.runtime_epoch()],|r|r.get(0)).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
        Ok(crate::session_lifecycle::ReadyConnection {
            connection: connect_protocol::events::SessionActiveConnection {
                connid: s.connection_id.clone(),
                participant_id: p.member.participant_id,
                transport: "sip-interop".into(),
            },
            epoch: p.member.membership_epoch,
            observed_at_millis: observed * 1000,
            expires_at: p.expires,
            capabilities: serde_json::json!({"audio_codecs":[{"name":match s.media.codec.to_ascii_lowercase().as_str() {"pcmu"=>"g.711-mu","pcma"=>"g.711-a",_=>&s.media.codec},"params":{"sample_rate":s.media.clock_rate_hz,"channels":s.media.channels,"fmtp":s.media.fmtp}}]}),
        })
    }
    #[cfg(test)]
    pub fn project_telephone_replacement_committed(
        &self,
        capture: &TelephoneReplacementCommitted,
    ) -> Result<Arc<TelephoneMediaOrigin>> {
        let origin = self.prepare_telephone_route_publication(capture)?;
        self.complete_telephone_route_publication(&origin)?;
        Ok(origin)
    }

    /// Project exactly the committed engine cut. The operation remains pending until
    /// the runtime installs the established packet grants for the same generation.
    pub fn prepare_telephone_route_publication(
        &self,
        capture: &TelephoneReplacementCommitted,
    ) -> Result<Arc<TelephoneMediaOrigin>> {
        self.prepare_telephone_publication(capture, None)
    }

    /// Project only the exact SIP route already carrying admitted programme.
    pub fn prepare_telephone_programme_publication(
        &self,
        capture: &TelephoneReplacementCommitted,
        programme: &super::TelephoneProgrammePreparation,
    ) -> Result<Arc<TelephoneMediaOrigin>> {
        if !programme.matches_attempt(&capture.attempt) {
            return Err(Error::forbidden());
        }
        // Observe a definitive resolver refusal before claiming the original
        // record. Repeating empty writer intervals can suppress that refusal.
        // The transaction still checks its own fresh exact cut and route lease.
        programme.preflight_journal_route(self)?;
        self.prepare_telephone_publication(capture, Some(programme))
    }

    fn prepare_telephone_publication(
        &self,
        capture: &TelephoneReplacementCommitted,
        programme: Option<&super::TelephoneProgrammePreparation>,
    ) -> Result<Arc<TelephoneMediaOrigin>> {
        use crate::authority_writer_boundary::phase_ledger::{Key, Stage};
        let a = &capture.attempt;
        let p = &a.resources.attempt.origin.submitted.attempt.prepared;
        let s = &a.snapshot;
        local_owner(self, &p.owner, &p.runtime)?;
        let derive = |c: &Connection| {
            if programme.is_some() {
                return super::commit::programme_observation_scopes(c, a);
            }
            let row = rows::by_record(c, &p.record)?;
            let mut scopes = admission::row_scopes(&row)?;
            scopes.extend(crate::authority_admission::conversation_scopes(
                c,
                &s.conversation_id,
                crate::AuthorityMode::Write,
            )?);
            crate::AuthorityScope::merged(&scopes)
        };
        let (held, mut c) = if programme.is_some() {
            self.telephone_state_change_sql(derive)?
        } else {
            let held = self.stable_authority(
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
                || {
                    let c = self.connection()?;
                    derive(&c)
                },
            )?;
            let c = self.connection_with_authority(&held)?;
            (held, c)
        };
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let tx = connect_durable::MovementTransaction::new(tx);
        let row = rows::by_record(&tx, &p.record)?;
        admission::require_row(self, &held, &row)?;
        if !self.authority_covers(&held, &derive(&tx)?) {
            return Err(Error::forbidden());
        }
        let audience =
            crate::provisioning::canonical_json(&serde_json::json!(capture.audience.values))?;
        let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM telephone_replacement_commits t JOIN native_replacement_steps step ON step.operation_record_id=t.operation_record_id AND step.phase='commit' AND step.attempt_id=t.attempt_id AND step.effect_id=t.effect_id JOIN current_native_effects e ON e.id=t.effect_id WHERE t.operation_record_id=?1 AND t.runtime_epoch=?2 AND t.attempt_id=?3 AND t.effect_id=?4 AND t.descriptor_json=?5 AND t.observation_json=?6 AND t.audience_json=?7 AND step.observation_json=?6 AND e.state='confirmed')",params![p.record,p.runtime,a.attempt,a.effect,a.descriptor,capture.observation,audience],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        let origin = Arc::new(TelephoneMediaOrigin {
            record: p.record.clone(),
            runtime: p.runtime.clone(),
            owner: p.owner.clone(),
            snapshot: s.clone(),
            observation: capture.observation.clone(),
        });
        let projected: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM telephone_route_publications WHERE operation_record_id=?1)",
            [&p.record], |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        if row.record.state == OperationState::Completed || projected {
            require_origin(&tx, &origin, false)?;
            return Ok(origin);
        }
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        let observed: serde_json::Value =
            serde_json::from_str(&capture.observation).map_err(|_| Error::storage())?;
        if !crate::conversations::capacity(&tx, 1 + 2 * s.recipients.len() as u64, 0, self)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Telephone lifecycle journal capacity exhausted",
            ));
        }
        let recorded_at = crate::now();
        let base = crate::runtime_membership::adapters::live(&tx, &s.session_id)?
            .session
            .topology_revision;
        let revision = base
            .checked_add(1)
            .filter(|v| *v < 9_007_199_254_740_991)
            .ok_or_else(conflict)?;
        let retained = rows::request(&row)?.intent.retained().to_owned();
        let result = serde_json::json!({"retained_connection_ids":[retained],"admitted_connection_ids":[s.connection_id],"retired_connection_ids":[s.source_connection_id],"conversation_revision":null,"connection_id":s.connection_id,"replaces":s.source_connection_id,"generation":s.generation,"participant_id":s.participant_id,"membership_epoch":s.membership_epoch,"endpoint_id":s.endpoint_id,"device_id":s.device_id,"readiness":observed["readiness"],"session_revision":revision}).to_string();
        let ledger = if let Some(programme) = programme {
            let reader = programme.observe_committed_route()?;
            reader.require_control_current()?;
            let key = Key {
                record: p.record.clone(),
                runtime: p.runtime.clone(),
                phase: "telephone-programme-publication",
                stage: Stage::Confirm,
                attempt: a.attempt.clone(),
                effect: a.effect.clone(),
                expected: capture.observation.clone(),
                reservation: p.reservation.clone(),
                digest: p.hash.clone(),
            };
            Some(
                self.authority_writer_boundary
                    .telephone_programme_publication_ledger(
                        self,
                        &tx,
                        &held,
                        key,
                        s,
                        &result,
                        recorded_at,
                    )?,
            )
        } else {
            None
        };
        self.require_unclaimed_name(&tx, &s.connection_id)?;
        let inserted=tx.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,replaces,state,revision,observed_runtime_id,observed_at,readiness_json) SELECT ?1,?2,?3,?4,?5,tenant_id,?6,?7,id,'ready',1,?8,?9,?10 FROM current_native_connections WHERE id=?11 AND generation BETWEEN ?12 AND ?12+1",params![s.connection_id,s.session_id,s.participant_id,s.membership_epoch,s.identity_id,s.endpoint_id,s.generation,p.runtime,recorded_at,observed["readiness"].to_string(),s.source_connection_id,s.source_generation]).map_err(|_|Error::storage())?;
        if inserted != 1 {
            return Err(conflict());
        }
        tx.execute("INSERT INTO connection_offers(connection_id,runtime_connection_id,operation_id,credential_id,offer_json,created_at) VALUES(?1,?2,?3,?4,?5,?6)",params![s.connection_id,s.runtime_connection_id,row.record.operation_id,s.route_credential_id,serde_json::json!({"transport":"sip","media":s.media}).to_string(),recorded_at]).map_err(|_|Error::storage())?;
        let old_retired: bool = tx
            .query_row(
                "SELECT state='retired' FROM current_native_connections WHERE id=?1",
                [&s.source_connection_id],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        crate::operations::budget::retire_lifetimes(
            &tx,
            "connection_id=?1",
            [&s.source_connection_id],
        )?;
        tx.execute("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE id=?1 AND generation=?2 AND state!='retired'",params![s.source_connection_id,s.source_generation]).map_err(|_|Error::storage())?;
        let pending =
            self.stage_confirmed_topology(&tx, &row.record, &row.owner, base, None, None)?;
        if row.record.state == OperationState::Preparing {
            crate::operations::update_operation(
                &tx,
                crate::operations::Prior::state(OperationState::Preparing),
                "UPDATE operations SET state='committing' WHERE record_id=?1",
                [&p.record],
            )?;
        }
        tx.execute(
            "INSERT INTO telephone_route_publications(operation_record_id,result_json) VALUES(?1,?2)",
            params![p.record, result],
        )
        .map_err(|_| Error::storage())?;
        tx.execute("INSERT INTO telephone_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation) VALUES(?1,?2,?3,?4)",params![p.record,s.connection_id,p.runtime,s.generation]).map_err(|_|Error::storage())?;
        workers::invalidate(&tx, &p.record)?;
        native_handoffs::touch_at(&tx, &p.record, self, recorded_at)?;
        if !old_retired {
            emit(
                &tx,
                &row,
                &s.source_connection_id,
                &s.identity_id,
                &s.recipients,
            )?;
        }
        emit(&tx, &row, &s.connection_id, &s.identity_id, &s.recipients)?;
        let observer = self.session_media()?;
        let mut ready = crate::RuntimeTelephoneFlow::from_ready(
            &s.runtime_connection_id,
            s.generation,
            self.telephone_session_readiness(&tx, &origin)?,
        );
        ready.replaces = Some(s.source_connection_id.clone());
        require_origin(&tx, &origin, false)?;
        drop(ledger);
        pending.commit(tx, || {})?;
        self.remember_session_ready(crate::session_lifecycle::ReadyOrigin::Telephone(
            origin.clone(),
        ))?;
        observer.connected(&s.session_id, ready)?;
        Ok(origin)
    }
    /// Finish the same immutable projection after the original runtime has installed its routes.
    /// A failed SQL write can be retried without redialing or repeating the cut.
    pub fn complete_telephone_route_publication(
        &self,
        origin: &TelephoneMediaOrigin,
    ) -> Result<()> {
        local_owner(self, &origin.owner, &origin.runtime)?;
        let (held, mut c) = self.telephone_state_change_sql(|c| {
            let row = rows::by_record(c, &origin.record)?;
            // Final acknowledgement changes no route eligibility. Reader custody
            // protects its exact authorities without revoking the installed grants.
            let mut scopes = admission::row_scopes(&row)?;
            if row.record.state != OperationState::Completed {
                scopes.extend(self.telephone_established_scopes(c, origin)?);
                scopes.push(crate::AuthorityScope::record(
                    &origin.record,
                    crate::AuthorityMode::Write,
                )?);
            }
            crate::AuthorityScope::merged(&scopes)
        })?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &origin.record)?;
        admission::require_row(self, &held, &row)?;
        if row.record.state == OperationState::Completed {
            return require_origin(&tx, origin, false);
        }
        let recorded_at = crate::now();
        let permit = self.authority_writer_boundary.telephone_route_ack_ledger(
            self,
            &tx,
            &held,
            origin,
            recorded_at,
        )?;
        let changed = crate::operations::update_operation(&tx, crate::operations::Prior::state(row.record.state), "UPDATE operations SET state='completed', result_json=(SELECT result_json FROM telephone_route_publications WHERE operation_record_id=?1),
                 revision=revision+1,updated_at=?2 WHERE record_id=?1 AND state IN ('committing','unknown') AND result_json IS NULL",
            params![origin.record, recorded_at],
        )?;
        if changed != 1 {
            return Err(conflict());
        }
        drop(permit);
        native_handoffs::event(&tx, &origin.record, self)?;
        tx.commit().map_err(|_| Error::storage())
    }

    pub fn settle_telephone_connection_cleanup(
        &self,
        origin: &TelephoneMediaOrigin,
        absent: &dyn TelephoneConnectionRuntimeObservation,
    ) -> Result<()> {
        local_owner(self, &origin.owner, &origin.runtime)?;
        let s = &origin.snapshot;
        absent.observe_absent(&s.runtime_connection_id, s.generation)?;
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                crate::authority_admission::conversation_scopes(
                    &c,
                    &s.conversation_id,
                    crate::AuthorityMode::Write,
                )
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        require_origin(&tx, origin, false)?;
        // A physically absent projected route cannot become publicly established.
        // Preserve the original confirmed cut for reconciliation.
        if crate::operations::update_operation(&tx, crate::operations::Prior::state(OperationState::Committing), "UPDATE operations SET state='unknown' WHERE record_id=?1 AND state='committing' AND EXISTS(SELECT 1 FROM telephone_route_publications WHERE operation_record_id=?1)", [&origin.record])? == 1 {
            native_handoffs::touch(&tx, &origin.record, self)?;
        }
        let retired: bool = tx
            .query_row(
                "SELECT state='retired' FROM current_native_connections WHERE id=?1",
                [&s.connection_id],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        tx.execute("UPDATE telephone_connection_lifetimes SET retired=1 WHERE operation_record_id=?1 AND connection_id=?2",params![origin.record,s.connection_id]).map_err(|_|Error::storage())?;
        if !retired {
            let changed=tx.execute("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3",params![s.connection_id,s.generation,origin.runtime]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(Error::forbidden());
            }
            if !crate::conversations::capacity(&tx, s.recipients.len() as u64, 0, self)? {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Telephone retirement journal capacity exhausted",
                ));
            }
            emit(
                &tx,
                &rows::by_record(&tx, &origin.record)?,
                &s.connection_id,
                &s.identity_id,
                &s.recipients,
            )?;
        }
        crate::session_participant_lifecycle::reconcile(
            &tx,
            self,
            &s.conversation_id,
            &s.session_id,
            None,
        )?;
        self.require_runtime_owner()?;
        self.commit_provider_release(
            tx,
            crate::runtime_membership::releases::Kind::Replacement,
            &origin.record,
            None,
            i64::MAX,
        )?;
        self.retire_provider_release(
            &s.conversation_id,
            &s.session_id,
            format!("sip-replacement:{}", origin.record),
        )?;
        self.forget_session_ready(&s.connection_id, &s.runtime_connection_id, s.generation);
        self.session_media()?
            .retired(&s.session_id, &s.runtime_connection_id, s.generation);
        drop(held);
        Ok(())
    }
}
fn emit(
    c: &Connection,
    row: &rows::Saved,
    connection: &str,
    identity: &str,
    recipients: &[String],
) -> Result<()> {
    let value=c.query_row("SELECT n.id,n.session_id,n.participant_id,n.membership_epoch,n.endpoint_id,e.device_id,n.generation,n.revision,n.state,n.replaces,json_set(n.readiness_json,'$.stream_revision',connect_observed_stream_v1(n.id,n.generation,n.observed_runtime_id,json_extract(n.readiness_json,'$.stream_revision'))),n.observed_runtime_id FROM current_native_connections n JOIN endpoints e ON e.id=n.endpoint_id WHERE n.id=?1",[connection],|r|Ok(connect_protocol::events::ConnectionState{connection_id:r.get(0)?,session_id:r.get(1)?,participant_id:r.get(2)?,membership_epoch:r.get(3)?,endpoint_id:r.get(4)?,device_id:r.get(5)?,generation:r.get(6)?,revision:r.get(7)?,state:r.get(8)?,replaces:r.get(9)?,stream_revision:crate::events::stream_revision(r.get(8)?,r.get(10)?,r.get(11)?)?})).map_err(|_|Error::storage())?;
    let mut rows = Vec::new();
    for recipient in recipients {
        let mut data = serde_json::json!({"source_kind":"session","source_id":value.session_id,"session_id":value.session_id,"connection_id":value.connection_id,"participant_id":value.participant_id,"identity_id":identity,"connection":value});
        if recipient == &row.owner {
            data["operation_id"] = serde_json::json!(row.record.operation_id);
        }
        rows.push(crate::journal_append::JournalRow { operation_record_id: Some(&row.record.record_id), resource_revision: Some(value.revision), data_json: Some(data.to_string()), source_json: Some(serde_json::json!({"kind":"connect-sip-runtime","correlation_id":value.connection_id}).to_string()), ..crate::journal_append::JournalRow::new(format!("evt_{}",uuid::Uuid::new_v4().simple()), recipient, row.record.conversation_id.as_deref().ok_or_else(Error::storage)?, if value.state=="retired" {"connection_retired"}else{"connection_ready"}) });
    }
    crate::journal_append::append_all(c, &rows)?;
    Ok(())
}
