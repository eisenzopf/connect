//! Real answer facts, own-identity acceptance and fresh guarded media facts.
use super::*;
use crate::transitions::private_execution::sip::{self, Action as PrivateAction};
mod private_admission;
mod private_answer;
mod private_facts;
mod private_phase;
mod public_answer;
pub use private_phase::PrivateInitialTelephonePhase;
mod routing;
use serde_json::{json, Value};
macro_rules! media_redacted {
    ($($name:ident),+ $(,)?) => {$(impl std::fmt::Debug for $name {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(concat!(stringify!($name), "(redacted)"))
        }
    })+};
}
mod signal;
pub use signal::{
    InitialTelephoneNativeSignalRead, InitialTelephoneSignalDirection, InitialTelephoneSignalRead,
};

pub struct InitialTelephoneAnswerCapture {
    signal: Arc<InitialTelephoneSignaling>,
    codec: String,
    observation: String,
}
#[derive(Clone)]
pub struct InitialTelephoneMediaOrigin {
    signal: Arc<InitialTelephoneSignaling>,
    codec: String,
    observation: String,
}
#[derive(Clone)]
pub struct InitialTelephoneAnswerRecorded {
    pub media: Option<Arc<InitialTelephoneMediaOrigin>>,
    pub problem: Option<String>,
}
pub struct InitialTelephoneMediaRead {
    origin: Arc<InitialTelephoneMediaOrigin>,
    owner: Arc<InstallationOwnership>,
    _interval: Arc<AuthorityGuardSet>,
    endpoint_actor: Actor,
    route_actor: Actor,
    member: MemberView,
    session: session_control::SessionView,
    role: String,
    grant: crate::runtime_membership::RoleGrant,
    accepted: Value,
    conversation_revision: u64,
    expires: i64,
    connected: bool,
    purpose: ProjectionPurpose,
}
#[derive(Clone)]
struct InitialTelephoneProjection {
    endpoint_actor: Actor,
    route_actor: Actor,
    member: MemberView,
    session: session_control::SessionView,
    role: String,
    grant: crate::runtime_membership::RoleGrant,
    accepted: Value,
    conversation_revision: u64,
    expires: i64,
    connected: bool,
}
#[derive(Clone)]
struct InitialTelephoneNativeProjection {
    phone: InitialTelephoneProjection,
    native: crate::peer_authority::SceneFacts,
    expires: i64,
    purpose: ProjectionPurpose,
}
#[derive(Clone, Copy)]
enum ProjectionPurpose {
    Media,
    Signal,
    PrivateAdmission,
    PrivateSelection,
    PrivateCurrent,
    PrivateReturn,
}
media_redacted!(
    InitialTelephoneAnswerCapture,
    InitialTelephoneMediaOrigin,
    InitialTelephoneAnswerRecorded,
    InitialTelephoneMediaRead
);
fn codec_name(s: &str) -> String {
    match s.to_ascii_lowercase().as_str() {
        "pcmu" => "g.711-mu".into(),
        "pcma" => "g.711-a".into(),
        s => s.to_owned(),
    }
}
impl InitialTelephoneSignaling {
    /// Trusted installed adapter composition only, after checking its opaque
    /// actual answer against this exact route. Capturing grants no new IO.
    pub fn capture_answer(
        self: &Arc<Self>,
        call_id: &str,
        codec: &str,
    ) -> Result<InitialTelephoneAnswerCapture> {
        if call_id != self.sip_call_id()
            || codec.is_empty()
            || codec.len() > 64
            || codec.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(Error::forbidden());
        }
        let codec = codec_name(codec);
        let observation = crate::provisioning::canonical_json(
            &json!({"kind":"answered","runtime_connection_id":self.runtime_connection_id(),"call_id":call_id,"codec":codec}),
        )?;
        Ok(InitialTelephoneAnswerCapture {
            signal: self.clone(),
            codec,
            observation,
        })
    }
}
impl InitialTelephoneMediaOrigin {
    #[cfg(test)]
    pub(crate) fn controlled(signal: InitialTelephoneSignaling) -> Arc<Self> {
        Arc::new(Self {
            signal: Arc::new(signal),
            codec: "pcmu".into(),
            observation: "{}".into(),
        })
    }
    /// This server process called the phone and still owns its call.
    pub(crate) fn require_runtime(&self, store: &Store) -> Result<()> {
        self.signal.origin().lifetime(store)
    }
    pub fn source(&self) -> &InitialTelephoneSource {
        self.signal.origin().source()
    }
    pub fn record_id(&self) -> &str {
        self.signal.origin().record_id()
    }
    pub fn connection_id(&self) -> &str {
        self.signal.origin().connection_id()
    }
    pub fn runtime_connection_id(&self) -> &str {
        self.signal.runtime_connection_id()
    }
    pub fn sip_call_id(&self) -> &str {
        self.signal.sip_call_id()
    }
    pub fn codec(&self) -> &str {
        &self.codec
    }
}
impl InitialTelephoneMediaRead {
    pub(crate) fn interval(&self) -> &Arc<AuthorityGuardSet> {
        &self._interval
    }

    pub fn origin(&self) -> &InitialTelephoneMediaOrigin {
        &self.origin
    }
    pub fn current(&self) -> bool {
        self.owner.current() && crate::now() < self.expires && self.grant.appears()
    }
    pub(crate) fn watch(&self, watch: &mut crate::media_authorization::Watch) {
        self.grant.watch_appearance(watch);
    }
    pub fn source(&self) -> &InitialTelephoneSource {
        self.origin.source()
    }
    pub fn endpoint_actor(&self) -> &Actor {
        &self.endpoint_actor
    }
    pub fn route_actor(&self) -> &Actor {
        &self.route_actor
    }
    pub fn member(&self) -> &MemberView {
        &self.member
    }
    pub fn session(&self) -> &session_control::SessionView {
        &self.session
    }
    pub fn role(&self) -> &str {
        &self.role
    }
    pub fn conversation_revision(&self) -> u64 {
        self.conversation_revision
    }
    pub fn accepted_capabilities(&self) -> &Value {
        &self.accepted
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
    pub fn is_connected(&self) -> bool {
        self.connected
    }
    pub fn is_private_admission(&self) -> bool {
        matches!(self.purpose, ProjectionPurpose::PrivateAdmission)
    }
    pub fn is_private_audio(&self) -> bool {
        self.origin.source().is_private_candidate()
    }
    pub fn may_receive(&self) -> bool {
        !matches!(self.purpose, ProjectionPurpose::PrivateReturn)
            && self.endpoint_actor.permits("stream.subscribe")
    }
}
fn current_scopes(
    c: &Connection,
    origin: &InitialTelephoneOrigin,
    write: bool,
) -> Result<Vec<AuthorityScope>> {
    let mut result = crate::authority_admission::conversation_scopes(
        c,
        &origin.source.conversation_id,
        if write {
            AuthorityMode::Write
        } else {
            AuthorityMode::Read
        },
    )?;
    result.push(AuthorityScope::identity(
        &origin.source.route_owner_id,
        AuthorityMode::Read,
    )?);
    result.push(AuthorityScope::identity(
        &origin.source.caller.identity_id,
        if write {
            AuthorityMode::Write
        } else {
            AuthorityMode::Read
        },
    )?);
    AuthorityScope::merged(&result)
}
fn historical(
    store: &Store,
    c: &Connection,
    signal: &InitialTelephoneSignaling,
) -> Result<rows::Saved> {
    historical_lifetime(store, c, signal)?;
    rows::by_record(c, &signal.origin().record)
}
// Packet validation needs exact lifetime and current state, never operation
// display metadata or its complete visible-journal/causal-event projection.
fn historical_lifetime(
    store: &Store,
    c: &Connection,
    signal: &InitialTelephoneSignaling,
) -> Result<()> {
    let origin = signal.origin();
    origin.lifetime(store)?;
    if let Some(exact) = sip::submitted(
        c,
        &origin.record,
        origin.connection_id(),
        &origin.runtime,
        signal.runtime_connection_id(),
        signal.sip_call_id(),
    )? {
        return exact.then_some(()).ok_or_else(Error::forbidden);
    }
    let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_operations n WHERE n.operation_record_id=?1 AND n.signaling_started=1 AND n.attempt_runtime=?2 AND n.runtime_connection_id=?3 AND n.sip_call_id=?4)",params![origin.record,origin.runtime,signal.runtime_connection_id(),signal.sip_call_id()],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !exact {
        return Err(Error::forbidden());
    }
    Ok(())
}
impl Store {
    pub(crate) fn initial_sip_established_facts(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
        peer: Option<&crate::peer_authority::EstablishedSipPeer>,
    ) -> Result<crate::sip_established::PhoneFacts> {
        use crate::sip_established::PhoneFacts;
        let p = self.initial_telephone_projection(c, origin, i64::MAX, ProjectionPurpose::Media)?;
        let s = origin.source();
        let exact: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_answers a
             JOIN issued_initial_telephone_operations i ON i.operation_record_id=a.operation_record_id
             JOIN private_execution_operations o ON o.record_id=i.operation_record_id
             JOIN current_native_connections n ON n.id=o.connection_id
             JOIN issued_private_external_effects e ON e.id=i.effect_id AND e.operation_record_id=o.record_id
             WHERE a.operation_record_id=?1 AND n.id=?2 AND n.generation=1 AND n.observed_runtime_id=?3
               AND n.state IN ('ready','active') AND n.readiness_json IS NOT NULL
               AND a.accepted=1 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL
               AND e.state='confirmed' AND e.provider='sip-initial' AND e.observation_json=a.observation_json)",
            params![origin.record_id(), origin.connection_id(), self.runtime_epoch()],
            |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        if !p.connected || !exact || !p.session.media.iter().any(|medium| medium == "audio") {
            return Err(Error::forbidden());
        }
        if let Some(peer) = peer {
            let id = &peer.view.session.actor.identity_id;
            if peer.view.session.session.id != s.session_id
                || peer.view.session.session.conversation_id != s.conversation_id
                || !peer.actor.permits_recipient(&s.target.identity_id)
                || !p.endpoint_actor.permits_recipient(id)
                || !p.route_actor.permits_recipient(id)
            {
                return Err(Error::forbidden());
            }
        }
        Ok(PhoneFacts {
            role: p.role,
            grant: p.grant,
            member: p.member,
            expires_at: p.expires,
            may_receive: p.endpoint_actor.permits("stream.subscribe"),
            keys: PhoneFacts::capture_keys(
                c,
                origin.record_id(),
                origin.connection_id(),
                &s.conversation_id,
                &s.session_id,
                &s.target.participant_id,
                &s.target.identity_id,
                &s.endpoint_id,
                &s.device_id,
                origin.codec(),
                &[&p.endpoint_actor, &p.route_actor],
            )?,
            scopes: current_scopes(c, origin.signal.origin(), false)?,
        })
    }

    /// Persist an actual captured answer even if its old command authority was
    /// withdrawn after IO. Current own-identity acceptance is a separate result.
    pub fn record_initial_telephone_answer(
        &self,
        capture: &InitialTelephoneAnswerCapture,
    ) -> Result<InitialTelephoneAnswerRecorded> {
        self.record_initial_telephone_answer_with_mode(capture, false, &|| true)
    }
    /// The same single pass, for the caller that holds back the ACK. It calls
    /// `stored` as soon as the journal has the answer of a public call, before
    /// the Session is asked to accept it. An ending Session lets that command
    /// wait for the end of the call, and the call needs its ACK to end.
    /// `stored` can run more than once, and not at all for a private call.
    ///
    /// `stored` answers whether the Session is still to be asked. A caller
    /// that is already ending the call answers no: the answer stays stored
    /// and unaccepted, and nothing waits behind the command that ends the
    /// Session.
    pub fn record_initial_telephone_answer_then(
        &self,
        capture: &InitialTelephoneAnswerCapture,
        stored: &dyn Fn() -> bool,
    ) -> Result<InitialTelephoneAnswerRecorded> {
        self.record_initial_telephone_answer_with_mode(capture, false, stored)
    }
    /// Persist an actual answer and its own current consent for the original
    /// private SIP reservation. This does not accept public Session presence,
    /// change its codecs, publish media, or assert private readiness.
    pub fn record_private_initial_telephone_answer(
        &self,
        capture: &InitialTelephoneAnswerCapture,
    ) -> Result<InitialTelephoneAnswerRecorded> {
        if !capture.signal.origin().source.is_private_candidate() {
            return Err(Error::forbidden());
        }
        self.record_initial_telephone_answer_with_mode(capture, true, &|| true)
    }
    fn record_initial_telephone_answer_with_mode(
        &self,
        capture: &InitialTelephoneAnswerCapture,
        private: bool,
        stored: &dyn Fn() -> bool,
    ) -> Result<InitialTelephoneAnswerRecorded> {
        let unasked = || InitialTelephoneAnswerRecorded {
            media: None,
            problem: Some("call-ending".into()),
        };
        let signal = &capture.signal;
        let origin = signal.origin();
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                historical(self, &c, signal)?;
                current_scopes(&c, origin, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = historical(self, &tx, signal)?;
        if !self.authority_covers(&held, &current_scopes(&tx, origin, true)?) {
            return Err(Error::forbidden());
        }
        let old:Option<(String,bool,Option<u64>)>=tx.query_row("SELECT observation_json,accepted,observed_topology FROM issued_initial_telephone_answers WHERE operation_record_id=?1",[&origin.record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_|Error::storage())?;
        let media = Arc::new(InitialTelephoneMediaOrigin {
            signal: signal.clone(),
            codec: capture.codec.clone(),
            observation: capture.observation.clone(),
        });
        if let Some((saved, accepted, topology)) = old {
            if saved != capture.observation {
                return Err(conflict());
            }
            if origin.source.is_private_candidate() && !private {
                return Ok(InitialTelephoneAnswerRecorded {
                    media: None,
                    problem: Some("private-context-required".into()),
                });
            }
            if private && accepted {
                private_answer::require(self, &tx, capture, &held)?;
            }
            if !private
                && !accepted
                && !row.record.state.terminal()
                && row.record.state != OperationState::Unknown
            {
                if let Some(revision) = topology {
                    tx.commit().map_err(|_| Error::storage())?;
                    drop(c);
                    drop(held);
                    if !stored() {
                        return Ok(unasked());
                    }
                    return self.public_answer(capture, media, revision);
                }
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(InitialTelephoneAnswerRecorded {
                media: accepted.then_some(media),
                problem: (!accepted).then(|| {
                    if origin.source.is_private_candidate() {
                        "private-context-required".into()
                    } else {
                        "authority-unavailable".into()
                    }
                }),
            });
        }
        if origin.source.is_private_candidate()
            && sip::installed(&tx, origin.source.parent.record_id())?
        {
            let problem = if private {
                private_answer::current(self, &tx, capture, &held)
                    .err()
                    .map(|e| e.code)
            } else {
                Some("private-context-required".into())
            };
            sip::commit(
                self,
                tx,
                origin.source.parent.record_id(),
                PrivateAction::Answer {
                    codec: capture.codec.clone(),
                    observation: capture.observation.clone(),
                    accepted: problem.is_none(),
                },
            )?;
            return Ok(InitialTelephoneAnswerRecorded {
                media: problem.is_none().then_some(media),
                problem,
            });
        }
        let topology = if origin.source.is_private_candidate() {
            None
        } else {
            crate::runtime_membership::adapters::live(&tx, &origin.source.session_id)
                .ok()
                .filter(|v| v.session.conversation_id == origin.source.conversation_id)
                .map(|v| v.session.topology_revision)
        };
        if let Some(root) = sip::parent(&tx, &origin.record)? {
            sip::commit(
                self,
                tx,
                &root,
                PrivateAction::Observe {
                    observation: capture.observation.clone(),
                    codec: capture.codec.clone(),
                    topology,
                },
            )?;
            drop(c);
            drop(held);
            return match topology {
                Some(revision) => {
                    if !stored() {
                        return Ok(unasked());
                    }
                    self.public_answer(capture, media, revision)
                }
                None => Ok(InitialTelephoneAnswerRecorded {
                    media: None,
                    problem: Some("authority-unavailable".into()),
                }),
            };
        }
        tx.execute("INSERT INTO initial_telephone_answers(operation_record_id,observation_json,codec,observed_at,observed_topology) VALUES(?1,?2,?3,?4,?5)",params![origin.record,capture.observation,capture.codec,crate::now(),topology]).map_err(|_|Error::storage())?;
        let effect: Option<String> = tx
            .query_row(
                "SELECT effect_id FROM issued_initial_telephone_operations WHERE operation_record_id=?1",
                [&origin.record],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if let Some(effect) = &effect {
            crate::external_effects::settle_pending(
                &tx,
                effect,
                crate::external_effects::Outcome::Confirmed,
                None,
                Some(&capture.observation),
            )?;
        }
        if origin.source.is_private_candidate() && !private {
            // Preserve the actual answer, but this public own-acceptance path
            // cannot publish private presence or manufacture a media grant.
            if !row.record.state.terminal() && row.record.state != OperationState::Unknown {
                rows::change(&tx, &row, OperationState::Unknown, None, self)?;
            }
            tx.execute("UPDATE connections SET state='unknown',revision=revision+1 WHERE id=?1 AND state='preparing'",[&origin.connection]).map_err(|_|Error::storage())?;
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(InitialTelephoneAnswerRecorded {
                media: None,
                problem: Some("private-context-required".into()),
            });
        }
        // Never enter the Session journal with an authority writer or
        // SQLite transaction held. The physical evidence above is durable
        // before the idempotent acceptance is dispatched.
        if let Some(revision) = topology {
            tx.commit().map_err(|_| Error::storage())?;
            drop(c);
            drop(held);
            if !stored() {
                return Ok(unasked());
            }
            return self.public_answer(capture, media, revision);
        }
        let notices = self.authority_writer_boundary.operation_mark()?;
        tx.execute_batch("SAVEPOINT initial_answer_accept")
            .map_err(|_| Error::storage())?;
        let accepted = if private {
            private_answer::accept(self, &tx, capture, &held)
        } else {
            Err(Error::forbidden())
        };
        let problem = if let Err(error) = accepted {
            tx.execute_batch("ROLLBACK TO initial_answer_accept; RELEASE initial_answer_accept")
                .map_err(|_| Error::storage())?;
            self.authority_writer_boundary.restore_operations(notices)?;
            if !row.record.state.terminal() && row.record.state != OperationState::Unknown {
                rows::change(&tx, &row, OperationState::Unknown, None, self)?;
            }
            tx.execute("UPDATE connections SET state='unknown',revision=revision+1 WHERE id=?1 AND state='preparing'",[&origin.connection]).map_err(|_|Error::storage())?;
            Some(error.code)
        } else {
            tx.execute_batch("RELEASE initial_answer_accept")
                .map_err(|_| Error::storage())?;
            let (acceptance, kind) = (&origin.record, "private-connection");
            tx.execute(
                "UPDATE initial_telephone_answers SET accepted=1,acceptance_record_id=?2,acceptance_kind=?3 WHERE operation_record_id=?1",
                params![origin.record, acceptance, kind],
            )
            .map_err(|_| Error::storage())?;
            super::super::effects::touch(&tx, &origin.record, self)?;
            None
        };
        tx.commit().map_err(|_| Error::storage())?;
        Ok(InitialTelephoneAnswerRecorded {
            media: problem.is_none().then_some(media),
            problem,
        })
    }
    pub fn try_initial_telephone_media_read(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
    ) -> Result<InitialTelephoneMediaRead> {
        origin.signal.origin().lifetime(self)?;
        // This projection is read-only. Do not contend with command SQL or
        // wait in the synchronous media callback. Use the same bounded WAL
        // observers and sealed SQL/clock boundary as native packet metadata.
        let until = crate::now() + 30;
        let (projection, interval) = self.try_packet_projection(
            |c| {
                let projection =
                    self.initial_telephone_projection(c, &origin, until, ProjectionPurpose::Media)?;
                let scopes = current_scopes(c, origin.signal.origin(), false)?;
                Ok((projection, scopes))
            },
            |_, _: &InitialTelephoneProjection| Ok(()),
        )?;
        origin.signal.origin().lifetime(self)?;
        if crate::now() >= projection.expires {
            return Err(Error::forbidden());
        }
        self.initial_telephone_read_from_projection(
            origin,
            interval,
            projection,
            ProjectionPurpose::Media,
        )
    }
    /// Only the original candidate's bounded, quarantined admission phase.
    /// Established private routing uses its separately sealed scene authority.
    pub fn try_private_initial_telephone_admission_read(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
    ) -> Result<InitialTelephoneMediaRead> {
        let required = {
            let c = self.try_connection()?;
            private_admission::scopes(self, &c, &origin)?
        };
        let held = self.try_acquire_authority(&required)?;
        let c = self.try_connection()?;
        self.initial_telephone_read_with_purpose(
            &c,
            origin,
            held,
            crate::now() + 30,
            ProjectionPurpose::PrivateAdmission,
        )
    }
    /// Current metadata for an unchanged initial SIP outsider in a native
    /// audience transaction. It grants no private receipt or native identity.
    pub(crate) fn initial_telephone_audience_facts(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
    ) -> Result<(Vec<AuthorityScope>, Value, i64)> {
        self.initial_telephone_audience_facts_for(
            c,
            origin,
            crate::connection_control::private_consultation::Purpose::Media,
        )
    }
    pub(crate) fn initial_telephone_audience_facts_for(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
        purpose: crate::connection_control::private_consultation::Purpose,
    ) -> Result<(Vec<AuthorityScope>, Value, i64)> {
        if origin.source().is_private_candidate() {
            return private_facts::facts_for(self, c, origin, purpose);
        }
        historical_lifetime(self, c, &origin.signal)?;
        let scopes = current_scopes(c, origin.signal.origin(), false)?;
        let p = self.initial_telephone_projection(
            c,
            origin,
            crate::now() + 5,
            if purpose.media() {
                ProjectionPurpose::Media
            } else {
                ProjectionPurpose::Signal
            },
        )?;
        let current: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1 AND generation=1 AND observed_runtime_id=?2 AND state IN ('ready','active') AND readiness_json IS NOT NULL)",params![origin.connection_id(),self.runtime_epoch()],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !p.connected || !current {
            return Err(Error::forbidden());
        }
        let source = origin.source();
        let value = json!({
            "source_kind":"initial-sip", "record_id":origin.record_id(),
            "connection_id":origin.connection_id(), "runtime_connection_id":origin.runtime_connection_id(),
            "sip_call_id":origin.sip_call_id(), "generation":1,
            "participant_id":p.member.participant_id, "membership_epoch":p.member.membership_epoch,
            "identity_id":p.member.identity_id, "endpoint_id":source.endpoint_id,
            "endpoint_revision":source.endpoint_revision, "device_id":source.device_id,
            "endpoint_credential_id":p.endpoint_actor.credential_id,
            "route_credential_id":p.route_actor.credential_id, "route_owner_id":source.route_owner_id,
            "physical_expires_at":p.endpoint_actor.expires_at.min(p.route_actor.expires_at)
        });
        Ok((scopes, value, p.expires))
    }
    /// Captured Core outcome only. Historical custody never reauthorizes IO,
    /// revives a retired call, or replaces a newer observed stream revision.
    pub(crate) fn record_initial_telephone_audience_revision(
        &self,
        c: &Connection,
        binding: &Value,
        runtime: &str,
        previous: u64,
        revision: u64,
    ) -> Result<bool> {
        if !Self::initial_sip_snapshot_kind_matches(c, binding)?
            || binding["generation"] != 1
            || previous.checked_add(1) != Some(revision)
            || revision >= 9_007_199_254_740_991
        {
            return Err(Error::storage());
        }
        let id = binding["connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        let parent = binding["record_id"].as_str().ok_or_else(Error::storage)?;
        let core_id = binding["runtime_connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        let call = binding["sip_call_id"].as_str().ok_or_else(Error::storage)?;
        let changed=c.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.stream_revision',?5) WHERE id=?1 AND generation=1 AND observed_runtime_id=?2 AND state IN ('ready','active') AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?6 AND EXISTS(SELECT 1 FROM issued_initial_telephone_operations p JOIN private_execution_operations o ON o.record_id=p.operation_record_id JOIN issued_initial_telephone_answers a ON a.operation_record_id=p.operation_record_id WHERE p.operation_record_id=?3 AND o.connection_id=connections.id AND p.attempt_runtime=?2 AND p.runtime_connection_id=?4 AND p.sip_call_id=?7 AND a.accepted=1 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL)", params![id,runtime,parent,core_id,revision,previous,call]).map_err(|_|Error::storage())?;
        Ok(changed == 1)
    }
    pub(crate) fn initial_telephone_media_in(
        &self,
        c: &Connection,
        origin: Arc<InitialTelephoneMediaOrigin>,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InitialTelephoneMediaRead> {
        self.initial_telephone_read_with_purpose(
            c,
            origin,
            interval,
            until,
            ProjectionPurpose::Media,
        )
    }
    fn initial_telephone_read_with_purpose(
        &self,
        c: &Connection,
        origin: Arc<InitialTelephoneMediaOrigin>,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
        purpose: ProjectionPurpose,
    ) -> Result<InitialTelephoneMediaRead> {
        let scopes = if matches!(purpose, ProjectionPurpose::PrivateCurrent) {
            private_facts::current_authority(self, c, &origin)?.0
        } else if matches!(purpose, ProjectionPurpose::PrivateAdmission) {
            private_admission::scopes(self, c, &origin)?
        } else {
            current_scopes(c, origin.signal.origin(), false)?
        };
        if !self.authority_covers(&interval, &scopes) {
            return Err(Error::forbidden());
        }
        let p = self.initial_telephone_projection(c, &origin, until, purpose)?;
        self.initial_telephone_read_from_projection(origin, interval, p, purpose)
    }
    fn initial_telephone_read_from_projection(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
        interval: Arc<AuthorityGuardSet>,
        p: InitialTelephoneProjection,
        purpose: ProjectionPurpose,
    ) -> Result<InitialTelephoneMediaRead> {
        let owner = self.require_runtime_owner()?;
        Ok(InitialTelephoneMediaRead {
            origin,
            owner,
            _interval: interval,
            endpoint_actor: p.endpoint_actor,
            route_actor: p.route_actor,
            member: p.member,
            session: p.session,
            role: p.role,
            grant: p.grant,
            accepted: p.accepted,
            conversation_revision: p.conversation_revision,
            expires: p.expires,
            connected: p.connected,
            purpose,
        })
    }
    fn initial_telephone_projection(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
        until: i64,
        purpose: ProjectionPurpose,
    ) -> Result<InitialTelephoneProjection> {
        historical_lifetime(self, c, &origin.signal)?;
        let original = origin.signal.origin();
        let s = &original.source;
        if matches!(purpose, ProjectionPurpose::PrivateAdmission) {
            return private_admission::projection(self, c, origin, until);
        }
        if matches!(purpose, ProjectionPurpose::PrivateCurrent) {
            return private_facts::current_projection(self, c, origin, until);
        }
        if matches!(purpose, ProjectionPurpose::PrivateReturn) {
            return private_facts::return_projection(self, c, origin, until);
        }
        if matches!(purpose, ProjectionPurpose::PrivateSelection) {
            return private_facts::selection_projection(self, c, origin, until);
        }
        if s.is_private_candidate() {
            return Err(Error::forbidden());
        }
        let (state, cancel_requested): (String, bool) = c
            .query_row(
                "SELECT state,cancel_requested FROM private_execution_operations WHERE record_id=?1",
                [&original.record],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|_| Error::storage())?
            .ok_or_else(Error::forbidden)?;
        let (saved,accepted,connected,retired):(String,bool,bool,bool)=c.query_row("SELECT observation_json,accepted,connected_at IS NOT NULL,retired_at IS NOT NULL FROM issued_initial_telephone_answers WHERE operation_record_id=?1",[&original.record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(|_|Error::forbidden())?;
        if saved != origin.observation
            || !accepted
            || retired
            || cancel_requested
            || (!connected && crate::now() >= original.expires_at)
            || !matches!(state.as_str(), "preparing" | "completed")
        {
            return Err(Error::forbidden());
        }
        let endpoint = actor_from_connection(c, &original.policy.endpoint_credential_id)?;
        let route = actor_from_connection(c, &original.policy.route_credential_id)?;
        if matches!(purpose, ProjectionPurpose::Media) {
            endpoint.require("connection.offer")?;
        }
        route.require("sip_dial")?;
        if endpoint.identity_id != s.target.identity_id || route.identity_id != s.route_owner_id {
            return Err(Error::forbidden());
        }
        let valid: bool = if let Some(e) = crate::operations::application::installed(c)
            .map(|o| o.resources.endpoint(&s.endpoint_id))
            .transpose()?
            .flatten()
        {
            e.verified() && e.revision==s.endpoint_revision && e.device.spec.id==s.device_id && e.device.identity==s.target.identity_id
                && e.secret_ref.as_deref()==Some(original.policy.route_reference.as_str()) && e.route_owner==s.route_owner_id
                && c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1 AND endpoint_id=?2 AND generation=1
                    AND state IN ('preparing','ready','active'))",params![original.connection,s.endpoint_id],|r|r.get(0)).map_err(|_|Error::storage())?
        } else {
            c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections n JOIN endpoints e ON e.id=n.endpoint_id JOIN devices d ON d.id=e.device_id AND d.revoked=0 WHERE n.id=?1 AND n.endpoint_id=?2 AND n.generation=1 AND n.state IN ('preparing','ready','active') AND e.revision=?3 AND e.verification_state='verified' AND e.secret_ref=?4 AND e.route_owner_id=?5 AND d.identity_id=e.identity_id)",params![original.connection,s.endpoint_id,s.endpoint_revision,original.policy.route_reference,s.route_owner_id],|r|r.get(0)).map_err(|_|Error::storage())?
        };
        if !valid {
            return Err(Error::forbidden());
        }
        let member = crate::audience::member(c, &endpoint.identity_id, &s.conversation_id, true)?;
        if member.participant_id != s.target.participant_id
            || member.membership_epoch != s.target.membership_epoch
        {
            return Err(Error::forbidden());
        }
        crate::audience::require_original(
            c,
            &endpoint,
            &s.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            &s.session_id,
        )?;
        let session = crate::session_control::view(c, &s.conversation_id, &s.session_id)?;
        if !matches!(session.state.as_str(), "accepted" | "ready" | "active") {
            return Err(Error::forbidden());
        }
        let (appearance, grant) = crate::runtime_membership::adapters::granted(
            c,
            &s.session_id,
            &s.target.participant_id,
            s.target.membership_epoch,
        )?;
        if appearance.identity != s.target.identity_id {
            return Err(Error::forbidden());
        }
        let role = appearance.role;
        let accepted = appearance
            .accepted
            .ok_or_else(Error::forbidden)?
            .as_ref()
            .clone();
        let conversation_revision =
            crate::runtime_membership::adapters::ready(c, &s.conversation_id, &s.session_id)?
                .conversation_revision;
        let allows = |v: &Value| {
            v["audio"].as_array().is_some_and(|v| {
                v.iter()
                    .any(|n| n.as_str().is_some_and(|n| codec_name(n) == origin.codec))
            })
        };
        if matches!(purpose, ProjectionPurpose::Media)
            && (!allows(&accepted) || !session.capabilities_offer.as_ref().is_some_and(allows))
        {
            return Err(Error::forbidden());
        }
        for identity in &if matches!(purpose, ProjectionPurpose::Media) {
            crate::audience::source_members(
                c,
                &s.conversation_id,
                connect_protocol::membership::ContentKind::Session,
                &s.session_id,
            )?
        } else {
            Vec::new()
        } {
            if !endpoint.permits_recipient(identity) || !route.permits_recipient(identity) {
                return Err(Error::forbidden());
            }
        }
        let expires = until
            .min(endpoint.expires_at)
            .min(route.expires_at)
            .min(if connected {
                i64::MAX
            } else {
                original.expires_at
            });
        if expires <= crate::now() {
            return Err(Error::forbidden());
        }
        Ok(InitialTelephoneProjection {
            endpoint_actor: endpoint,
            route_actor: route,
            member,
            session,
            role,
            grant,
            accepted,
            conversation_revision,
            expires,
            connected,
        })
    }
    pub(crate) fn initial_telephone_session_readiness(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
    ) -> Result<crate::session_lifecycle::ReadyConnection> {
        let p = self.initial_telephone_projection(c, origin, i64::MAX, ProjectionPurpose::Media)?;
        if !p.connected {
            return Err(Error::forbidden());
        }
        let observed:i64=c.query_row("SELECT a.connected_at FROM issued_initial_telephone_answers a JOIN private_execution_operations o ON o.record_id=a.operation_record_id JOIN current_native_connections n ON n.id=o.connection_id WHERE a.operation_record_id=?1 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL AND n.id=?2 AND n.generation=1 AND n.state IN ('ready','active') AND n.observed_runtime_id=?3 AND n.readiness_json IS NOT NULL",params![origin.record_id(),origin.connection_id(),self.runtime_epoch()],|r|r.get(0)).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
        Ok(crate::session_lifecycle::ReadyConnection {
            connection: connect_protocol::events::SessionActiveConnection {
                connid: origin.connection_id().into(),
                participant_id: p.member.participant_id,
                transport: "sip-interop".into(),
            },
            epoch: p.member.membership_epoch,
            observed_at_millis: observed * 1000,
            expires_at: p.expires,
            capabilities: json!({"audio_codecs":[{"name":origin.codec,"params":{"sample_rate":8000,"channels":1,"fmtp":null}}]}),
        })
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct InitialTelephoneReadyObservation {
    pub runtime_connection_id: String,
    pub call_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub generation: u64,
    pub stream_revision: u64,
    pub participant_revision: u64,
    pub streams: Vec<String>,
}
/// Only the installed service derives this from its actual committed Core
/// binding and guarded controller. It must not enter Store or perform IO.
pub trait InitialTelephoneRuntimeObservation: Send + Sync {
    fn observe(&self) -> Result<InitialTelephoneReadyObservation>;
    /// The phone's rights as the Session's start may ask them, from memory.
    fn rights(&self) -> Option<Arc<dyn crate::RuntimeTelephoneRights>> {
        None
    }
}
/// Installed service composition only: attest actual private Core admission,
/// committed guarded ports and the original muted controller at revision two.
/// This observation supplies no continuing private-scene authority.
pub trait PrivateInitialTelephoneRuntimeObservation: Send + Sync {
    fn observe_private(&self) -> Result<InitialTelephoneReadyObservation>;
}
media_redacted!(InitialTelephoneReadyObservation);
impl Store {
    pub fn record_initial_telephone_connected(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
        observation: &dyn InitialTelephoneRuntimeObservation,
    ) -> Result<OperationRecord> {
        if origin.source().is_private_candidate() {
            return Err(Error::forbidden());
        }
        self.record_initial_telephone_connected_inner(
            origin,
            &|| observation.observe(),
            false,
            observation.rights(),
        )
    }
    pub fn record_private_initial_telephone_connected(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
        observation: &dyn PrivateInitialTelephoneRuntimeObservation,
    ) -> Result<OperationRecord> {
        if !origin.source().is_private_candidate() {
            return Err(Error::forbidden());
        }
        let record = self.record_initial_telephone_connected_inner(
            origin.clone(),
            &|| observation.observe_private(),
            true,
            None,
        )?;
        // Only committed private readiness can seed the separate metadata cache.
        let c = self.connection()?;
        private_facts::remember(self, &c, origin)?;
        Ok(record)
    }
    fn record_initial_telephone_connected_inner(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
        observe: &dyn Fn() -> Result<InitialTelephoneReadyObservation>,
        private: bool,
        rights: Option<Arc<dyn crate::RuntimeTelephoneRights>>,
    ) -> Result<OperationRecord> {
        let value = observe()?;
        let original = origin.signal.origin();
        let s = origin.source();
        if value.runtime_connection_id != origin.runtime_connection_id()
            || value.call_id != origin.sip_call_id()
            || value.participant_id != s.target.participant_id
            || value.membership_epoch != s.target.membership_epoch
            || value.generation != 1
            || value.stream_revision == 0
            || value.participant_revision == 0
            || value.streams.len() != 1
            || (private && (value.stream_revision != 2 || value.streams != ["telephone-audio"]))
        {
            return Err(Error::forbidden());
        }
        for v in &value.streams {
            id(v)?;
        }
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                historical(self, &c, &origin.signal)?;
                current_scopes(&c, original, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = self.recording_immediate_transaction(&mut c)?;
        let row = historical(self, &tx, &origin.signal)?;
        let read = self.initial_telephone_read_with_purpose(
            &tx,
            origin.clone(),
            held.clone(),
            crate::now() + 30,
            if private {
                ProjectionPurpose::PrivateAdmission
            } else {
                ProjectionPurpose::Media
            },
        )?;
        let mut details = json!({"connection_id":original.connection,"participant_id":value.participant_id,"membership_epoch":value.membership_epoch,"generation":value.generation,"endpoint_id":s.endpoint_id,"device_id":s.device_id,"stream_revision":value.stream_revision,"participant_revision":value.participant_revision,"streams":value.streams,"codec":origin.codec});
        if private {
            details["private_audio"] = json!(true);
            details["private_consultation_record_id"] = json!(s.parent.record_id());
            details["runtime_connection_id"] = json!(value.runtime_connection_id);
            details["call_id"] = json!(value.call_id);
        }
        let encoded = crate::provisioning::canonical_json(&details)?;
        if row.record.state == OperationState::Completed {
            let same = match sip::ready_replay(&tx, &origin, &encoded)? {
                Some(same) => same,
                None => {
                    let old: String = tx.query_row(
                        "SELECT connected_json FROM issued_initial_telephone_answers WHERE operation_record_id=?1",
                        [origin.record_id()], |r| r.get(0),
                    ).map_err(|_| Error::storage())?;
                    old == encoded
                }
            };
            if !same {
                return Err(conflict());
            }
            return Ok(row.record);
        }
        if !read.current() || row.record.state != OperationState::Preparing {
            return Err(Error::forbidden());
        }
        if let Some(root) = sip::parent(&tx, &original.record)? {
            sip::commit_if(self, tx, &root, PrivateAction::Ready(encoded), || {
                if observe()? != value || !read.current() {
                    return Err(Error::forbidden());
                }
                Ok(())
            })?;
            if !private {
                let ready = self.initial_telephone_session_readiness(&c, &origin)?;
                let mut flow = crate::RuntimeTelephoneFlow::from_ready(
                    origin.runtime_connection_id(),
                    1,
                    ready,
                );
                flow.rights = rights;
                self.remember_session_ready(
                    crate::session_lifecycle::ReadyOrigin::InitialTelephone(origin.clone()),
                )?;
                self.session_media()?.connected(&s.session_id, flow)?;
            }
            return Ok(rows::by_record(&c, origin.record_id())?.record);
        }
        tx.execute("UPDATE connections SET state='ready',observed_runtime_id=?2,observed_at=?3,readiness_json=?4,revision=revision+1 WHERE id=?1 AND generation=1 AND state='preparing'",params![original.connection,original.runtime,crate::now(),encoded]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE initial_telephone_answers SET connected_json=?2,connected_at=?3 WHERE operation_record_id=?1 AND connected_json IS NULL AND accepted=1",params![origin.record_id(),encoded,crate::now()]).map_err(|_|Error::storage())?;
        let mut current = row;
        for next in [
            OperationState::Ready,
            OperationState::Committing,
            OperationState::Completed,
        ] {
            rows::change(
                &tx,
                &current,
                next,
                if next == OperationState::Completed {
                    Some(details.clone())
                } else {
                    None
                },
                self,
            )?;
            current = rows::by_record(&tx, origin.record_id())?;
        }
        emit_connection(&tx, self, &origin, "connection_ready")?;
        if observe()? != value {
            return Err(Error::forbidden());
        }
        let connected = if private {
            None
        } else {
            let ready = self.initial_telephone_session_readiness(&tx, &origin)?;
            let mut flow =
                crate::RuntimeTelephoneFlow::from_ready(origin.runtime_connection_id(), 1, ready);
            flow.rights = rights;
            Some((self.session_media()?, flow))
        };
        super::super::workers::invalidate(&tx, origin.record_id())?;
        let result = rows::by_record(&tx, origin.record_id())?.record;
        tx.commit().map_err(|_| Error::storage())?;
        if let Some((media, ready)) = connected {
            self.remember_session_ready(crate::session_lifecycle::ReadyOrigin::InitialTelephone(
                origin.clone(),
            ))?;
            media.connected(&s.session_id, ready)?;
        }
        Ok(result)
    }
}
fn emit_connection(
    c: &Connection,
    store: &Store,
    origin: &InitialTelephoneMediaOrigin,
    kind: &str,
) -> Result<()> {
    let original = origin.signal.origin();
    let s = origin.source();
    let value=c.query_row("SELECT n.id,n.session_id,n.participant_id,n.membership_epoch,n.endpoint_id,e.device_id,n.generation,n.revision,n.state,n.replaces,json_set(n.readiness_json,'$.stream_revision',connect_observed_stream_v1(n.id,n.generation,n.observed_runtime_id,json_extract(n.readiness_json,'$.stream_revision'))),n.observed_runtime_id FROM current_native_connections n JOIN endpoints e ON e.id=n.endpoint_id WHERE n.id=?1",[&original.connection],|r|Ok(connect_protocol::events::ConnectionState{connection_id:r.get(0)?,session_id:r.get(1)?,participant_id:r.get(2)?,membership_epoch:r.get(3)?,endpoint_id:r.get(4)?,device_id:r.get(5)?,generation:r.get(6)?,revision:r.get(7)?,state:r.get(8)?,replaces:r.get(9)?,stream_revision:crate::events::stream_revision(r.get(8)?,r.get(10)?,r.get(11)?)?})).map_err(|_|Error::storage())?;
    let recipients = if s.is_private_candidate() {
        s.audience.iter().map(|m| m.identity_id.clone()).collect()
    } else {
        crate::audience::source_members(
            c,
            &s.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            &s.session_id,
        )?
    };
    if !crate::conversations::capacity(c, recipients.len() as u64, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Initial telephone journal capacity exhausted",
        ));
    }
    let mut rows = Vec::new();
    for recipient in &recipients {
        let mut data = json!({"source_kind":"session","source_id":s.session_id,"session_id":s.session_id,"connection_id":original.connection,"participant_id":s.target.participant_id,"identity_id":s.target.identity_id,"connection":value});
        if *recipient == s.caller.identity_id {
            data["operation_id"] = json!(original.operation);
        }
        rows.push(crate::journal_append::JournalRow {
            operation_record_id: Some(&original.record),
            resource_revision: Some(value.revision),
            data_json: Some(data.to_string()),
            source_json: Some(
                json!({"kind":"connect-sip-runtime","correlation_id":original.connection})
                    .to_string(),
            ),
            ..crate::journal_append::JournalRow::new(
                format!("evt_{}", uuid::Uuid::new_v4().simple()),
                recipient,
                &s.conversation_id,
                kind,
            )
        });
    }
    crate::journal_append::append_all(c, &rows)?;
    Ok(())
}
pub struct InitialTelephoneNativeRead {
    phone: InitialTelephoneMediaRead,
    native: crate::NativeMediaRead,
}
media_redacted!(InitialTelephoneNativeRead);
impl InitialTelephoneNativeRead {
    pub fn current(&self) -> bool {
        self.phone.current() && self.native.current()
    }
    pub fn phone(&self) -> &InitialTelephoneMediaRead {
        &self.phone
    }
    pub fn native(&self) -> &crate::NativeMediaRead {
        &self.native
    }
}
impl Store {
    pub fn try_initial_telephone_native_read(
        &self,
        phone: Arc<InitialTelephoneMediaOrigin>,
        native: Arc<crate::NativeMediaOrigin>,
    ) -> Result<InitialTelephoneNativeRead> {
        phone.signal.origin().lifetime(self)?;
        native.require_runtime(self)?;
        let s = phone.source();
        if native.conversation_id() != s.conversation_id || native.session_id() != s.session_id {
            return Err(Error::forbidden());
        }
        let until = crate::now() + 5;
        let (projection, held) = self.try_packet_projection(
            |c| self.initial_telephone_native_projection(c, &phone, &native, until),
            |_, _: &InitialTelephoneNativeProjection| Ok(()),
        )?;
        phone.signal.origin().lifetime(self)?;
        native.require_runtime(self)?;
        // Build the current reads after releasing SQL.
        let mut reads =
            self.native_scene_reads(projection.native, held.clone(), projection.expires)?;
        let native_read = reads
            .remove(&(native.runtime_connection_id().into(), None))
            .ok_or_else(Error::forbidden)?;
        let phone_read = self.initial_telephone_read_from_projection(
            phone,
            held,
            projection.phone,
            projection.purpose,
        )?;
        if !phone_read.current() || !native_read.current() {
            return Err(Error::forbidden());
        }
        Ok(InitialTelephoneNativeRead {
            phone: phone_read,
            native: native_read,
        })
    }
    fn initial_telephone_native_projection(
        &self,
        c: &Connection,
        phone: &Arc<InitialTelephoneMediaOrigin>,
        native_origin: &Arc<crate::NativeMediaOrigin>,
        until: i64,
    ) -> Result<(InitialTelephoneNativeProjection, Vec<AuthorityScope>)> {
        let (native, mut required, expiry) = self.native_scene_facts(
            c,
            &[native_origin.clone()],
            native_origin.conversation_id(),
            native_origin.session_id(),
        )?;
        let view = &native
            .get(&(native_origin.runtime_connection_id().into(), None))
            .ok_or_else(Error::forbidden)?
            .0;
        required.extend(if phone.source().is_private_candidate() {
            private_facts::current_authority(self, c, phone)?.0
        } else {
            current_scopes(c, phone.signal.origin(), false)?
        });
        self.require_sip_native_pair_context(
            c,
            phone.connection_id(),
            native_origin,
            view.private_consultation.as_deref(),
        )?;
        let actor = self.native_media_route_actor(c, native_origin)?;
        if !actor.permits_recipient(&phone.source().target.identity_id) {
            return Err(Error::forbidden());
        }
        let purpose = if phone.source().is_private_candidate() {
            ProjectionPurpose::PrivateCurrent
        } else {
            ProjectionPurpose::Media
        };
        let expiry = expiry.min(until);
        let initial = self.initial_telephone_projection(c, phone, expiry, purpose)?;
        if phone.source().session_id != view.session.session.id
            || !initial
                .endpoint_actor
                .permits_recipient(&view.session.actor.identity_id)
            || !initial
                .route_actor
                .permits_recipient(&view.session.actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        Ok((
            InitialTelephoneNativeProjection {
                phone: initial,
                native,
                expires: expiry,
                purpose,
            },
            AuthorityScope::merged(&required)?,
        ))
    }
}
impl Store {
    /// An original origin can retire its never-submitted reservation without
    /// renewing a withdrawn caller grant. A started effect cannot use this path.
    pub fn abandon_initial_telephone_unstarted(
        &self,
        origin: &InitialTelephoneOrigin,
    ) -> Result<()> {
        origin.lifetime(self)?;
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                current_scopes(&c, origin, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        origin.lifetime(self)?;
        if !self.authority_covers(&held, &current_scopes(&tx, origin, true)?) {
            return Err(Error::forbidden());
        }
        let started:bool=tx.query_row("SELECT signaling_started FROM issued_initial_telephone_operations WHERE operation_record_id=?1 AND caller_credential_id=?2",params![origin.record,origin.credential],|r|r.get(0)).map_err(|_|Error::forbidden())?;
        if started {
            return Err(Error::new(
                "reconciliation-required",
                "A submitted telephone attempt needs runtime cleanup",
            ));
        }
        let row = rows::by_record(&tx, &origin.record)?;
        if let Some(root) = sip::parent(&tx, &origin.record)? {
            if row.record.state.terminal() {
                return Ok(());
            }
            return sip::commit(self, tx, &root, PrivateAction::Abandon);
        }
        if !row.record.state.terminal() {
            rows::change(&tx, &row, OperationState::Failed, None, self)?;
        }
        tx.execute("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1 WHERE id=?1 AND state='preparing'",[&origin.connection]).map_err(|_|Error::storage())?;
        super::super::workers::invalidate(&tx, &origin.record)?;
        tx.commit().map_err(|_| Error::storage())
    }
    /// Same-runtime original custody plus actual adapter absence settles local
    /// resource cleanup. An operator assertion or empty restarted Core cannot.
    pub fn settle_initial_telephone_cleanup(
        &self,
        signal: &Arc<InitialTelephoneSignaling>,
        absent: &dyn crate::TelephoneConnectionRuntimeObservation,
    ) -> Result<()> {
        absent.observe_absent(signal.runtime_connection_id(), 1)?;
        let original = signal.origin();
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                historical(self, &c, signal)?;
                current_scopes(&c, original, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = historical(self, &tx, signal)?;
        if !self.authority_covers(&held, &current_scopes(&tx, original, true)?) {
            return Err(Error::forbidden());
        }
        let mut details = json!({"kind":"owned-runtime-absent","runtime_connection_id":signal.runtime_connection_id(),"call_id":signal.sip_call_id(),"generation":1});
        // Only a refusal that was received makes an unanswered dial `failed`.
        if let Some(status) = absent.refused().filter(|s| (300..700).contains(s)) {
            details["refused"] = json!(status);
        }
        if let Some(root) = sip::parent(&tx, &original.record)? {
            if sip::outstanding(&tx, &root)? {
                sip::commit_if(
                    self,
                    tx,
                    &root,
                    PrivateAction::Retire(details.to_string()),
                    || absent.observe_absent(signal.runtime_connection_id(), 1),
                )?;
            } else {
                drop(tx);
            }
            if original.source.is_private_candidate() {
                self.private_initial_telephone_origins
                    .lock()
                    .map_err(|_| Error::storage())?
                    .remove(&original.connection);
            } else {
                self.forget_session_ready(&original.connection, signal.runtime_connection_id(), 1);
                self.session_media()?.retired(
                    &original.source.session_id,
                    signal.runtime_connection_id(),
                    1,
                );
            }
            return Ok(());
        }
        let effect: String = tx
            .query_row(
                "SELECT effect_id FROM issued_initial_telephone_operations WHERE operation_record_id=?1",
                [&original.record],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        // Local absence settles resource custody, not the historical result of
        // an uncertain remote submission. Preserve that outcome separately.
        crate::external_effects::mark_unknown(&tx, &effect)?;
        // The cleanup compensates the original INVITE through its derived id.
        let cleanup = format!("{}-cleanup", original.record);
        crate::external_effects::record(
            &tx,
            &crate::external_effects::Effect {
                id: &cleanup,
                operation_record_id: &original.record,
                provider: "sip-initial",
                idempotency_key: &cleanup,
                provider_ref: Some(signal.sip_call_id()),
            },
            crate::external_effects::Outcome::Confirmed,
            Some(&details.to_string()),
        )?;
        let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM external_operation_effects WHERE id=?1 AND operation_record_id=?2 AND provider='sip-initial' AND state='confirmed' AND provider_ref=?3 AND observation_json=?4 AND compensates_effect_id=?5)",params![cleanup,original.record,signal.sip_call_id(),details.to_string(),effect],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Err(conflict());
        }
        let retired = tx.execute("UPDATE connections SET state='retired',generation=CASE WHEN generation=1 THEN 2 ELSE generation END,revision=revision+1,readiness_json=NULL,observed_runtime_id=NULL,observed_at=NULL WHERE id=?1 AND ((state!='retired' AND generation=1) OR (state='retiring' AND generation=2))",[&original.connection]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE initial_telephone_answers SET retired_at=?2 WHERE operation_record_id=?1 AND retired_at IS NULL",params![original.record,crate::now()]).map_err(|_|Error::storage())?;
        if !row.record.state.terminal() {
            let next = if row.record.cancel_requested {
                OperationState::Cancelled
            } else {
                OperationState::Failed
            };
            rows::change(&tx, &row, next, None, self)?;
        }
        let observed:Option<(String,String)>=tx.query_row("SELECT codec,observation_json FROM issued_initial_telephone_answers WHERE operation_record_id=?1",[&original.record],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
        if let Some((codec, observation)) = observed.filter(|_| retired == 1) {
            let origin = InitialTelephoneMediaOrigin {
                signal: signal.clone(),
                codec,
                observation,
            };
            emit_connection(&tx, self, &origin, "connection_retired")?;
        }
        if retired == 1 {
            super::super::effects::touch(&tx, &original.record, self)?;
        }
        absent.observe_absent(signal.runtime_connection_id(), 1)?;
        super::super::workers::invalidate(&tx, &original.record)?;
        crate::session_participant_lifecycle::reconcile(
            &tx,
            self,
            &original.source.conversation_id,
            &original.source.session_id,
            None,
        )?;
        self.commit_provider_release(
            tx,
            crate::runtime_membership::releases::Kind::Initial,
            &original.record,
            None,
            i64::MAX,
        )?;
        self.retire_provider_release(
            &original.source.conversation_id,
            &original.source.session_id,
            format!("sip:{}", original.record),
        )?;
        if !original.source.is_private_candidate() {
            self.forget_session_ready(&original.connection, signal.runtime_connection_id(), 1);
            self.session_media()?.retired(
                &original.source.session_id,
                signal.runtime_connection_id(),
                1,
            );
        }
        if original.source.is_private_candidate() {
            self.private_initial_telephone_origins
                .lock()
                .map_err(|_| Error::storage())?
                .remove(&original.connection);
        }
        Ok(())
    }
}
