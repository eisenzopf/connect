//! Once-only movement custody. A captured commit is historical metadata, not a
//! packet grant or a completed public projection. The owner must retain it
//! before awaiting any metadata write and must never retry the physical commit.
use super::*;
pub(super) mod not_submitted;
mod recovery;
mod retired_source;
mod scoped_mutation;
pub use not_submitted::NativeReplacementCommitNotSubmitted;
pub(in crate::transitions::native_replacements) use not_submitted::NativeReplacementNotSubmittedLineage;
use recovery::{Projection, ProjectionFacts};

// Invocation-local test observation only. It grants no authority, supplies no
// error, and is absent from shipping. The actual old entry/SQL body still runs.
#[cfg(test)]
thread_local! {
    static COMMIT_ENTRY_PROBE: std::cell::RefCell<Option<(&'static str, Box<dyn FnOnce()>)>> =
        std::cell::RefCell::new(None);
}
#[cfg(test)]
pub(super) fn observe_commit_entry_probe(stage: &'static str) {
    let probe = COMMIT_ENTRY_PROBE.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot
            .as_ref()
            .is_some_and(|(expected, _)| *expected == stage)
        {
            slot.take().map(|(_, probe)| probe)
        } else {
            None
        }
    });
    if let Some(probe) = probe {
        probe();
    }
}
#[cfg(test)]
impl Store {
    pub(crate) fn with_native_replacement_commit_entry_probe_for_test<T>(
        stage: &'static str,
        probe: impl FnOnce() + 'static,
        call: impl FnOnce() -> T,
    ) -> T {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                COMMIT_ENTRY_PROBE.with(|slot| slot.borrow_mut().take());
            }
        }
        COMMIT_ENTRY_PROBE.with(|slot| {
            assert!(slot.borrow().is_none(), "nested Commit entry probe");
            *slot.borrow_mut() = Some((stage, Box::new(probe)));
        });
        let _reset = Reset;
        call()
    }
}

mod prepared;
pub use prepared::{NativeReplacementCommitAdmission, NativeReplacementCommitPreparation};

pub struct NativeReplacementCommitAttempt {
    origin: Arc<NativeReplacementMediaOrigin>,
    attempt: String,
    effect: String,
    expected: String,
    target: PeerConnectionProjection,
    resources: String,
    source_expires_at: i64,
    original_until: i64,
    original_scene: String,
    activation: Arc<crate::NativeReplacementActivation>,
    private_successor:
        Option<crate::connection_control::private_consultation::replacement_lineage::Successor>,
}
pub struct NativeReplacementCommitted {
    attempt: NativeReplacementCommitAttempt,
    observation: String,
    audience: Option<NativeReplacementAudienceCapture>,
    capture_diagnostics: super::projection::AdmissionCounters,
    activation_diagnostics: super::projection::AdmissionCounters,
}
pub struct NativeReplacementCommitUncertain {
    attempt: NativeReplacementCommitAttempt,
}
redacted!(
    NativeReplacementCommitAttempt,
    NativeReplacementCommitted,
    NativeReplacementCommitUncertain
);
impl NativeReplacementCommitAttempt {
    fn recorded_observation(&self, store: &Store, c: &Connection) -> Result<Option<String>> {
        let p = &self.origin.started.attempt.allocated.attempt.prepared;
        // Held in memory until the switch-over writes it.
        if let Some(step) = store.replacement_setup.step(&p.record, "commit") {
            return if step.begun(&self.attempt, &self.effect, &self.expected) {
                Ok(step.observation)
            } else {
                Err(Error::forbidden())
            };
        }
        // Exact runtime, reservation, plan, attempt, effect and intended
        // result. An operation ID by itself cannot identify this capture.
        c.query_row(
            "SELECT s.observation_json FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='commit' JOIN current_native_effects e ON e.id=s.effect_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.started=1 AND e.observation_json=?7",
            params![p.record,p.runtime,p.reservation,p.hash,self.attempt,self.effect,self.expected],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)
    }

    /// Installation metadata for this exact once-only reservation, never IO authority.
    pub fn activation(&self) -> &Arc<crate::NativeReplacementActivation> {
        &self.activation
    }

    /// Exact managed participant observation expected from the sealed Core
    /// movement result. This cannot be supplied by a signed wire ready flag.
    pub fn expected(&self) -> Result<serde_json::Value> {
        serde_json::from_str(&self.expected).map_err(|_| Error::storage())
    }
    pub fn committed(
        self,
        mut movement: serde_json::Value,
        ready: &crate::NativeReadyObservation,
    ) -> Result<NativeReplacementCommitted> {
        let target = &self.target;
        let expected = self.expected()?;
        crate::transitions::native_replacements::protect_confirmation(
            &self.origin.started.attempt.allocated.attempt.prepared,
            &expected,
            &mut movement,
        )?;
        if movement != expected
            || ready.private_consultation.as_deref()
                != self
                    .private_successor
                    .as_ref()
                    .map(|lineage| lineage.consultation_record_id.as_str())
            || ready.handoff_preparation
            || ready.conversation_id != target.connection.conversation_id
            || ready.session_id != target.connection.session_id
            || ready.runtime_connection_id != target.runtime_connection_id
            || ready.participant_id != target.connection.participant_id
            || ready.membership_epoch != target.connection.membership_epoch
            || ready.endpoint_id != target.connection.endpoint_id
            || ready.device_id != target.device_id
            || ready.generation != target.connection.generation
            || !(3..=9_007_199_254_740_991).contains(&ready.stream_revision)
            || Some(ready.participant_revision) != movement["participant_revision"].as_u64()
            || ready.streams.is_empty()
            || ready.streams.len() > 32
        {
            return Err(conflict());
        }
        let offered = target.offer["streams_offered"]
            .as_array()
            .ok_or_else(invalid)?;
        let mut unique = std::collections::BTreeSet::new();
        for stream in &ready.streams {
            id(stream)?;
            if !unique.insert(stream.as_str())
                || !offered.iter().any(|s| s["id"].as_str() == Some(stream))
            {
                return Err(conflict());
            }
        }
        // Preserve every identity captured at the once-only native resource
        // start. Omitting quarantined video must not erase its durable binding.
        let resources: serde_json::Value =
            serde_json::from_str(&self.origin.started.observation).map_err(|_| Error::storage())?;
        let expected_streams = resources["streams"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .map(serde_json::Value::as_str)
            .collect::<Option<std::collections::BTreeSet<_>>>()
            .ok_or_else(Error::storage)?;
        if unique != expected_streams {
            return Err(conflict());
        }
        let observation = crate::provisioning::canonical_json(&serde_json::json!({
            "movement":movement,
            "projection":ProjectionFacts::from_attempt(&self),
            "readiness":{"streams":ready.streams,"stream_revision":ready.stream_revision,
                         "participant_revision":ready.participant_revision}
        }))?;
        Ok(NativeReplacementCommitted {
            attempt: self,
            observation,
            audience: None,
            capture_diagnostics: Default::default(),
            activation_diagnostics: Default::default(),
        })
    }
    pub fn uncertain(self) -> NativeReplacementCommitUncertain {
        NativeReplacementCommitUncertain { attempt: self }
    }
}
impl NativeReplacementCommitted {
    /// The exact captured observation the switch-over records.
    pub(crate) fn commit_ledger_observation(&self) -> &str {
        &self.observation
    }
    /// The commit's audience capture as the scoped switch-over records it:
    /// None without a capture, refused when the scoped plan cannot record it.
    pub(crate) fn final_ready_audience(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<Option<crate::transitions::native_replacements::setup_memory::FinalAudience>> {
        let Some(audience) = &self.audience else {
            return Ok(None);
        };
        let target = &self.attempt.target;
        let source = self
            .attempt
            .origin
            .started
            .attempt
            .allocated
            .attempt
            .prepared
            .selection
            .origin
            .request
            .connection_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        audience
            .final_ready(
                store,
                c,
                &target.connection.connection_id,
                &target.runtime_connection_id,
                target.connection.generation,
                source,
            )?
            .map(Some)
            .ok_or_else(Error::forbidden)
    }
    #[cfg(test)]
    pub(crate) fn commit_ledger_key(&self) -> crate::authority_writer_boundary::phase_ledger::Key {
        let a = &self.attempt;
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        crate::authority_writer_boundary::phase_ledger::Key {
            record: p.record.clone(),
            phase: "commit",
            attempt: a.attempt.clone(),
            effect: a.effect.clone(),
            expected: self.observation.clone(),
            runtime: p.runtime.clone(),
            reservation: p.reservation.clone(),
            digest: p.hash.clone(),
            stage: crate::authority_writer_boundary::phase_ledger::Stage::Confirm,
        }
    }
    #[cfg(test)]
    pub(crate) fn commit_ledger_audience(&self) -> Option<&NativeReplacementAudienceCapture> {
        self.audience.as_ref()
    }
    pub(crate) fn commit_ledger_authority_decision(
        &self,
        store: &Store,
        c: &Connection,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<(Vec<AuthorityScope>, i64, &'static str)> {
        let p = &self
            .attempt
            .origin
            .started
            .attempt
            .allocated
            .attempt
            .prepared;
        let (_, _, mut scopes, until) = match media_facts(store, c, &self.attempt.origin) {
            Ok(facts) => facts,
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "forbidden" | "unauthorized" | "not-ready" | "conflict"
                ) =>
            {
                return match retired_source::authority(self, store, c, held) {
                    Ok((scopes, until)) => Ok((scopes, until, "exact-retired-original")),
                    Err(e)
                        if matches!(
                            e.code.as_str(),
                            "forbidden" | "unauthorized" | "not-ready" | "conflict"
                        ) =>
                    {
                        Err(error)
                    }
                    Err(e) => Err(e),
                };
            }
            Err(error) => return Err(error),
        };
        scopes.extend(crate::authority_admission::conversation_scopes(
            c,
            &p.selection.origin.request().conversation_id,
            crate::AuthorityMode::Read,
        )?);
        let until = if let Some(held) = held {
            p.selection
                .read_with_connection(store, c, held.clone(), until)?
                .expires_at()
        } else {
            until
                .min(p.selection.physical_expiry())
                .min(p.selection.origin.request().expires_at)
        };
        Ok((AuthorityScope::merged(&scopes)?, until, "live-original"))
    }
    /// Attach the Core-sealed packetization boundary exactly once before this
    /// original immutable observation is recorded. No DB or physical mutation.
    pub fn capture_native_activation(
        &mut self,
        audience: connect_protocol::replacement_activation::NativeActivationAudience,
    ) -> Result<()> {
        use connect_protocol::replacement_activation::{
            NativeActivationAudience as A, NativeActivationBoundary, PROFILE,
        };
        let value: serde_json::Value =
            serde_json::from_str(&self.observation).map_err(|_| Error::storage())?;
        if value.get("native_activation").is_some() {
            return Err(conflict());
        }
        let p = &self
            .attempt
            .origin
            .started
            .attempt
            .allocated
            .attempt
            .prepared;
        let original = p.selection.origin.request();
        let private = self
            .attempt
            .private_successor
            .as_ref()
            .map(|l| l.consultation_record_id.as_str());
        validate_activation_substrate(&self.attempt.target.offer, &audience)?;
        match (&audience, private) {
            (A::PrivateConsultation { original_operation }, Some(parent))
                if original_operation == parent => {}
            (A::Public { streams }, None) => {
                // The Core outcome may name only selected receiving audio and
                // explicitly inherited receiver-video mappings, never Data or
                // omitted/quarantined auxiliary media.
                let offered = self.attempt.target.offer["streams_offered"]
                    .as_array()
                    .ok_or_else(invalid)?;
                let video = match &original.intent {
                    connect_protocol::transitions::TransitionIntent::Replace { video, .. } => {
                        video.as_ref()
                    }
                    _ => return Err(conflict()),
                };
                let mut expected = std::collections::BTreeSet::new();
                for offer in offered {
                    if offer["kind"] == "audio" {
                        if offer["direction"] != "sendonly" {
                            expected.insert(offer["id"].as_str().ok_or_else(invalid)?.to_owned());
                        }
                    }
                }
                if let Some(video) = video {
                    for mapping in &video.receivers {
                        expected.insert(mapping.replacement.clone());
                    }
                }
                let actual = streams
                    .iter()
                    .map(|s| s.stream_id.clone())
                    .collect::<std::collections::BTreeSet<_>>();
                if actual != expected {
                    return Err(conflict());
                }
            }
            (A::Unsupported { reason }, None)
                if reason == "non-native-adapter"
                    && self.attempt.target.offer["substrate"] == "websocket+webrtc" => {}
            _ => return Err(conflict()),
        }
        let boundary = NativeActivationBoundary {
            profile: PROFILE.into(),
            operation_record_id: p.record.clone(),
            operation_id: original.operation_id.clone(),
            source_connection_id: original.connection_id.clone().ok_or_else(invalid)?,
            target_connection_id: self.attempt.target.connection.connection_id.clone(),
            target_generation: self.attempt.target.connection.generation,
            stream_revision: value["readiness"]["stream_revision"]
                .as_u64()
                .ok_or_else(invalid)?,
            audience,
        };
        attach_activation_observation(&mut self.observation, &boundary)
    }
}

fn validate_activation_substrate(
    saved_offer: &serde_json::Value,
    audience: &connect_protocol::replacement_activation::NativeActivationAudience,
) -> Result<()> {
    use connect_protocol::replacement_activation::NativeActivationAudience as A;
    match (saved_offer["substrate"].as_str(), audience) {
        (Some("quic" | "webtransport"), A::Public { .. } | A::PrivateConsultation { .. }) => Ok(()),
        (Some("websocket+webrtc"), A::Unsupported { reason }) if reason == "non-native-adapter" => {
            Ok(())
        }
        (Some("websocket+webrtc"), A::PrivateConsultation { .. }) => Ok(()),
        _ => Err(conflict()),
    }
}
fn attach_activation_observation(
    observation: &mut String,
    boundary: &connect_protocol::replacement_activation::NativeActivationBoundary,
) -> Result<()> {
    // This helper deliberately borrows the captured effect. Every failure
    // preserves its exact bytes for Known custody and stop/reconciliation.
    let mut value: serde_json::Value =
        serde_json::from_str(observation).map_err(|_| Error::storage())?;
    if value.get("native_activation").is_some() {
        return Err(conflict());
    }
    boundary.validate()?;
    value["native_activation"] = serde_json::to_value(boundary).map_err(|_| Error::storage())?;
    let captured = crate::provisioning::canonical_json(&value)?;
    *observation = captured;
    Ok(())
}
#[cfg(test)]
mod activation_capture_tests {
    use super::*;
    use connect_protocol::replacement_activation::{
        NativeActivationAudience as A, NativeActivationBoundary as B,
    };
    #[test]
    fn exact_saved_native_and_webrtc_offer_profiles_cannot_be_interchanged() {
        let unsupported = A::Unsupported {
            reason: "non-native-adapter".into(),
        };
        let public = A::Public { streams: vec![] };
        let private = A::PrivateConsultation {
            original_operation: "consult".into(),
        };
        let rtc = serde_json::json!({"substrate":"websocket+webrtc"});
        assert!(validate_activation_substrate(&rtc, &unsupported).is_ok());
        assert!(validate_activation_substrate(&rtc, &public).is_err());
        assert!(validate_activation_substrate(&rtc, &private).is_ok());
        for substrate in ["quic", "webtransport"] {
            let offer = serde_json::json!({"substrate":substrate});
            assert!(validate_activation_substrate(&offer, &public).is_ok());
            assert!(validate_activation_substrate(&offer, &unsupported).is_err());
        }
        for substrate in ["webrtc", "websocket", "other", ""] {
            let offer = serde_json::json!({"substrate":substrate});
            assert!(validate_activation_substrate(&offer, &public).is_err());
            assert!(validate_activation_substrate(&offer, &unsupported).is_err());
        }
    }
    #[test]
    fn failed_activation_attachment_preserves_exact_captured_effect_for_known_custody() {
        let original =
            r#"{"movement":{"original":"already-committed"},"readiness":{"stream_revision":3}}"#
                .to_owned();
        let mut observation = original.clone();
        let mut boundary = B {
            profile: connect_protocol::replacement_activation::PROFILE.into(),
            operation_record_id: "record".into(),
            operation_id: "move".into(),
            source_connection_id: "old".into(),
            target_connection_id: "new".into(),
            target_generation: 2,
            stream_revision: 2,
            audience: A::Unsupported {
                reason: "non-native-adapter".into(),
            },
        };
        assert!(attach_activation_observation(&mut observation, &boundary).is_err());
        assert_eq!(observation, original);
        boundary.stream_revision = 3;
        attach_activation_observation(&mut observation, &boundary).unwrap();
        let sealed = observation.clone();
        assert!(attach_activation_observation(&mut observation, &boundary).is_err());
        assert_eq!(observation, sealed);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&observation).unwrap()["movement"]
                ["original"],
            "already-committed"
        );
    }
}

impl NativeReplacementSceneRead {
    /// Complete original scene facts remain Read dependencies. Only the old
    /// and new native endpoint incarnations are changed by this exact move.
    /// This emits metadata for a NEW admission and grants no IO by itself.
    fn supports_scoped_commit(&self) -> bool {
        let Some(source) = self.media.source.source().native() else {
            return false;
        };
        if self
            .media
            .source
            .context()
            .candidate_connection_id
            .is_some()
        {
            return false;
        }
        let ordinary_originals = [source.target(), self.media.source.retained().target()]
            .iter()
            .all(|view| {
                view.private_consultation.is_none()
                    && !view.handoff_preparation
                    && !view.publication_suspended
            });
        // The fresh candidate constructor deliberately marks publication
        // suspended until the genuine public projection. That exact preparing
        // state is required here; it is not an unsupported private original.
        let target = &self.media.target;
        ordinary_originals
            && target.private_consultation.is_none()
            && !target.handoff_preparation
            && target.publication_suspended
            && target.connection.state == "preparing"
            && target.connection.revision == 0
    }
    fn journal_begin_scopes(&self) -> Result<Vec<AuthorityScope>> {
        if !self.supports_scoped_commit() {
            return self.scoped_commit_scopes();
        }
        let mut scopes = self.media.interval.read_scopes();
        scopes.push(AuthorityScope::record(
            &self.media.source.context().operation_record_id,
            crate::AuthorityMode::Write,
        )?);
        AuthorityScope::merged(&scopes)
    }

    fn scoped_commit_scopes(&self) -> Result<Vec<AuthorityScope>> {
        if !self.supports_scoped_commit() {
            // Unsupported private/claimed/telephone cases retain the original
            // broad Writer before admission; no late SQL or reader upgrade.
            let mut scopes = self.media.interval.mutation_scopes();
            scopes.push(AuthorityScope::record(
                &self.media.source.context().operation_record_id,
                crate::AuthorityMode::Write,
            )?);
            return AuthorityScope::merged(&scopes);
        }
        let context = self.media.source.context();
        let mut scopes = self.media.interval.read_scopes();
        scopes.extend([
            AuthorityScope::connection(&context.source_connection_id, crate::AuthorityMode::Write)?,
            AuthorityScope::connection(
                &self.media.target.connection.connection_id,
                crate::AuthorityMode::Write,
            )?,
            AuthorityScope::record(&context.operation_record_id, crate::AuthorityMode::Write)?,
        ]);
        AuthorityScope::merged(&scopes)
    }

    fn physical_cut_scopes(&self, read_fenced: bool) -> Result<Vec<AuthorityScope>> {
        if !read_fenced {
            return self.scoped_commit_scopes();
        }
        // This turn consumes a same-attempt Core token, without connection
        // DML. Keep the operation Writer and fence both connection identities
        // as Readers until the synchronous physical cut returns.
        let context = self.media.source.context();
        let mut scopes = self.journal_begin_scopes()?;
        scopes.extend([
            AuthorityScope::connection(&context.source_connection_id, crate::AuthorityMode::Read)?,
            AuthorityScope::connection(
                &self.media.target.connection.connection_id,
                crate::AuthorityMode::Read,
            )?,
        ]);
        AuthorityScope::merged(&scopes)
    }
}

impl Store {
    /// Acquire complete current scene Readers and exact changed Connection /
    /// operation Record Writers for one original native Commit.
    /// It retains complete current scene authorization Readers, including the
    /// independent operator/retained owners, plus exact changed Connection and
    /// operation Record Writers. Unsupported scopes retain the broad path.
    /// An effect-free SQL availability preview belongs AFTER deriving and
    /// dropping the complete provisional read, BEFORE any WriterNotice. The
    /// preview grants nothing; actual begin still owns its SAME fresh Unit.
    pub fn try_native_replacement_commit_scene_write(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
    ) -> Result<NativeReplacementSceneRead> {
        let _sql = crate::sql_scope("replace.commit_scene_write");
        let provisional = self.try_native_replacement_scene_read(origin, sources)?;
        let scopes = provisional.scoped_commit_scopes()?;
        let expiry = provisional.media.source.expires_at();
        drop(provisional);
        #[cfg(test)]
        observe_commit_entry_probe("scene-derived");
        // No SQL or provisional reader survives into waited file admission.
        drop(self.try_connection()?);
        let wait = crate::authority_admission::passive_projection_wait();
        let writer = self.acquire_authority(&scopes, &wait)?;
        self.native_replacement_scene_with_interval(origin, sources, None, Some((&writer, expiry)))
    }
    /// Final-turn admission: caller owns no previous Read/Writer while SQL
    /// readiness waits. Actual file acquisition is try-only; after it exists,
    /// current scene derivation and begin are immediate and retain this cutoff.
    pub fn try_native_replacement_commit_scene_write_with_wait(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
        original_until: i64,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeReplacementSceneRead> {
        wait.check()?;
        if crate::now() >= original_until {
            return Err(Error::forbidden());
        }
        let provisional = self.try_native_replacement_scene_read(origin, sources)?;
        let scopes = provisional.scoped_commit_scopes()?;
        let expiry = provisional.expires_at().min(original_until);
        drop(provisional);
        drop(self.try_connection_with_wait(wait)?);
        wait.check()?;
        let writer = self.try_acquire_authority(&scopes)?;
        let read = self.native_replacement_scene_with_interval(
            origin,
            sources,
            None,
            Some((&writer, expiry)),
        )?;
        wait.check()?;
        Ok(read)
    }
    /// Persist the single commit attempt before entering Core while retaining
    /// the complete current mixed mutation proof through physical movement.
    /// failure to enter primary SQL is a definite pre-effect Busy, never a wait.
    pub fn begin_native_replacement_commit(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        read: &NativeReplacementSceneRead,
    ) -> Result<NativeReplacementCommitAttempt> {
        self.try_begin_native_replacement_commit(origin, read)?
            .ok_or_else(|| {
                Error::new(
                    "authority-busy",
                    "Commit metadata is busy before its original attempt",
                )
            })
    }
    /// None means ONLY the primary Unit could not be entered before any step,
    /// effect, transaction or Core action. All later errors remain errors and
    /// must never be converted into a pre-effect retry by their error code.
    pub fn try_begin_native_replacement_commit(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        read: &NativeReplacementSceneRead,
    ) -> Result<Option<NativeReplacementCommitAttempt>> {
        self.begin_native_commit_prepared(origin, read, None, None)
    }
    /// Persist the original prepared IDs once, under the actual final Writer.
    /// The preparation grants no IO and is revalidated against current facts.
    pub fn try_begin_prepared_native_replacement_commit(
        &self,
        preparation: &NativeReplacementCommitPreparation,
        read: &NativeReplacementSceneRead,
    ) -> Result<Option<NativeReplacementCommitAttempt>> {
        self.begin_native_commit_prepared(preparation.origin.clone(), read, Some(preparation), None)
    }
    /// Same prepared IDs, with the original cancellation/deadline checked
    /// before any DML and immediately before COMMIT. A successful late COMMIT
    /// still returns its owned attempt; no post-commit check loses attribution.
    pub fn try_begin_prepared_native_replacement_commit_with_wait(
        &self,
        preparation: &NativeReplacementCommitPreparation,
        read: &NativeReplacementSceneRead,
        wait: &crate::AuthorityWait,
    ) -> Result<Option<NativeReplacementCommitAttempt>> {
        self.begin_native_commit_prepared(
            preparation.origin.clone(),
            read,
            Some(preparation),
            Some(wait),
        )
    }
    /// Record the original journal begin on one reserved primary SQL unit.
    /// Ordinary native moves write only the operation Record. They retain scene
    /// Readers during BEGIN, and reacquire the exact endpoint Writers at the
    /// actual Core cut. Other moves may return their original final Writer.
    ///
    /// `issue_begin` only records the caller's existing submission uncertainty;
    /// it must perform no IO, waits, SQL, or authority acquisition. It runs once
    /// after SQL reservation, Writer and current scene, immediately before the
    /// original BEGIN. Only typed returns clear it. A pre-entry None never
    /// issues this marker and proves actual primary-mutex Busy before any
    /// WriterNotice, BEGIN or DML.
    pub fn try_admit_and_begin_prepared_native_replacement_commit(
        &self,
        preparation: &NativeReplacementCommitPreparation,
        sources: &[Arc<crate::NativeMediaOrigin>],
        wait: &crate::AuthorityWait,
        issue_begin: impl FnOnce() -> Result<()>,
    ) -> Result<
        Option<(
            Option<NativeReplacementSceneRead>,
            NativeReplacementCommitAttempt,
        )>,
    > {
        let _sql = crate::sql_scope("replace.admit_commit");
        #[cfg(any(test, feature = "test-support"))]
        crate::native_prepared_begin_observation_for_test::entry(preparation.attempt_binding());
        wait.check()?;
        if crate::now() >= preparation.original_until {
            return Err(Error::forbidden());
        }
        let provisional = self.try_native_replacement_scene_read(&preparation.origin, sources)?;
        let journal_only = provisional.supports_scoped_commit();
        let scopes = provisional.journal_begin_scopes()?;
        let expiry = provisional.expires_at().min(preparation.original_until);
        drop(provisional);
        #[cfg(test)]
        observe_commit_entry_probe("reserved-scene-derived");
        #[cfg(any(test, feature = "test-support"))]
        let _exclusion = self.native_prepared_admission_exclusion_for_test(wait)?;
        let mut c = match self.try_connection() {
            Ok(connection) => connection,
            Err(error) if error.code == "authority-busy" => {
                #[cfg(any(test, feature = "test-support"))]
                crate::native_prepared_begin_observation_for_test::pre_entry_busy();
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        wait.check()?;
        if crate::now() >= preparation.original_until {
            return Err(Error::forbidden());
        }
        #[cfg(test)]
        observe_commit_entry_probe("reserved-scene-primary-owned");
        // Manager::before_write is now ordered AFTER ownership of this unit.
        // Try-only kernel admission cannot park SQL behind an active reader.
        let writer = self.try_acquire_authority(&scopes)?;
        let read = self.native_replacement_scene_with_interval(
            &preparation.origin,
            sources,
            None,
            Some((&writer, expiry)),
        )?;
        wait.check()?;
        issue_begin()?;
        #[cfg(any(test, feature = "test-support"))]
        crate::native_prepared_begin_observation_for_test::issued();
        let attempt = self.begin_native_commit_prepared_in(
            preparation.origin.clone(),
            &read,
            Some(preparation),
            Some(wait),
            &mut c,
        )?;
        // A late successful commit still returns the same owned attempt.
        // Release every journal-only Reader before control admits the cut.
        Ok(attempt.map(|attempt| ((!journal_only).then_some(read), attempt)))
    }

    fn begin_native_commit_prepared(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        read: &NativeReplacementSceneRead,
        preparation: Option<&NativeReplacementCommitPreparation>,
        control_wait: Option<&crate::AuthorityWait>,
    ) -> Result<Option<NativeReplacementCommitAttempt>> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(preparation) = preparation {
            crate::native_prepared_begin_observation_for_test::entry(preparation.attempt_binding());
        }
        if let Some(wait) = control_wait {
            wait.check()?;
        }
        let p = &origin.started.attempt.allocated.attempt.prepared;
        if !read.current()
            || read.media.source.selection().origin.record != p.record
            || !self.authority_covers(&read.media.interval, &read.scoped_commit_scopes()?)
        {
            return Err(Error::forbidden());
        }
        #[cfg(test)]
        observe_commit_entry_probe("begin-sql");
        let mut c = match self.try_connection() {
            Ok(connection) => connection,
            Err(error) if error.code == "authority-busy" => {
                #[cfg(any(test, feature = "test-support"))]
                crate::native_prepared_begin_observation_for_test::pre_entry_busy();
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        self.begin_native_commit_prepared_in(origin, read, preparation, control_wait, &mut c)
    }

    fn begin_native_commit_prepared_in(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        read: &NativeReplacementSceneRead,
        preparation: Option<&NativeReplacementCommitPreparation>,
        control_wait: Option<&crate::AuthorityWait>,
        c: &mut crate::installation_ownership::ConnectionGuard<'_>,
    ) -> Result<Option<NativeReplacementCommitAttempt>> {
        if let Some(wait) = control_wait {
            wait.check()?;
        }
        let p = &origin.started.attempt.allocated.attempt.prepared;
        if !read.current()
            || read.media.source.selection().origin.record != p.record
            || !self.authority_covers(&read.media.interval, &read.journal_begin_scopes()?)
        {
            return Err(Error::forbidden());
        }
        // Acceptance already saved the operation; the commit step is held in
        // memory with the setup and written once by the switch-over. These
        // reads are the fresh checks; nothing here writes.
        #[cfg(any(test, feature = "test-support"))]
        crate::native_prepared_begin_observation_for_test::sql_begin();
        let facts = self.native_commit_preparation_facts(c, &origin, read, true, None)?;
        let prepared = match preparation {
            Some(prepared) => {
                prepared.require_current(read, &facts)?;
                None
            }
            None => Some(prepared::NativeReplacementCommitPreparation::new(
                self,
                origin.clone(),
                read,
                &facts,
            )?),
        };
        let preparation = match preparation {
            Some(value) => value,
            None => prepared.as_ref().ok_or_else(Error::forbidden)?,
        };
        let attempt = preparation.attempt.clone();
        let effect = preparation.effect.clone();
        let prepared::NativeCommitFacts {
            expected,
            resources,
            source_expires_at,
            private_successor,
            ..
        } = facts;
        #[cfg(test)]
        observe_commit_entry_probe("prepared-begin-before-dml");
        if let Some(wait) = control_wait {
            wait.check()?;
            if crate::now() >= preparation.original_until {
                return Err(Error::forbidden());
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::native_prepared_begin_observation_for_test::before_dml();
        if !read.current() {
            return Err(Error::forbidden());
        }
        #[cfg(test)]
        observe_commit_entry_probe("prepared-begin-before-commit");
        if let Some(wait) = control_wait {
            wait.check()?;
            if crate::now() >= preparation.original_until {
                return Err(Error::forbidden());
            }
        }
        self.replacement_setup
            .begin_commit(&p.record, &attempt, &effect, &expected)?;
        let activation = preparation.activation.clone();
        Ok(Some(NativeReplacementCommitAttempt {
            origin,
            attempt,
            effect,
            expected,
            target: read.media.target.clone(),
            resources,
            source_expires_at,
            original_until: preparation.original_until.min(read.expires_at()),
            original_scene: preparation.original_scene.clone(),
            activation,
            private_successor,
        }))
    }
    /// Capture metadata only after this SAME public outcome and audience are
    /// durably recorded. No current authority or Core grant escapes this call.
    #[cfg(test)]
    pub(crate) fn try_native_committed_successor_projection(
        &self,
        captured: Arc<NativeReplacementCommitted>,
    ) -> Result<Arc<crate::NativeCommittedSuccessorProjection>> {
        // Pure SQL metadata only: the constructor cannot grant a reader or
        // IO. Every use below rechecks this capture under fresh packet custody.
        let c = self.try_connection()?;
        captured.require_committed_successor_projection(self, &c)?;
        Ok(Arc::new(crate::NativeCommittedSuccessorProjection::new(
            captured,
        )))
    }

    /// Persist a known actual outcome after all transient engine grants have
    /// been dropped. This does not reauthorize or reexecute movement.
    pub fn record_native_replacement_committed(
        &self,
        captured: &NativeReplacementCommitted,
    ) -> Result<OperationRecord> {
        let _sql = crate::sql_scope("replace.record_committed");
        self.record_replacement_commit(
            &captured.attempt,
            Some(&captured.observation),
            captured.audience.as_ref(),
            Some(&captured.capture_diagnostics),
            Some(captured),
        )
    }
    /// Attach metadata for the same actual positive Capture when its normal
    /// recording succeeds. Every later use still requires current media authority.
    pub fn record_native_replacement_with_successor_projection(
        &self,
        captured: Arc<NativeReplacementCommitted>,
    ) -> Result<Arc<crate::NativeCommittedSuccessorProjection>> {
        self.record_native_replacement_committed(&captured)?;
        captured.require_public_successor_capture()?;
        Ok(Arc::new(crate::NativeCommittedSuccessorProjection::new(
            captured,
        )))
    }

    fn read_recorded_replacement_commit(
        &self,
        captured: &NativeReplacementCommitted,
    ) -> Result<OperationRecord> {
        let a = &captured.attempt;
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let (held, c) = self.try_replacement_capture_projection(None, |c| {
            let row = rows::by_record(c, &p.record)?;
            let mut scopes = admission::row_scopes(&row)?;
            if captured.audience.is_some() {
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    &row.record.conversation_id.clone().ok_or_else(invalid)?,
                    crate::AuthorityMode::Read,
                )?);
            }
            AuthorityScope::merged(&scopes)
        })?;
        let row = rows::by_record(&c, &p.record)?;
        admission::require_row(self, &held, &row)?;
        let old = a
            .recorded_observation(self, &c)?
            .ok_or_else(Error::forbidden)?;
        if old != captured.observation {
            return Err(conflict());
        }
        if let Some(audience) = &captured.audience {
            audience.require_recorded(&c, &a.effect)?;
        }
        Ok(row.record)
    }
    pub fn native_replacement_commit_uncertain(
        &self,
        captured: &NativeReplacementCommitUncertain,
    ) -> Result<OperationRecord> {
        self.record_replacement_commit(&captured.attempt, None, None, None, None)
    }
    /// Capture the commit's outcome. While the setup is held a known outcome
    /// is confirmed in memory and nothing is written: the switch-over records
    /// it. A lost outcome is client-visible, so it is written at once: the
    /// operation and its commit become unknown in one small transaction.
    /// Without the setup the rows already hold the commit; only an exact
    /// replay, or the known outcome of a commit written unknown, is accepted.
    fn record_replacement_commit(
        &self,
        a: &NativeReplacementCommitAttempt,
        observation: Option<&str>,
        audience: Option<&NativeReplacementAudienceCapture>,
        _diagnostics: Option<&super::projection::AdmissionCounters>,
        positive: Option<&NativeReplacementCommitted>,
    ) -> Result<OperationRecord> {
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let setup = &self.replacement_setup;
        if setup.step(&p.record, "commit").is_none() {
            return self.record_written_commit(a, observation, audience, positive);
        }
        let mode = match observation {
            Some(observation) => {
                let audience = audience.map(|a| a.commit_json()).transpose()?;
                let first = setup.confirm_commit(
                    &p.record,
                    &a.attempt,
                    &a.effect,
                    &a.expected,
                    observation,
                    audience.as_deref(),
                )?;
                if first {
                    "confirmed"
                } else {
                    "replayed"
                }
            }
            None => {
                let step = setup
                    .step(&p.record, "commit")
                    .ok_or_else(Error::forbidden)?;
                if step.attempt != a.attempt
                    || step.effect != a.effect
                    || step.expected != a.expected
                {
                    return Err(Error::forbidden());
                }
                if step.observation.is_some() {
                    return Err(conflict());
                }
                setup.mark_unknown(&p.record, "commit", &a.attempt, &a.effect);
                return self.write_lost_commit(a);
            }
        };
        tracing::debug!(target:"connect_store::native_commit_capture",record=%p.record,
            mode, "Replacement Commit capture held in memory");
        let c = self.try_connection()?;
        Ok(rows::by_record(&c, &p.record)?.record)
    }
}

impl Store {
    /// The commit's result was lost: write the allocation and start it
    /// followed, the commit effect and step unknown, and the operation
    /// unknown, in one transaction. The rows then answer every reader.
    fn write_lost_commit(&self, a: &NativeReplacementCommitAttempt) -> Result<OperationRecord> {
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        let setup = &self.replacement_setup;
        let (held, mut c) = self.try_replacement_capture_projection(None, |c| {
            AuthorityScope::merged(&admission::mutation_row_scopes(&rows::by_record(
                c, &p.record,
            )?)?)
        })?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &p.record)?;
        if !self.authority_covers(&held, &admission::mutation_row_scopes(&row)?) {
            return Err(Error::new(
                "authority-busy",
                "Lost commit outcome requires its operation writer",
            ));
        }
        if row.record.state != OperationState::Preparing {
            return Err(conflict());
        }
        let held_steps = ["allocate", "start"]
            .into_iter()
            .map(|phase| {
                setup
                    .step(&p.record, phase)
                    .filter(|step| !step.unknown && step.observation.is_some())
                    .map(|step| (phase, step))
                    .ok_or_else(Error::forbidden)
            })
            .collect::<Result<Vec<_>>>()?;
        let custody = crate::transitions::native_replacements::setup_steps::write_confirmed_setup(
            &tx,
            &p.record,
            &held_steps,
            crate::protected_sdp::parent::Purpose::Uncertain,
        )?;
        tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation,observation_json) VALUES(?1,?2,'native-replacement-commit',?1,'none','unknown',1,1,?3)",params![a.effect,p.record,a.expected]).map_err(|_|Error::storage())?;
        tx.execute("INSERT INTO native_replacement_steps(operation_record_id,phase,attempt_id,effect_id,started) VALUES(?1,'commit',?2,?3,1)",params![p.record,a.attempt,a.effect]).map_err(|_|Error::storage())?;
        tx.execute(
            "UPDATE operations SET state='unknown' WHERE record_id=?1 AND state='preparing'",
            [&p.record],
        )
        .map_err(|_| Error::storage())?;
        workers::invalidate(&tx, &p.record)?;
        native_handoffs::touch(&tx, &p.record, self)?;
        let record = rows::by_record(&tx, &p.record)?.record;
        // Capture uncertainty even if the original physical lease has
        // expired. A later worker cannot submit another attempt.
        crate::protected_sdp::parent::commit(self, tx, custody, i64::MAX)?;
        setup.end(&p.record);
        Ok(record)
    }

    /// The commit is in its rows: either the switch-over wrote it confirmed,
    /// or its result was lost and written unknown. An exact replay reads it;
    /// a known outcome of a lost commit is recorded once, as before.
    fn record_written_commit(
        &self,
        a: &NativeReplacementCommitAttempt,
        observation: Option<&str>,
        audience: Option<&NativeReplacementAudienceCapture>,
        positive: Option<&NativeReplacementCommitted>,
    ) -> Result<OperationRecord> {
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        let state = {
            let c = self.try_connection()?;
            let state: Option<(Option<String>, String)> = c.query_row("SELECT s.observation_json,e.state FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='commit' JOIN current_native_effects e ON e.id=s.effect_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.started=1 AND e.observation_json=?7",params![p.record,p.runtime,p.reservation,p.hash,a.attempt,a.effect,a.expected],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
            let (old, state) = state.ok_or_else(Error::forbidden)?;
            match (old, observation) {
                (Some(_), _) => None,
                (None, None) if state == "unknown" => {
                    return Ok(rows::by_record(&c, &p.record)?.record)
                }
                (None, Some(_)) if state == "unknown" => Some(()),
                _ => return Err(conflict()),
            }
        };
        let (Some(()), Some(observation)) = (state, observation) else {
            return match positive {
                Some(capture) => self.read_recorded_replacement_commit(capture),
                None => Err(conflict()),
            };
        };
        let (held, mut c) = self.try_replacement_capture_projection(None, |c| {
            let row = rows::by_record(c, &p.record)?;
            let mut scopes = admission::mutation_row_scopes(&row)?;
            if audience.is_some() {
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    &row.record.conversation_id.clone().ok_or_else(invalid)?,
                    crate::AuthorityMode::Write,
                )?);
            }
            AuthorityScope::merged(&scopes)
        })?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &p.record)?;
        if !self.authority_covers(&held, &admission::mutation_row_scopes(&row)?) {
            return Err(Error::new(
                "authority-busy",
                "Commit capture requires its operation writer",
            ));
        }
        let changed = tx.execute("UPDATE native_replacement_steps SET observation_json=?2 WHERE operation_record_id=?1 AND phase='commit' AND observation_json IS NULL",params![p.record,observation]).map_err(|_|Error::storage())?;
        if changed != 1 {
            return Err(conflict());
        }
        tx.execute(
            "UPDATE operation_effects SET state='confirmed' WHERE id=?1 AND state='unknown'",
            [&a.effect],
        )
        .map_err(|_| Error::storage())?;
        if let Some(audience) = audience {
            audience.record(&tx, self, &a.effect)?;
        }
        native_handoffs::touch(&tx, &p.record, self)?;
        let record = rows::by_record(&tx, &p.record)?.record;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(record)
    }
}

struct ScopedPublicationHint {
    reads: Vec<AuthorityScope>,
    until: i64,
}
enum PublicationAttempt {
    Applied(Option<Arc<crate::NativeMediaOrigin>>),
    NeedsBroad,
}
enum ActivationObservation<'a> {
    Installed(&'a dyn crate::NativeReplacementInstallationObservation),
    Stopped(&'a dyn crate::NativeOfferRuntimeObservation),
}
impl ActivationObservation<'_> {
    fn stopped(&self) -> bool {
        matches!(self, Self::Stopped(_))
    }
    fn require(
        &self,
        activation: Option<&crate::NativeReplacementActivation>,
        core: &str,
        generation: u64,
    ) -> Result<Option<Box<dyn crate::NativeReplacementInstallationGuard + '_>>> {
        match self {
            Self::Installed(observation) => {
                return observation
                    .hold_installed(activation.ok_or_else(Error::forbidden)?)?
                    .map(Some)
                    .ok_or_else(|| {
                        Error::new("authority-busy", "Exact replacement entry is not installed")
                    });
            }
            Self::Stopped(observation) => {
                let expected = crate::NativeOfferObservation::Retired {
                    runtime_connection_id: core.into(),
                    generation,
                };
                if observation.observe()? != expected {
                    return Err(Error::forbidden());
                }
            }
        }
        Ok(None)
    }
}

impl Store {
    /// Project a captured physical commit atomically. Retries write metadata
    /// only, even after the old route's cleanup, cancellation or revocation.
    pub fn project_native_replacement_committed(
        &self,
        captured: &NativeReplacementCommitted,
        installed: &dyn crate::NativeReplacementInstallationObservation,
    ) -> Result<Arc<crate::NativeMediaOrigin>> {
        self.project_replacement_activation(captured, ActivationObservation::Installed(installed))
    }

    /// A known physical move whose new route stopped before activation is still
    /// recorded exactly once. Emit retirement, never false public readiness.
    pub fn project_native_replacement_stopped(
        &self,
        captured: &NativeReplacementCommitted,
        absent: &dyn crate::NativeOfferRuntimeObservation,
    ) -> Result<Arc<crate::NativeMediaOrigin>> {
        self.project_replacement_activation(captured, ActivationObservation::Stopped(absent))
    }

    fn project_replacement_activation(
        &self,
        captured: &NativeReplacementCommitted,
        observation: ActivationObservation<'_>,
    ) -> Result<Arc<crate::NativeMediaOrigin>> {
        let p = &captured
            .attempt
            .origin
            .started
            .attempt
            .allocated
            .attempt
            .prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let projection = Projection::from_capture(captured)?;
        self.project_replacement_metadata(&projection, Some(captured), observation)?
            .ok_or_else(Error::forbidden)
    }

    // A successor can settle immutable historical facts only as stopped. It
    // cannot construct the sealed activation context or return a media origin.
    fn project_replacement_metadata(
        &self,
        p: &Projection,
        live: Option<&NativeReplacementCommitted>,
        observation: ActivationObservation<'_>,
    ) -> Result<Option<Arc<crate::NativeMediaOrigin>>> {
        let owner = self.require_runtime_owner()?;
        let stopped = observation.stopped();
        if live.is_none() && (!stopped || p.runtime == self.runtime_epoch()) {
            return Err(Error::forbidden());
        }
        let activation = live.map(NativeReplacementCommitted::activation);
        drop(observation.require(
            activation.map(AsRef::as_ref),
            &p.facts.target.runtime_connection_id,
            p.facts.target.connection.generation,
        )?);
        if !owner.current() {
            return Err(Error::forbidden());
        }
        // Effect-free expensive fact preview occurs before the unchanged five
        // millisecond SQL/file admission budget. It supplies only a footprint
        // hint; the sealed witness repeats all facts in the actual Write TX.
        let (hint, mut remaining) = if let Some(captured) =
            live.filter(|_| !stopped && p.facts.private_successor.is_none())
        {
            self.try_replacement_metadata_preview(
                Some(&captured.activation_diagnostics),
                |c| {
            let current:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_operations o JOIN native_replacements n ON n.operation_record_id=o.record_id WHERE o.record_id=?1 AND o.state='preparing' AND o.cancel_requested=0 AND o.tombstoned=0 AND o.expires_at>?2 AND n.expires_at>?2 AND n.runtime_epoch=?3 AND NOT EXISTS(SELECT 1 FROM current_native_connections WHERE id=n.candidate_connection_id) AND NOT EXISTS(SELECT 1 FROM native_replacement_candidates claim WHERE claim.operation_record_id=o.record_id OR claim.candidate_connection_id=n.candidate_connection_id))",params![p.record,crate::now(),self.runtime_epoch()],|r|r.get(0)).map_err(|_|Error::storage())?;
            if !current
                || !matches!(
                    captured
                        .attempt
                        .origin
                        .started
                        .attempt
                        .allocated
                        .attempt
                        .prepared
                        .selection
                        .source(),
                    crate::NativeReplacementSourceOrigin::Native(_)
                )
            {
                Ok(None)
            } else {
                match captured.final_ready_continuation_authority(self, c, None) {
                    Ok((reads, until)) => Ok(Some(ScopedPublicationHint { reads, until })),
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "forbidden" | "unauthorized" | "conflict" | "not-ready"
                        ) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
                },
            ).map(|(hint, remaining)| (hint, Some(remaining)))?
        } else {
            (None, None)
        };
        if let Some(hint) = hint {
            match self.project_replacement_metadata_in(
                p,
                live,
                &observation,
                Some(&hint),
                remaining.take(),
            )? {
                PublicationAttempt::Applied(origin) => return Ok(origin),
                PublicationAttempt::NeedsBroad => {}
            }
        }
        match self.project_replacement_metadata_in(p, live, &observation, None, remaining)? {
            PublicationAttempt::Applied(origin) => Ok(origin),
            PublicationAttempt::NeedsBroad => Err(Error::forbidden()),
        }
    }
    fn project_replacement_metadata_in(
        &self,
        p: &Projection,
        live: Option<&NativeReplacementCommitted>,
        observation: &ActivationObservation<'_>,
        hint: Option<&ScopedPublicationHint>,
        remaining: Option<std::time::Duration>,
    ) -> Result<PublicationAttempt> {
        let owner = self.require_runtime_owner()?;
        let stopped = observation.stopped();
        if live.is_none() && (!stopped || p.runtime == self.runtime_epoch()) {
            return Err(Error::forbidden());
        }
        let activation = live.map(NativeReplacementCommitted::activation);
        let target = &p.facts.target;
        let (held, mut c) = self.try_replacement_immediate_projection(
            live.map(|capture| &capture.activation_diagnostics),
            remaining,
            |c| {
                let row = rows::by_record(c, &p.record)?;
                let mut scopes = admission::row_scopes(&row)?;
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    &target.connection.conversation_id,
                    if hint.is_some() {
                        crate::AuthorityMode::Read
                    } else {
                        crate::AuthorityMode::Write
                    },
                )?);
                if let Some(hint) = hint {
                    scopes.extend(hint.reads.iter().cloned());
                    scopes.extend([
                        AuthorityScope::connection(
                            row.record.connection_id.as_deref().ok_or_else(invalid)?,
                            crate::AuthorityMode::Write,
                        )?,
                        AuthorityScope::connection(
                            &target.connection.connection_id,
                            crate::AuthorityMode::Read,
                        )?,
                        AuthorityScope::record(&p.record, crate::AuthorityMode::Write)?,
                    ]);
                }
                AuthorityScope::merged(&scopes)
            },
        )?;
        let mut timing = super::projection::TransactionTiming::new(
            live.map(|capture| &capture.activation_diagnostics),
        );
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let tx = connect_durable::MovementTransaction::new(tx);
        timing.body();
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-body-start");
        let row = rows::by_record(&tx, &p.record)?;
        admission::require_row(self, &held, &row)?;
        // Held in memory until this switch-over writes it; else its rows.
        let exact = match self.replacement_setup.step(&p.record, "commit") {
            Some(step) => step.confirmed(&p.attempt, &p.effect, &p.expected, &p.observation),
            None => tx.query_row("SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='commit' JOIN current_native_effects e ON e.id=s.effect_id AND e.state='confirmed' WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.started=1 AND s.observation_json=?7 AND e.observation_json=?8)",params![p.record,p.runtime,p.reservation,p.hash,p.attempt,p.effect,p.observation,p.expected],|r|r.get(0)).map_err(|_| Error::storage())?,
        };
        if !exact {
            return Err(Error::forbidden());
        }
        // The fresh permission check, once, inside the final transaction: the
        // moving device's credential, delegation, device and membership are
        // still current. It reads only; refused, nothing is committed. A
        // completed switch-over replays without it, as before.
        // Only a switch-over to Ready rechecks the actor: a stopped candidate
        // settles the known move without granting anything.
        if let Some(captured) =
            live.filter(|_| !stopped && row.record.state != OperationState::Completed)
        {
            let mut binding = captured.attempt.origin.started.attempt.request.clone();
            binding.command = crate::PeerCommand::Binding;
            let (meta, _, _, _) = crate::peer_authority::checked(self, &tx, &binding)?;
            let member = crate::audience::member(
                &tx,
                &meta.actor.identity_id,
                &target.connection.conversation_id,
                true,
            )?;
            if member.participant_id != target.connection.participant_id
                || member.membership_epoch != target.connection.membership_epoch
            {
                return Err(Error::forbidden());
            }
            // And the operator who asked for the move may still ask for it.
            let credential = &captured
                .attempt
                .origin
                .started
                .attempt
                .allocated
                .attempt
                .prepared
                .selection
                .origin
                .credential;
            let operator = crate::identity::actor_from_connection(&tx, credential)?;
            operator.require("connection.replace")?;
            crate::transitions::authority::read(&tx, &operator, &row)?;
        }
        let descriptor: serde_json::Value =
            serde_json::from_str(&p.descriptor).map_err(|_| Error::storage())?;
        let intent: connect_protocol::connection_control::OfferIntent =
            serde_json::from_value(descriptor["intent"].clone()).map_err(|_| Error::storage())?;
        let public_key = serde_json::from_value(descriptor["public_key"].clone())
            .map_err(|_| Error::storage())?;
        if row.record.state == OperationState::Completed {
            if let Some(captured) = live {
                super::super::super::public_video::require_completed_public_video(
                    self,
                    &tx,
                    &captured
                        .attempt
                        .origin
                        .started
                        .attempt
                        .allocated
                        .attempt
                        .prepared,
                    stopped,
                    captured.attempt.private_successor.is_some(),
                )?;
            }
            if row
                .record
                .result
                .as_ref()
                .and_then(|r| r["activation_state"].as_str())
                != Some(if stopped { "stopped" } else { "ready" })
            {
                return Err(conflict());
            }
            self.replacement_setup.end(&p.record);
            if stopped {
                drop(tx);
                timing.unchanged();
                return Ok(PublicationAttempt::Applied(
                    live.map(|capture| capture.activation().origin().clone()),
                ));
            }
            let origin = self.replacement_established_origin(
                &tx,
                &p.record,
                live.ok_or_else(Error::forbidden)?
                    .attempt
                    .origin
                    .started
                    .attempt
                    .request
                    .clone(),
                intent,
                public_key,
            )?;
            drop(tx);
            timing.unchanged();
            return Ok(PublicationAttempt::Applied(Some(origin)));
        }
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        if !stopped {
            self.require_native_replacement_activation(
                &tx,
                activation.ok_or_else(Error::forbidden)?,
            )?;
        }
        let saved: serde_json::Value = tx
            .query_row(
                "SELECT plan_json FROM native_replacements WHERE operation_record_id=?1",
                [&p.record],
                |r| r.get::<_, String>(0),
            )
            .map_err(|_| Error::storage())
            .and_then(|v| serde_json::from_str(&v).map_err(|_| Error::storage()))?;
        let source = row.record.connection_id.as_ref().ok_or_else(invalid)?;
        let recorded_at = crate::now();
        let current_revision =
            crate::runtime_membership::adapters::live(&tx, &target.connection.session_id)?
                .session
                .topology_revision;
        let topology_revision = current_revision
            .checked_add(1)
            .filter(|v| *v < 9_007_199_254_740_991)
            .ok_or_else(conflict)?;
        let retained_connection_id = rows::request(&row)?.intent.retained().to_owned();
        let result = scoped_mutation::publication_result(
            p,
            source,
            &retained_connection_id,
            topology_revision,
            stopped,
        )?;
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-root-activation-result");
        let mut scoped_until = None;
        let permit = if let Some(hint) = hint {
            let captured = live.ok_or_else(Error::forbidden)?;
            let ready: serde_json::Value =
                serde_json::from_str(&p.observation).map_err(|_| Error::storage())?;
            let resolved = self
                .authority_writer_boundary
                .native_final_ready_mutation_ledger(
                    self,
                    &tx,
                    &held,
                    captured,
                    crate::authority_writer_boundary::phase_ledger::scoped::ReadyPlanInputs {
                        descriptor: descriptor.clone(),
                        intent: intent.clone(),
                        readiness: ready["readiness"].to_string(),
                        result: result.clone(),
                        topology: topology_revision,
                        recorded_at,
                        hint_until: hint.until,
                    },
                )?;
            let Some((permit, until)) = resolved else {
                return Ok(PublicationAttempt::NeedsBroad);
            };
            scoped_until = Some(until);
            Some(permit)
        } else {
            None
        };
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-permit-returned");
        // The immutable lifetime triggers bind the actual captured admission
        // before its retirement fence. These intermediate rows stay inside this
        // transaction, behind its complete authority writer: the stopped path
        // retires them before journal emission or commit, so no reader sees Ready.
        // The commit's audience capture, derived before this transaction
        // writes the candidate or retires the source; recorded at the switch-over.
        let mut final_audience = live
            .filter(|captured| captured.audience.is_some())
            .map(|captured| captured.final_ready_audience(self, &tx));
        // The switch-over: the allocation, start and commit held in memory,
        // already confirmed, written first; the candidate's ownership guards
        // require the recorded commit.
        let setup = crate::transitions::native_replacements::setup_steps::setup_for_switch_over(
            self, &p.record,
        )?;
        let custody = crate::transitions::native_replacements::setup_steps::write_confirmed_setup(
            &tx,
            &p.record,
            &setup,
            crate::protected_sdp::parent::Purpose::Setup,
        )?;
        let _protected_projection = custody.as_ref().map(|v| v.projection()).transpose()?;
        let state = "ready";
        let generation = target.connection.generation;
        let observed_runtime = Some(p.runtime.as_str());
        let observed_at = Some(recorded_at);
        let ready: serde_json::Value =
            serde_json::from_str(&p.observation).map_err(|_| Error::storage())?;
        let readiness = Some(ready["readiness"].to_string());
        let offer =
            crate::protected_sdp::replacement::destination(&tx, &target.identity_id, &intent)?;
        let recipients: Vec<String> =
            serde_json::from_str(&p.facts.resources).map_err(|_| Error::storage())?;
        if !crate::conversations::capacity(&tx, 1 + 2 * recipients.len() as u64, 0, self)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Replacement lifecycle journal capacity exhausted",
            ));
        }
        let claim: Option<String> = tx
            .query_row(
                "SELECT claim_json FROM native_replacement_candidates WHERE operation_record_id=?1",
                [&p.record],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?;
        if let Some(claim) = claim {
            let claim: serde_json::Value =
                serde_json::from_str(&claim).map_err(|_| Error::storage())?;
            let changed=tx.execute("UPDATE connections SET generation=?2,replaces=?3,state=?13,revision=revision+1,observed_runtime_id=?4,observed_at=?5,readiness_json=?6 WHERE id=?1 AND session_id=?7 AND participant_id=?8 AND membership_epoch=?9 AND identity_id=?10 AND endpoint_id=?11 AND state='retired' AND generation=?12+1 AND observed_runtime_id IS NULL AND readiness_json IS NULL",params![target.connection.connection_id,generation,source,observed_runtime,observed_at,readiness,target.connection.session_id,target.connection.participant_id,target.connection.membership_epoch,target.identity_id,target.connection.endpoint_id,claim["generation"].as_u64().ok_or_else(invalid)?,state]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(conflict());
            }
            let changed=tx.execute("UPDATE connection_offers SET runtime_connection_id=?2,operation_id=?3,credential_id=?4,offer_json=?5,created_at=?6 WHERE connection_id=?1 AND runtime_connection_id=?7 AND operation_id=?8 AND credential_id=?9",params![target.connection.connection_id,target.runtime_connection_id,intent.operation_id,descriptor["credential_id"].as_str().ok_or_else(invalid)?,offer.to_string(),recorded_at,claim["core"].as_str().ok_or_else(invalid)?,claim["operation"].as_str().ok_or_else(invalid)?,claim["credential"].as_str().ok_or_else(invalid)?]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(conflict());
            }
        } else {
            // Successor startup first fences the old epoch and then confirms
            // retirement, so its terminal source can advance more than once.
            // Only the exact original retired lifetime and unchanged physical
            // mapping can supply historical lineage; a newer live source cannot.
            self.require_unclaimed_name(&tx, &target.connection.connection_id)?;
            tx.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,replaces,state,revision,observed_runtime_id,observed_at,readiness_json) SELECT ?1,?2,?3,?4,?5,tenant_id,?6,?7,id,?13,1,?8,?9,?10 FROM current_native_connections AS connections WHERE id=?11 AND (generation BETWEEN ?12 AND ?12+1 OR (?14 AND state='retired' AND generation>?12 AND observed_runtime_id IS NULL AND readiness_json IS NULL AND EXISTS(SELECT 1 FROM current_native_lifetimes l JOIN current_native_offers m ON m.connection_id=l.connection_id WHERE l.connection_id=connections.id AND l.generation=?12 AND l.runtime_epoch=?15 AND l.retired=1 AND m.runtime_connection_id=?16)))",params![target.connection.connection_id,target.connection.session_id,target.connection.participant_id,target.connection.membership_epoch,target.identity_id,target.connection.endpoint_id,generation,observed_runtime,observed_at,readiness,source,saved["source_generation"].as_u64().ok_or_else(invalid)?,state,live.is_none() && stopped,p.runtime,ready["movement"]["source"].as_str().ok_or_else(invalid)?]).map_err(|_| Error::storage())?;
            tx.execute("INSERT INTO connection_offers(connection_id,runtime_connection_id,operation_id,credential_id,offer_json,created_at) VALUES(?1,?2,?3,?4,?5,?6)",params![target.connection.connection_id,target.runtime_connection_id,intent.operation_id,descriptor["credential_id"].as_str().ok_or_else(invalid)?,offer.to_string(),recorded_at]).map_err(|_| Error::storage())?;
        }
        let old_retired: bool = tx
            .query_row(
                "SELECT state='retired' FROM current_native_connections WHERE id=?1",
                [source],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        // Never touch the retained peer. Old cleanup may already have recorded
        // this exact retirement while the captured result awaited projection.
        tx.execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1 AND retired=0",
            [source],
        )
        .map_err(|_| Error::storage())?;
        tx.execute("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE id=?1 AND generation=?2 AND state!='retired'",params![source,saved["source_generation"].as_u64().ok_or_else(invalid)?]).map_err(|_| Error::storage())?;
        // The physical effect already happened under its original revision
        // fence. Later metadata mutations cannot erase it or cause replay.

        let pending = self.stage_confirmed_topology_with_custody(
            &tx,
            &row.record,
            &row.owner,
            current_revision,
            None,
            None,
            custody,
        )?;
        // The switch-over's audience capture, after the candidate writes.
        if let Some(audience) = live.and_then(|captured| captured.audience.as_ref()) {
            match final_audience.take().ok_or_else(Error::forbidden)? {
                Ok(Some(exact)) => {
                    tx.execute("INSERT INTO native_replacement_audiences(operation_record_id,phase,effect_id,runtime_epoch,capture_json) VALUES(?1,'commit',?2,?3,?4)",params![p.record,p.effect,p.runtime,exact.json]).map_err(|_|Error::storage())?;
                    for (id, before, after) in &exact.connections {
                        let changed = tx
                            .execute(
                                "UPDATE connections SET readiness_json=?3 WHERE id=?1 AND readiness_json=?2",
                                params![id, before, after],
                            )
                            .map_err(|_| Error::storage())?;
                        if changed != 1 {
                            return Err(conflict());
                        }
                    }
                }
                Ok(None) => return Err(Error::forbidden()),
                // Claimed, existing or retired slots: the broad writer
                // records it as the original capture writer did.
                Err(error) if hint.is_none() && error.code == "forbidden" => {
                    audience.record(&tx, self, &p.effect)?;
                }
                Err(error) => return Err(error),
            }
        }
        // One update completes the operation, releases its worker and
        // touches its revision; its event follows the lifecycle check below.
        let completed = tx
            .execute(
                "UPDATE operations SET state='completed',result_json=?2,lease_owner=NULL,lease_expires_at=NULL,worker_runtime=NULL,worker_generation=MIN(worker_generation+1,9007199254740991),revision=revision+1,updated_at=?3 WHERE record_id=?1 AND revision<9007199254740990",
                params![p.record, result.to_string(), recorded_at],
            )
        .map_err(|_error| {
            #[cfg(feature = "test-support")]
            if let rusqlite::Error::SqliteFailure(code, _) = &_error {
                tracing::debug!(
                    target: "connect_store::replacement_terminal_sql",
                    operation_record = p.record.as_str(),
                    sqlite_extended_code = code.extended_code,
                    "Original replacement completion UPDATE failed"
                );
            }
            Error::storage()
        })?;
        if completed != 1 {
            return Err(conflict());
        }
        tx.execute("INSERT INTO native_replacement_lifetimes(operation_record_id,credential_id,key_id,device_id,endpoint_id,participant_id,membership_epoch,generation,resources_json,source_expires_at,attempt_runtime,attempt_id,effect_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",params![p.record,descriptor["credential_id"].as_str().ok_or_else(invalid)?,descriptor["key_id"].as_str().ok_or_else(invalid)?,target.device_id,target.connection.endpoint_id,target.connection.participant_id,target.connection.membership_epoch,target.connection.generation,p.facts.resources,p.facts.source_expires_at,p.runtime,p.attempt,p.effect]).map_err(|_| Error::storage())?;
        tx.execute("INSERT INTO native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation,retired) VALUES(?1,?2,?3,?4,?5)",params![p.record,target.connection.connection_id,p.runtime,target.connection.generation,stopped]).map_err(|_| Error::storage())?;
        if !stopped {
            if let Some(lineage) = &p.facts.private_successor {
                // New rows remain invisible under this full writer until the
                // installed exact Core owner publishes the same transaction.
                // Recheck the new physical private pair, never the retired
                // predecessor or its historical execution credential.
                crate::connection_control::private_consultation::replacement_lineage::require_published(self,&tx,lineage,&held)?;
            }
        }
        if stopped {
            let changed = tx.execute(
                "UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE id=?1 AND generation=?2 AND state='ready'",
                params![target.connection.connection_id, generation],
            ).map_err(|_| Error::storage())?;
            if changed != 1 {
                return Err(conflict());
            }
        }
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-main-dml");
        if hint.is_some()
            && !crate::session_participant_lifecycle::reconcile_is_unchanged(
                &tx,
                self,
                &target.connection.session_id,
            )?
        {
            return Ok(PublicationAttempt::NeedsBroad);
        }
        // Its journal capacity was reserved with the connection events above;
        // on the scoped path the session reconcile above is unchanged, so no
        // other event came between.
        if hint.is_some() {
            native_handoffs::event_reserved(&tx, &p.record, self)?;
        } else {
            native_handoffs::event(&tx, &p.record, self)?;
        }
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-lifecycle-and-touch");
        for connection in [source.as_str(), target.connection.connection_id.as_str()] {
            if connection == source && old_retired {
                continue;
            }
            let value=tx.query_row("SELECT n.id,n.session_id,n.participant_id,n.membership_epoch,n.endpoint_id,e.device_id,n.generation,n.revision,n.state,n.replaces,json_set(n.readiness_json,'$.stream_revision',connect_observed_stream_v1(n.id,n.generation,n.observed_runtime_id,json_extract(n.readiness_json,'$.stream_revision'))),n.observed_runtime_id FROM current_native_connections n JOIN endpoints e ON e.id=n.endpoint_id WHERE n.id=?1",[connection],|r|Ok(connect_protocol::events::ConnectionState{connection_id:r.get(0)?,session_id:r.get(1)?,participant_id:r.get(2)?,membership_epoch:r.get(3)?,endpoint_id:r.get(4)?,device_id:r.get(5)?,generation:r.get(6)?,revision:r.get(7)?,state:r.get(8)?,replaces:r.get(9)?,stream_revision:crate::events::stream_revision(r.get(8)?,r.get(10)?,r.get(11)?)?})).map_err(|_| Error::storage())?;
            let mut rows = Vec::new();
            for recipient in &recipients {
                let mut data = serde_json::json!({"source_kind":"session","source_id":value.session_id,"session_id":value.session_id,"connection_id":value.connection_id,"participant_id":value.participant_id,"identity_id":target.identity_id,"connection":value});
                if recipient == &row.owner {
                    data["operation_id"] = serde_json::json!(row.record.operation_id);
                }
                rows.push(crate::journal_append::JournalRow { operation_record_id: Some(&p.record), resource_revision: Some(value.revision), data_json: Some(data.to_string()), source_json: Some(serde_json::json!({"kind":"connect-native-runtime","correlation_id":value.connection_id}).to_string()), ..crate::journal_append::JournalRow::new(format!("evt_{}",uuid::Uuid::new_v4().simple()), recipient, row.record.conversation_id.as_deref().ok_or_else(Error::storage)?, if connection==source || stopped {"connection_retired"}else{"connection_ready"}) });
            }
            crate::journal_append::append_all(&tx, &rows)?;
        }
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-journal");
        let origin = if stopped {
            live.map(|capture| capture.activation().origin().clone())
        } else {
            Some(
                self.replacement_established_origin(
                    &tx,
                    &p.record,
                    live.ok_or_else(Error::forbidden)?
                        .attempt
                        .origin
                        .started
                        .attempt
                        .request
                        .clone(),
                    intent,
                    public_key,
                )?,
            )
        };
        if stopped {
            crate::session_participant_lifecycle::reconcile(
                &tx,
                self,
                &target.connection.conversation_id,
                &target.connection.session_id,
                None,
            )?;
        }
        // Acquire only after Store authority/SQL work. Keep this local entry
        // custody through commit; no await or authority acquisition follows it.
        let installation = observation.require(
            activation.map(AsRef::as_ref),
            &target.runtime_connection_id,
            target.connection.generation,
        )?;
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-origin-and-installed-owner");
        // Release this &tx-borrowing publication permit before the optional
        // exact Activated metadata append (which uses its own narrow permit).
        // The Unit still pins the full proof and scalar cutoff; the SAME
        // installed owner spans that append and the final COMMIT callback.
        drop(permit);
        if !stopped {
            let installed = installation.as_ref().ok_or_else(Error::forbidden)?;
            let captured = live.ok_or_else(Error::forbidden)?;
            // Opted-in Activated is the SAME final transaction, not a later
            // post-Completed append. No-intent path is an effect-free no-op.
            super::super::super::public_video::append_activated_in_publication(
                self,
                &tx,
                &held,
                &captured
                    .attempt
                    .origin
                    .started
                    .attempt
                    .allocated
                    .attempt
                    .prepared,
                installed.as_ref(),
                captured.attempt.private_successor.is_some(),
            )?;
        }
        let successful_commit = std::cell::Cell::new(false);
        let commit: Box<dyn FnOnce() -> Result<()> + '_> = Box::new(|| {
            if !owner.current() {
                return Err(Error::forbidden());
            }
            if scoped_until.is_some_and(|until| crate::now() >= until) {
                return Err(Error::forbidden());
            }
            #[cfg(test)]
            crate::scoped_phase_timing::mark("publication-before-commit");
            timing.committing();
            pending.commit(tx, || successful_commit.set(true))?;
            Ok(())
        });
        let published = if let Some(installation) = installation.as_ref() {
            installation.publish(commit)
        } else {
            commit()
        };
        // The rows now hold what memory held: readers use them from here on.
        if successful_commit.get() {
            self.replacement_setup.end(&p.record);
        }
        published?;
        // Success is actual durable SQL, not merely publish returning Ok.
        // Failure after commit is recoverable uncertainty over SAME movement;
        // callers must never repeat its original physical effect.
        if !successful_commit.get() {
            return Err(Error::storage());
        }
        timing.committed();
        #[cfg(test)]
        crate::scoped_phase_timing::mark("publication-committed");
        drop(installation);
        tracing::debug!(target:"connect_store::native_commit_capture",record=%p.record,
            mode=if hint.is_some(){"scoped-writer"}else{"broad-writer"},"Final replacement metadata publication committed");
        Ok(PublicationAttempt::Applied(origin))
    }
}

impl NativeReplacementCommitted {
    /// Exact QUIC endpoints and the complete public audience required by the
    /// existing successor projection. The service separately verifies the
    /// actual Core public activation boundary before selecting this path.
    pub fn supports_native_quic_successor_projection(&self) -> bool {
        self.require_public_successor_capture().is_ok()
            && self.attempt.target.offer["substrate"] == "quic"
            && self
                .attempt
                .origin
                .started
                .attempt
                .allocated
                .attempt
                .prepared
                .selection
                .source()
                .is_quic()
    }

    fn require_public_successor_capture(&self) -> Result<&NativeReplacementAudienceCapture> {
        let a = &self.attempt;
        let audience = self.audience.as_ref().ok_or_else(Error::forbidden)?;
        if a.private_successor.is_some()
            || audience.is_candidate_only()
            || a.target.private_consultation.is_some()
            || a.target.handoff_preparation
        {
            return Err(Error::forbidden());
        }
        Ok(audience)
    }

    /// Same-Unit historical binding plus live root/lifetime classification. The
    /// bool chooses fresh ordinary facts; it is never a media authorization.
    pub(crate) fn require_committed_successor_projection(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<bool> {
        let a = &self.attempt;
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        local_owner(store, &p.owner, &p.runtime)?;
        let audience = self.require_public_successor_capture()?;
        // Held in memory until the switch-over: the exact capture and audience
        // there, with the operation still preparing and no lifetime yet.
        if let Some(step) = store.replacement_setup.step(&p.record, "commit") {
            let audience = audience.commit_json()?;
            let preparing: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN current_native_operations o ON o.record_id=n.operation_record_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND n.candidate_connection_id=?5 AND n.candidate_runtime_id=?6 AND n.generation=?7 AND o.cancel_requested=0 AND o.tombstoned=0 AND o.state='preparing' AND NOT EXISTS(SELECT 1 FROM native_replacement_lifetimes l WHERE l.operation_record_id=o.record_id))",
                params![p.record,p.runtime,p.reservation,p.hash,a.target.connection.connection_id,a.target.runtime_connection_id,a.target.connection.generation],
                |row| row.get(0),
            ).map_err(|_| Error::storage())?;
            if !preparing
                || !step.confirmed(&a.attempt, &a.effect, &a.expected, &self.observation)
                || store
                    .replacement_setup
                    .commit_audience(&p.record)
                    .as_deref()
                    != Some(audience.as_str())
            {
                return Err(Error::forbidden());
            }
            return Ok(false);
        }
        let state: Option<String> = c.query_row(
            "SELECT o.state FROM native_replacements n JOIN current_native_operations o ON o.record_id=n.operation_record_id JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='commit' JOIN current_native_effects e ON e.id=s.effect_id AND e.operation_record_id=o.record_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.started=1 AND s.observation_json=?7 AND e.provider='native-replacement-commit' AND e.correlation_key=e.id AND e.idempotency_mode='none' AND e.state='confirmed' AND e.attempt=1 AND e.submission_generation=1 AND e.provider_ref IS NULL AND e.compensates_effect_id IS NULL AND e.observation_json=?8 AND n.candidate_connection_id=?9 AND n.candidate_runtime_id=?10 AND n.generation=?11 AND o.cancel_requested=0 AND o.tombstoned=0 AND o.state IN ('preparing','completed')",
            params![p.record,p.runtime,p.reservation,p.hash,a.attempt,a.effect,self.observation,a.expected,a.target.connection.connection_id,a.target.runtime_connection_id,a.target.connection.generation],
            |row| row.get(0),
        ).optional().map_err(|_| Error::storage())?;
        let state = state.ok_or_else(Error::forbidden)?;
        audience.require_recorded(c, &a.effect)?;
        let ordinary: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM native_replacement_lifetimes l WHERE l.operation_record_id=?1 AND l.attempt_runtime=?2 AND l.attempt_id=?3 AND l.effect_id=?4 AND l.generation=?5)",
            params![p.record,p.runtime,a.attempt,a.effect,a.target.connection.generation],
            |row| row.get(0),
        ).map_err(|_| Error::storage())?;
        if (state == "completed") != ordinary {
            return Err(Error::forbidden());
        }
        // Pending keeps every existing deadline/role/member/endpoint check in
        // pending_facts. Ordinary runs the full normal facts/lifetime path;
        // neither branch copies the captured target as current permission.
        Ok(ordinary)
    }
}

impl NativeReplacementCommitted {
    /// Best-effort fixed-size diagnostics, not readiness or current authority.
    /// Read only after Store work returns; concurrent snapshots are not atomic.
    pub fn projection_diagnostics(&self) -> serde_json::Value {
        serde_json::json!({"format":"connect/replacement-projection-diagnostics/1",
            "capture":self.capture_diagnostics.snapshot(),
            "activation":self.activation_diagnostics.snapshot()})
    }

    /// The identical metadata survives physical capture; it confers no permission.
    pub fn activation(&self) -> &Arc<crate::NativeReplacementActivation> {
        &self.attempt.activation
    }

    pub fn with_audience_revisions(
        mut self,
        audience: NativeReplacementAudienceCapture,
    ) -> Result<Self> {
        let p = &self
            .attempt
            .origin
            .started
            .attempt
            .allocated
            .attempt
            .prepared;
        audience.require(&p.record, &p.runtime, "commit")?;
        let data: serde_json::Value =
            serde_json::from_str(&self.observation).map_err(|_| Error::storage())?;
        if audience.after(&self.attempt.target.runtime_connection_id)
            != data["readiness"]["stream_revision"].as_u64()
        {
            return Err(conflict());
        }
        self.audience = Some(audience);
        Ok(self)
    }
}

impl NativeReplacementCommitted {
    /// Only the exact current public continuation is unchanged by its Ready
    /// metadata projection. Old-source retirement stays an actual Writer; the
    /// candidate keeps a Reader so failed admission cannot revoke its packets.
    /// This is rederived by the sealed constructor, never trusted from preview.
    fn final_ready_continuation_authority(
        &self,
        store: &Store,
        c: &Connection,
        proof: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        let (mut required, until, _) = self.commit_ledger_authority_decision(store, c, proof)?;
        let (continuation, pending_until) =
            store.replacement_publication_continuation_scopes(c, self.activation())?;
        required.extend(continuation);
        Ok((AuthorityScope::merged(&required)?, until.min(pending_until)))
    }
    pub(crate) fn scoped_final_ready_facts(
        &self,
        store: &Store,
        c: &Connection,
        proof: &Arc<AuthorityGuardSet>,
    ) -> Result<crate::authority_writer_boundary::phase_ledger::scoped::WitnessFacts> {
        use crate::authority_writer_boundary::phase_ledger::scoped::WitnessFacts;
        let a = &self.attempt;
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        if a.private_successor.is_some()
            || !matches!(
                p.selection.source(),
                crate::NativeReplacementSourceOrigin::Native(_)
            )
        {
            return Err(Error::forbidden());
        }
        let absent:bool=c.query_row("SELECT NOT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1) AND NOT EXISTS(SELECT 1 FROM native_replacement_candidates WHERE operation_record_id=?2 OR candidate_connection_id=?1)",params![a.target.connection.connection_id,p.record],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !absent {
            return Err(Error::forbidden());
        }
        let (mut required, until) =
            self.final_ready_continuation_authority(store, c, Some(proof))?;
        let source = p
            .selection
            .origin
            .request()
            .connection_id
            .clone()
            .ok_or_else(Error::forbidden)?;
        required.extend([
            AuthorityScope::connection(&source, crate::AuthorityMode::Write)?,
            AuthorityScope::connection(
                &a.target.connection.connection_id,
                crate::AuthorityMode::Read,
            )?,
            AuthorityScope::record(&p.record, crate::AuthorityMode::Write)?,
        ]);
        Ok(WitnessFacts {
            record: p.record.clone(),
            runtime: p.runtime.clone(),
            source,
            candidate: Some(a.target.connection.connection_id.clone()),
            required: AuthorityScope::merged(&required)?,
            until: Some(until),
            attempt: Some(a.attempt.clone()),
            effect: Some(a.effect.clone()),
            expected: Some(a.expected.clone()),
            reservation: Some(p.reservation.clone()),
            digest: Some(p.hash.clone()),
        })
    }
}

impl NativeReplacementCommitted {
    /// Fixed read-only planner. Facts never escape the constructor call that
    /// freshly derives them; closed values remain subject to strict validation.
    pub(crate) fn scoped_final_ready_plan<'a>(
        &'a self,
        store: &Store,
        c: &Connection,
        facts: &crate::authority_writer_boundary::phase_ledger::scoped::WitnessFacts,
        inputs: crate::authority_writer_boundary::phase_ledger::scoped::ReadyPlanInputs,
    ) -> Result<crate::authority_writer_boundary::phase_ledger::scoped::Plan<'a>> {
        let p = Projection::from_capture(self)?;
        let until = facts
            .until
            .ok_or_else(Error::forbidden)?
            .min(inputs.hint_until);
        scoped_mutation::ready_plan(
            store,
            c,
            &p,
            self,
            facts.required.clone(),
            until,
            &inputs.descriptor,
            &inputs.intent,
            &inputs.readiness,
            &inputs.result,
            inputs.topology,
            inputs.recorded_at,
        )
    }
}

#[cfg(test)]
impl NativeReplacementCommitted {
    /// Actual closed production inputs assembled from the same captured state.
    pub(crate) fn scoped_ready_inputs_for_test(
        &self,
        c: &Connection,
        until: i64,
    ) -> Result<crate::authority_writer_boundary::phase_ledger::scoped::ReadyPlanInputs> {
        let p = Projection::from_capture(self)?;
        let descriptor: serde_json::Value =
            serde_json::from_str(&p.descriptor).map_err(|_| Error::storage())?;
        let intent =
            serde_json::from_value(descriptor["intent"].clone()).map_err(|_| Error::storage())?;
        let ready: serde_json::Value =
            serde_json::from_str(&p.observation).map_err(|_| Error::storage())?;
        let row = rows::by_record(c, &p.record)?;
        let source = row
            .record
            .connection_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let retained = rows::request(&row)?.intent.retained().to_owned();
        let topology =
            crate::runtime_membership::adapters::live(c, &p.facts.target.connection.session_id)?
                .session
                .topology_revision;
        let topology = topology
            .checked_add(1)
            .filter(|v| *v < 9_007_199_254_740_991)
            .ok_or_else(Error::forbidden)?;
        let result = scoped_mutation::publication_result(&p, source, &retained, topology, false)?;
        Ok(
            crate::authority_writer_boundary::phase_ledger::scoped::ReadyPlanInputs {
                descriptor,
                intent,
                readiness: ready["readiness"].to_string(),
                result,
                topology,
                recorded_at: crate::now(),
                hint_until: until,
            },
        )
    }
    /// The same production Ready plan, from this actual sealed capture and
    /// fresh supplied SQL/proof. No caller row/ID/JSON can mint provenance.
    pub(crate) fn scoped_ready_plan_for_test<'a>(
        &'a self,
        store: &Store,
        c: &Connection,
        proof: &Arc<AuthorityGuardSet>,
    ) -> Result<crate::authority_writer_boundary::phase_ledger::scoped::Plan<'a>> {
        let facts = self.scoped_final_ready_facts(store, c, proof)?;
        let inputs =
            self.scoped_ready_inputs_for_test(c, facts.until.ok_or_else(Error::forbidden)?)?;
        self.scoped_final_ready_plan(store, c, &facts, inputs)
    }
}
