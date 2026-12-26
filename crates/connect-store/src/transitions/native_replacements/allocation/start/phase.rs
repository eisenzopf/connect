//! Once-only local scene attachment, activation and actual readiness observations.
use super::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeReplacementMediaPhase {
    Attach,
    Activate,
    Readiness,
}
impl NativeReplacementMediaPhase {
    fn name(self) -> &'static str {
        match self {
            Self::Attach => "attach",
            Self::Activate => "activate",
            Self::Readiness => "readiness",
        }
    }
    fn previous(self) -> Option<&'static str> {
        match self {
            Self::Attach => None,
            Self::Activate => Some("attach"),
            Self::Readiness => Some("activate"),
        }
    }
}
pub struct NativeReplacementMediaAttempt {
    origin: Arc<NativeReplacementMediaOrigin>,
    phase: NativeReplacementMediaPhase,
    candidate_only: bool,
    attempt: String,
    effect: String,
    expected: String,
}
pub struct NativeReplacementMediaCapture {
    attempt: NativeReplacementMediaAttempt,
    observation: Option<String>,
    audience: Option<NativeReplacementAudienceCapture>,
}
redacted!(
    NativeReplacementMediaAttempt,
    NativeReplacementMediaCapture,
    NativeReplacementSceneRead
);
impl NativeReplacementMediaAttempt {
    pub fn expected(&self) -> Result<serde_json::Value> {
        serde_json::from_str(&self.expected).map_err(|_| Error::storage())
    }
    pub fn applied(self, observation: serde_json::Value) -> Result<NativeReplacementMediaCapture> {
        if observation != self.expected()? {
            return Err(conflict());
        }
        Ok(NativeReplacementMediaCapture {
            observation: Some(self.expected.clone()),
            audience: None,
            attempt: self,
        })
    }
    pub fn uncertain(self) -> NativeReplacementMediaCapture {
        NativeReplacementMediaCapture {
            attempt: self,
            observation: None,
            audience: None,
        }
    }
}
impl Store {
    pub fn begin_native_replacement_media_phase(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        phase: NativeReplacementMediaPhase,
        read: &NativeReplacementMediaRead,
    ) -> Result<NativeReplacementMediaAttempt> {
        self.begin_native_replacement_media_phase_inner(origin, phase, read, None, false)
    }
    /// Complete scene custody may reserve only gain-only Attach/Readiness
    /// metadata. A naked packet read remains insufficient for a durable phase;
    /// general Activate and every uncertain/general audience projection retain Write.
    pub fn begin_native_replacement_scene_media_phase(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        phase: NativeReplacementMediaPhase,
        scene: &NativeReplacementSceneRead,
    ) -> Result<NativeReplacementMediaAttempt> {
        self.begin_native_replacement_scene_phase(origin, phase, scene, false)
    }
    /// Only the specialized Core muted activation may consume this attempt.
    /// Its complete current scene pins the exact unchanged outside rules.
    pub fn begin_native_replacement_candidate_activation(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        scene: &NativeReplacementSceneRead,
    ) -> Result<NativeReplacementMediaAttempt> {
        self.begin_native_replacement_scene_phase(
            origin,
            NativeReplacementMediaPhase::Activate,
            scene,
            true,
        )
    }
    fn begin_native_replacement_scene_phase(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        phase: NativeReplacementMediaPhase,
        scene: &NativeReplacementSceneRead,
        candidate_only: bool,
    ) -> Result<NativeReplacementMediaAttempt> {
        if !scene.current() {
            return Err(Error::forbidden());
        }
        for source in scene.reads.values() {
            if !scene
                .media
                .interval
                .covers_original_interval(source.interval())
            {
                return Err(Error::forbidden());
            }
        }
        self.begin_native_replacement_media_phase_inner(
            origin,
            phase,
            scene.media(),
            Some(scene),
            candidate_only,
        )
    }
    fn begin_native_replacement_media_phase_inner(
        &self,
        origin: Arc<NativeReplacementMediaOrigin>,
        phase: NativeReplacementMediaPhase,
        read: &NativeReplacementMediaRead,
        scene: Option<&NativeReplacementSceneRead>,
        candidate_only: bool,
    ) -> Result<NativeReplacementMediaAttempt> {
        if candidate_only && phase != NativeReplacementMediaPhase::Activate {
            return Err(Error::forbidden());
        }
        let positive = scene.is_some()
            && (candidate_only
                || matches!(
                    phase,
                    NativeReplacementMediaPhase::Attach | NativeReplacementMediaPhase::Readiness
                ));
        let current = || scene.map_or_else(|| read.current(), NativeReplacementSceneRead::current);
        let p = &origin.started.attempt.allocated.attempt.prepared;
        if !current() || read.source.selection().origin.record != p.record {
            return Err(Error::forbidden());
        }
        if !positive && !self.authority_covers(&read.interval, &read.interval.mutation_scopes()) {
            return Err(Error::forbidden());
        }
        // Setup is held in memory (setup_memory.rs). The reads below check
        // the plan and the current authority; nothing is written.
        let c = self.connection_with_authority(&read.interval)?;
        let (_, saved, scopes, _) = media_facts(self, &c, &origin)?;
        if !self.authority_covers(&read.interval, &scopes)
            || read.target.runtime_connection_id
                != saved["candidate_runtime_id"].as_str().ok_or_else(invalid)?
        {
            return Err(Error::forbidden());
        }
        // Held in memory while the setup is; begin_media repeats this check
        // atomically under the setup mutex.
        let committing = crate::transitions::native_replacements::setup_steps::commit_begun(
            self, &c, &p.record,
        )?;
        drop(c);
        if committing {
            return Err(Error::new(
                "reconciliation-required",
                "Replacement may have entered movement commit",
            ));
        }
        let mut observation = serde_json::json!({"candidate":saved["candidate_runtime_id"],"generation":saved["generation"],"phase":phase.name(),"attached":true,"private":true,"activated_muted":phase!=NativeReplacementMediaPhase::Attach,"media_ready":phase==NativeReplacementMediaPhase::Readiness});
        if candidate_only {
            observation["candidate_only"] = serde_json::json!(true);
        }
        let expected = crate::provisioning::canonical_json(&observation)?;
        let attempt = format!("nrm_{}", uuid::Uuid::new_v4());
        let effect = format!("nre_{}", uuid::Uuid::new_v4());
        if !current() {
            return Err(Error::forbidden());
        }
        self.replacement_setup.begin_media(
            &p.record,
            phase.name(),
            phase.previous(),
            &attempt,
            &effect,
            &expected,
        )?;
        Ok(NativeReplacementMediaAttempt {
            origin,
            phase,
            candidate_only,
            attempt,
            effect,
            expected,
        })
    }
    pub fn record_native_replacement_media_phase(
        &self,
        captured: &NativeReplacementMediaCapture,
    ) -> Result<()> {
        let _sql = crate::sql_scope("replace.record_media_phase");
        let a = &captured.attempt;
        let p = &a.origin.started.attempt.allocated.attempt.prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let setup = &self.replacement_setup;
        let Some(observation) = &captured.observation else {
            // An uncertain step ends the setup, and that is a durable result.
            if !setup.media_pending(
                &p.record,
                a.phase.name(),
                &a.attempt,
                &a.effect,
                &a.expected,
            ) {
                return Ok(());
            }
            let (held, mut c) = self.try_replacement_capture_projection(None, |c| {
                AuthorityScope::merged(&admission::mutation_row_scopes(&rows::unlisted(
                    c, &p.record,
                )?)?)
            })?;
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            admission::require_row(self, &held, &rows::unlisted(&tx, &p.record)?)?;
            crate::operations::update_operation(
                &tx,
                crate::operations::Prior::state(OperationState::Preparing),
                "UPDATE operations SET state='unknown' WHERE record_id=?1 AND state='preparing'",
                [&p.record],
            )?;
            workers::invalidate(&tx, &p.record)?;
            native_handoffs::touch(&tx, &p.record, self)?;
            tx.commit().map_err(|_| Error::storage())?;
            // The begun step stays remembered, so it is never begun again.
            return Ok(());
        };
        let general = captured
            .audience
            .as_ref()
            .is_some_and(|audience| !audience.is_candidate_only());
        if !general
            && !setup.media_pending(
                &p.record,
                a.phase.name(),
                &a.attempt,
                &a.effect,
                &a.expected,
            )
        {
            // A repeated confirmation changes nothing; anything else is refused.
            return setup
                .confirm_media(
                    &p.record,
                    a.phase.name(),
                    &a.attempt,
                    &a.effect,
                    &a.expected,
                    observation,
                )
                .map(drop);
        }
        // A cancelled, ended or uncertain replacement takes no confirmation.
        // This read is kept until the operation's own row changes.
        let c = self.try_connection()?;
        let preparing: bool = crate::authority_facts::one(
            &c,
            "SELECT /*rows of operation ?1*/ EXISTS(SELECT 1 FROM current_native_operations WHERE record_id=?1 AND state='preparing' AND cancel_requested=0 AND tombstoned=0)",
            params![p.record],
            |r| r.get(0),
        )?;
        drop(c);
        if !preparing {
            return Err(Error::forbidden());
        }
        let confirm = || {
            setup.confirm_media(
                &p.record,
                a.phase.name(),
                &a.attempt,
                &a.effect,
                &a.expected,
                observation,
            )
        };
        let Some(audience) = &captured.audience else {
            return confirm().map(drop);
        };
        if audience.is_candidate_only() {
            // The only changed target is still dormant; its capture is read
            // back at the switch-over, from memory.
            let c = self.try_connection()?;
            let capture = audience.activation_capture(&c, self)?;
            drop(c);
            setup.set_activation_audience(&p.record, &a.effect, &capture)?;
            return confirm().map(drop);
        }
        // A general activation changes published stream revisions now. Its
        // step is confirmed only once that commits.
        let pending = setup.media_pending(
            &p.record,
            a.phase.name(),
            &a.attempt,
            &a.effect,
            &a.expected,
        );
        let (held, mut c) = self.try_replacement_capture_projection(None, |c| {
            let row = rows::unlisted(c, &p.record)?;
            let mut scopes = admission::mutation_row_scopes(&row)?;
            scopes.extend(crate::authority_admission::conversation_scopes(
                c,
                &row.record.conversation_id.clone().ok_or_else(invalid)?,
                crate::AuthorityMode::Write,
            )?);
            AuthorityScope::merged(&scopes)
        })?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::unlisted(&tx, &p.record)?;
        admission::require_row(self, &held, &row)?;
        if !pending {
            confirm()?;
            return audience.require_recorded(&tx, &a.effect);
        }
        audience.record(&tx, self, &a.effect)?;
        native_handoffs::touch(&tx, &p.record, self)?;
        tx.commit().map_err(|_| Error::storage())?;
        confirm().map(drop)
    }
}

impl NativeReplacementMediaCapture {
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
        if self.attempt.phase != NativeReplacementMediaPhase::Activate || self.observation.is_none()
        {
            return Err(Error::forbidden());
        }
        audience.require(&p.record, &p.runtime, "activate")?;
        if self.attempt.candidate_only != audience.is_candidate_only() {
            return Err(Error::forbidden());
        }
        self.audience = Some(audience);
        Ok(self)
    }
}
