//! Correlate owner callbacks to the original pending cut.
use super::*;

impl Leg {
    /// Bind the plan as it enters this leg. A telephone leg can commit once.
    /// A reply alone can never bind or replace its attempt.
    pub fn bind_cut(&mut self, live: &ReplaceLive, attempt: &CutAttempt) -> Result<(), Refusal> {
        if self.status(Stage::Commit) != Some(Status::Begun)
            || attempt.original.as_str() != live.original
            || !self.binding.as_ref().is_some_and(|b| b.matches(live))
            || !self.target_matches(live)
            || self.cut.gate.as_ref().is_none_or(|gate| {
                gate.expected_revision != live.revision || !live.current(&gate.lease)
            })
            || attempt.sequence == 0
            || attempt.route_generation == 0
            || self.cut.attempt.is_some()
        {
            return Err(Refusal::Forbidden);
        }
        self.cut.attempt = Some(attempt.clone());
        self.pending = Some(Begun::Cut {
            attempt: attempt.clone(),
            revision: live.revision,
        });
        self.durable.push(Durable::BeginCut {
            attempt: attempt.clone(),
            revision: live.revision,
        });
        Ok(())
    }

    /// React to an owner event for this replace; the only way the leg learns
    /// of cut results and target loss (no polling). Events for another
    /// original, or that no longer apply, change nothing.
    ///
    /// - `CutResult` while the commit has begun: `Uncertain` finishes Unknown;
    ///   `Unpublished` means the cut never applied, so the dialed call is torn
    ///   down ([`Leg::abandon`], [`Leg::torn_down`]) and the replace finishes
    ///   failed at the commit. `Published` changes nothing here: the adapter
    ///   follows with [`Leg::cut`], which carries Core's movement.
    /// - `TargetLost` for the replacement's candidate before the cut applied:
    ///   the SIP leg is gone, so nothing is left to tear down. Before the cut
    ///   began, the replace finishes failed at its latest step; once the cut
    ///   began, its outcome is unknown.
    pub fn event(
        &mut self,
        live: &ReplaceLive,
        event: &OwnerEvent,
    ) -> Result<Option<Progress>, Refusal> {
        if self
            .binding
            .as_ref()
            .is_some_and(|b| b.original != live.original)
        {
            return Ok(None);
        }
        match event {
            OwnerEvent::CutResult { attempt, outcome }
                if attempt.original.as_str() == live.original
                    && self.cut_dispatched
                    && !self.cut.observed_publication
                    && self.cut.attempt.as_ref() == Some(attempt)
                    && self.status(Stage::Commit) == Some(Status::Begun) =>
            {
                match outcome {
                    CutOutcome::Published => {
                        self.cut.observed_publication = true;
                        Ok(None)
                    }
                    CutOutcome::Uncertain => self.uncertain(Stage::Commit).map(Some),
                    CutOutcome::Unpublished => {
                        self.settle(Stage::Commit, Status::Uncertain)?;
                        self.ending = Some(Ending {
                            stage: Stage::Commit,
                            finish: EndAs::Failed(FinishProblem::NotPublished),
                        });
                        Ok(Some(Progress::CutUnpublished))
                    }
                }
            }
            OwnerEvent::TargetLost {
                original,
                connection,
            } if *original == live.original && !self.finished && !self.cut.observed_publication => {
                let replacement =
                    ReplaceLive::need(&live.telephone_replacement, "telephone_replacement")?;
                if self
                    .binding
                    .as_ref()
                    .is_some_and(|binding| binding.context != replacement.source.context)
                    || self
                        .call_id
                        .as_ref()
                        .is_some_and(|id| *id != replacement.call_id)
                    || (self.cut.target.is_some() && !self.target_matches(live))
                    || replacement.candidate.as_deref() != Some(connection.as_str())
                {
                    return Ok(None);
                }
                if self.status(Stage::Commit) == Some(Status::Begun) {
                    return self.uncertain(Stage::Commit).map(Some);
                }
                let pending = self.ending.map(|e| e.stage);
                let Some(stage) = pending.or(self.steps.keys().next_back().copied()) else {
                    return Ok(None);
                };
                if stage == Stage::Commit && pending.is_none() {
                    // The cut applied; cleanup settles through connection_absent.
                    return Ok(None);
                }
                if let Some(s @ Status::Begun) = self.steps.get_mut(&stage) {
                    *s = Status::Uncertain;
                }
                self.abandoned = true;
                // The leg is gone: a pending ending (cancel, deadline,
                // revocation, an unproven step) keeps its outcome.
                let ending = self.ending.unwrap_or(Ending {
                    stage,
                    finish: EndAs::Failed(FinishProblem::TargetLost),
                });
                self.finish(ending.finish());
                Ok(Some(Progress::TelephoneUncertain { stage }))
            }
            // The cut's result decides once it began, and a finished or
            // already ending replace has nothing left to stop.
            OwnerEvent::Deadline { original } if *original == live.original => {
                Ok(self.deadline().ok())
            }
            OwnerEvent::RouteRevoked {
                original,
                credential,
            } if *original == live.original => {
                let route = ReplaceLive::need(&live.route, "route")?;
                if *credential != route.credential_id
                    || self
                        .binding
                        .as_ref()
                        .is_some_and(|b| b.route.credential_id != *credential)
                {
                    return Ok(None);
                }
                Ok(self.route_revoked().ok())
            }
            _ => Ok(None),
        }
    }
}
