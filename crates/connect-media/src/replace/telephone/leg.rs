//! Ordered SIP preparation and settlement decisions.
use super::*;
mod dispatch;
mod events;

/// The same original, participant, endpoints and route must cross every
/// step. A callback cannot replace these values with a different snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Binding {
    original: String,
    context: ReplaceContext,
    route: LiveRoute,
}

impl Binding {
    fn matches(&self, live: &ReplaceLive) -> bool {
        self.original == live.original
            && live.context.as_ref() == Some(&self.context)
            && live.route.as_ref() == Some(&self.route)
    }

    fn movement(&self, movement: &Movement) -> bool {
        let context = &self.context;
        movement.operation_id == context.operation_record_id
            && movement.session_id == context.session_id
            && movement.participant_id == context.participant_id
            && movement.membership_epoch == context.membership_epoch
            && movement.source == context.source_runtime_connection_id
            && movement.retained == context.retained_runtime_connection_id
            && movement.endpoint_id == context.target_endpoint_id
            && movement.device_id == context.target_device_id
            && movement.participant_revision > 0
    }
}

impl Leg {
    /// The physical allocation is immutable before a dial can be submitted.
    /// A callback for a reused name, Call-ID or generation is not sufficient.
    fn target_matches(&self, live: &ReplaceLive) -> bool {
        let Some(target) = &live.telephone_replacement else {
            return false;
        };
        self.call_id.as_ref() == Some(&target.call_id)
            && self
                .binding
                .as_ref()
                .is_some_and(|b| b.context == target.source.context)
            && self.cut.target.as_ref().is_some_and(|(id, generation)| {
                target.candidate.as_ref() == Some(id) && target.generation == Some(*generation)
            })
    }

    pub fn status(&self, stage: Stage) -> Option<Status> {
        self.steps.get(&stage).copied()
    }

    pub fn call_id(&self) -> Option<&str> {
        self.call_id.as_deref()
    }

    /// The durable records decided since the last call, in order.
    #[must_use]
    pub fn take_durable(&mut self) -> Vec<Durable> {
        std::mem::take(&mut self.durable)
    }

    pub fn finished(&self) -> bool {
        self.finished
    }

    fn finish(&mut self, finish: Finish) {
        debug_assert!(!self.finished, "a replace finishes once");
        if !self.finished {
            self.finished = true;
            self.durable.push(Durable::Finish(finish));
        }
    }

    /// Reserve a step. Once begun, a step is never begun again, whatever
    /// its outcome. `Stale` and `Busy` change nothing: the owner retries with
    /// a fresh snapshot before any effect exists.
    pub fn begin(
        &mut self,
        live: &ReplaceLive,
        gate: &Gate,
        stage: Stage,
    ) -> Result<Progress, Refusal> {
        // A replace that is ending (cancel, deadline, revocation, an
        // unproven step, an unpublished cut) begins nothing more.
        if !live.current(&gate.lease) || self.finished || self.ending.is_some() {
            return Err(Refusal::Forbidden);
        }
        if gate.busy {
            return Err(Refusal::Busy);
        }
        if live.revision != gate.expected_revision {
            return Err(Refusal::Stale);
        }
        if self.steps.contains_key(&stage) {
            return Err(Refusal::Forbidden);
        }
        if let Some(prior) = stage.after() {
            if self.status(prior) != Some(Status::Applied) {
                return Err(Refusal::Forbidden);
            }
        }
        if gate.lease.kind != crate::replace::lease::LeaseKind::SceneSnapshot {
            return Err(Refusal::Forbidden);
        }
        if let Some(binding) = &self.binding {
            if !binding.matches(live) {
                return Err(Refusal::Forbidden);
            }
        } else {
            self.binding = Some(Binding {
                original: live.original.clone(),
                context: ReplaceLive::need(&live.context, "context")?.clone(),
                route: ReplaceLive::need(&live.route, "route")?.clone(),
            });
        }
        if stage == Stage::Submission {
            let target = ReplaceLive::need(&live.telephone_replacement, "telephone_replacement")?;
            let candidate =
                ReplaceLive::need(&target.candidate, "telephone_replacement.candidate")?;
            let generation =
                *ReplaceLive::need(&target.generation, "telephone_replacement.generation")?;
            if self.call_id.as_ref() != Some(&target.call_id)
                || generation == 0
                || candidate.is_empty()
                || live.context.as_ref() != Some(&target.source.context)
            {
                return Err(Refusal::Forbidden);
            }
            self.cut.target = Some((candidate.clone(), generation));
        } else if stage != Stage::Allocation && !self.target_matches(live) {
            return Err(Refusal::Forbidden);
        }
        if stage == Stage::Commit {
            // Wait for bind_cut to supply the exact issued attempt before
            // releasing the durable request.
            self.cut.gate = Some(gate.clone());
        }
        self.steps.insert(stage, Status::Begun);
        if stage == Stage::Submission {
            let call_id = self.call_id.clone().expect("allocation applied");
            self.pending = Some(Begun::Dial {
                revision: live.revision,
                call_id: call_id.clone(),
            });
            self.durable.push(Durable::BeginDial {
                revision: live.revision,
                call_id,
            });
        }
        Ok(Progress::Begun {
            stage,
            revision: live.revision,
        })
    }

    fn settle(&mut self, stage: Stage, status: Status) -> Result<(), Refusal> {
        match self.steps.get_mut(&stage) {
            Some(s @ Status::Begun) => {
                *s = status;
                Ok(())
            }
            _ => Err(Refusal::Forbidden),
        }
    }

    /// A begun step's outcome is unknown: record it, never retry.
    /// - Before the dial, the replace finishes failed.
    /// - After the dial and before the cut, the call must be torn down first
    ///   ([`Leg::abandon`], then [`Leg::torn_down`]), which finishes.
    /// - Once the cut began, the replace finishes unknown.
    pub fn uncertain(&mut self, stage: Stage) -> Result<Progress, Refusal> {
        self.settle(stage, Status::Uncertain)?;
        match stage {
            Stage::Allocation => self.finish(Finish::Failed {
                stage,
                problem: FinishProblem::Uncertain,
            }),
            Stage::Commit => self.finish(Finish::Unknown),
            _ => {
                self.ending = Some(Ending {
                    stage,
                    finish: EndAs::Failed(FinishProblem::Uncertain),
                })
            }
        }
        Ok(Progress::TelephoneUncertain { stage })
    }

    /// Core allocated the dormant SIP resource. It must be this
    /// replacement's connection and carry a pre-recorded SIP Call-ID.
    pub fn allocated(
        &mut self,
        replacement_matches: bool,
        call_reference: Option<&ExternalReference>,
    ) -> Result<Progress, Refusal> {
        let call_id = match call_reference {
            Some(r) if replacement_matches && r.kind == "sip.call-id" && !r.value.is_empty() => {
                r.value.clone()
            }
            _ => {
                self.uncertain(Stage::Allocation)?;
                return Err(Refusal::ReconciliationRequired);
            }
        };
        self.settle(Stage::Allocation, Status::Applied)?;
        self.call_id = Some(call_id.clone());
        Ok(Progress::TelephoneAllocated { call_id })
    }

    /// Core activated the call. Exactly one reference, the Call-ID recorded
    /// at allocation, proves the INVITE that was submitted is this one.
    /// Refused unless the DialBegun record committed: no INVITE can have
    /// been sent before it.
    pub fn submitted(&mut self, references: &[ExternalReference]) -> Result<Progress, Refusal> {
        if !self.invited {
            return Err(Refusal::Forbidden);
        }
        let proven = matches!(
            (references, self.call_id.as_deref()),
            ([r], Some(id)) if r.kind == "sip.call-id" && r.value == id
        );
        if !proven {
            self.uncertain(Stage::Submission)?;
            return Err(Refusal::ReconciliationRequired);
        }
        self.settle(Stage::Submission, Status::Applied)?;
        Ok(Progress::TelephoneSubmitted {
            call_id: self.call_id.clone().expect("checked"),
        })
    }

    /// The negotiated audio stream was configured and muted. One binding,
    /// controller revision 2 (configure, then mute), a codec the Session
    /// accepts and a payload type.
    pub fn resources(
        &mut self,
        acceptance: &Acceptance,
        observed: &ResourcesObservation,
    ) -> Result<Progress, Refusal> {
        let codec = observed.codec.to_ascii_lowercase();
        let payload_type = match observed.payload_type {
            Some(pt)
                if observed.bindings == 1
                    && observed.controller_revision == 2
                    && acceptance.codecs.contains(&codec) =>
            {
                pt
            }
            _ => {
                self.uncertain(Stage::Resources)?;
                return Err(Refusal::ReconciliationRequired);
            }
        };
        self.settle(Stage::Resources, Status::Applied)?;
        Ok(Progress::TelephoneResources {
            codec,
            payload_type,
            clock_rate_hz: observed.clock_rate_hz,
            channels: observed.channels,
            stream_id: observed.stream_id.clone(),
            stream_generation: observed.stream_generation,
            prepared_muted: true,
        })
    }

    /// A private phase finished. Readiness applies only with duplex IO and
    /// an attributed endpoint confirmation; anything less is uncertain.
    pub fn phase(&mut self, step: Step, applied: bool) -> Result<Progress, Refusal> {
        let stage = Stage::Phase(step);
        if !applied {
            self.uncertain(stage)?;
            return Err(Refusal::ReconciliationRequired);
        }
        self.settle(stage, Status::Applied)?;
        Ok(Progress::TelephonePhase {
            step,
            ready: step == Step::Readiness,
        })
    }

    /// Whether readiness may begin: duplex IO and an attributed confirmation
    /// are both observed. Nothing begins on either alone.
    pub fn ready_to_confirm(duplex_io: bool, confirmed: bool) -> bool {
        duplex_io && confirmed
    }

    /// A dialed call whose step after the dial failed is torn down once, by
    /// its recorded Call-ID (CANCEL while ringing, BYE once established).
    pub fn abandon(&mut self) -> Result<Progress, Refusal> {
        if self.ending.is_none() || self.abandoned || !self.invited {
            return Err(Refusal::Forbidden);
        }
        self.abandoned = true;
        Ok(Progress::TelephoneAbandoned {
            call_id: self.call_id.clone().expect("dialed"),
        })
    }

    /// The adapter reports the abandoned call's teardown. A call proven gone
    /// finishes as the ending decided (failed with its problem, or
    /// cancelled); otherwise unknown.
    pub fn torn_down(&mut self, gone: bool) -> Result<(), Refusal> {
        let Some(ending) = self.ending.filter(|_| self.abandoned && !self.finished) else {
            return Err(Refusal::Forbidden);
        };
        self.finish(if gone {
            ending.finish()
        } else {
            Finish::Unknown
        });
        Ok(())
    }

    /// D1: the submitter cancels. Refused once the cut has begun (its result
    /// decides) or the replace is finished or already ending. With nothing
    /// dialed the replace finishes Cancelled now ([`Progress::Ended`]);
    /// otherwise it returns the teardown of the recorded Call-ID (CANCEL
    /// while ringing, BYE once established) and finishes Cancelled once
    /// [`Leg::torn_down`] proves the call gone, Unknown if not.
    pub fn cancel(&mut self) -> Result<Progress, Refusal> {
        self.end(EndAs::Cancelled)
    }

    /// D2, from [`OwnerEvent::Deadline`]: the route's deadline passed before
    /// the cut. Finishes Failed with
    /// problem `expired`, never Unknown, unless a dialed call cannot be
    /// proven gone. Same order and refusals as [`Leg::cancel`].
    pub(super) fn deadline(&mut self) -> Result<Progress, Refusal> {
        self.end(EndAs::Failed(FinishProblem::Expired))
    }

    /// From [`OwnerEvent::RouteRevoked`]: the route credential was revoked
    /// before the cut. Finishes Failed with
    /// problem `credential_revoked`. Same order and refusals as
    /// [`Leg::cancel`].
    fn route_revoked(&mut self) -> Result<Progress, Refusal> {
        self.end(EndAs::Failed(FinishProblem::CredentialRevoked))
    }

    fn end(&mut self, finish: EndAs) -> Result<Progress, Refusal> {
        if self.finished || self.ending.is_some() || self.steps.contains_key(&Stage::Commit) {
            return Err(Refusal::Forbidden);
        }
        let stage = self
            .steps
            .keys()
            .next_back()
            .copied()
            .unwrap_or(Stage::Allocation);
        if let Some(s @ Status::Begun) = self.steps.get_mut(&stage) {
            *s = Status::Uncertain;
        }
        let ending = Ending { stage, finish };
        if !self.invited {
            self.finish(ending.finish());
            return Ok(Progress::Ended);
        }
        self.ending = Some(ending);
        self.abandon()
    }

    pub fn abandoned(&self) -> bool {
        self.abandoned
    }

    // ---- the cut and after ----

    /// The final programme is staged while the commit has begun and has
    /// not settled.
    pub fn programme_staged(&mut self) -> Result<Progress, Refusal> {
        if self.status(Stage::Commit) != Some(Status::Begun)
            || self.cut.staged
            || !self.cut_dispatched
        {
            return Err(Refusal::Forbidden);
        }
        self.cut.staged = true;
        Ok(Progress::TelephoneProgrammeStaged)
    }

    /// The commit turn finished. A published cut is irreversible: the replace
    /// finishes committed (with its programme) and publication may follow.
    /// A cut whose outcome is unknown finishes unknown.
    pub fn cut(&mut self, observed: CutObservation) -> Result<Progress, Refusal> {
        // No cut is applied, or judged, before its CutBegun committed.
        if self.status(Stage::Commit) != Some(Status::Begun) || !self.cut_dispatched {
            return Err(Refusal::Forbidden);
        }
        let attempt = match &observed {
            CutObservation::Published { attempt, .. } | CutObservation::Unknown { attempt } => {
                attempt
            }
        };
        if self.cut.attempt.as_ref() != Some(attempt) {
            return Err(Refusal::Forbidden);
        }
        let known = match observed {
            CutObservation::Published {
                attempt: _,
                core_committed: true,
                role,
                mut movement,
                admitted_stream_revision: Some(revision),
            } if self.cut.staged
                && revision > 0
                && self.binding.as_ref().is_some_and(|b| b.movement(&movement))
                && self.cut.target.as_ref().is_some_and(|(id, g)| {
                    *id == movement.candidate && *g == movement.generation
                }) =>
            {
                match role {
                    CutRole::Observer => {
                        movement.role = "observer".into();
                        Some((movement, revision))
                    }
                    CutRole::Custom(role) if !role.is_empty() => {
                        movement.role = role;
                        Some((movement, revision))
                    }
                    CutRole::Other | CutRole::Custom(_) => None,
                }
            }
            _ => None,
        };
        let Some((movement, stream_revision)) = known else {
            return self.uncertain(Stage::Commit);
        };
        self.settle(Stage::Commit, Status::Applied)?;
        self.finish(Finish::Committed {
            movement: Box::new(movement),
            stream_revision,
        });
        Ok(Progress::RoutePublicationPrepared)
    }

    /// After the cut's durable appearance exists: establish only while every
    /// retained native receiver confirmed the audience commit and the SIP
    /// connection is still the physical owner. Otherwise retire it; the
    /// irreversible cut is never undone and never redialed.
    pub fn after_cut(&self, audience_confirmed: bool, physical_current: bool) -> AfterCut {
        if self.status(Stage::Commit) == Some(Status::Applied)
            && audience_confirmed
            && physical_current
        {
            AfterCut::Establish
        } else {
            AfterCut::Retire
        }
    }

    /// The established route's grants are enrolled while its signal
    /// authority is current. Completed once.
    pub fn publication_completed(&mut self, signal_current: bool) -> Result<Progress, Refusal> {
        if self.status(Stage::Commit) != Some(Status::Applied)
            || self.cut.published
            || !signal_current
        {
            return Err(Refusal::Forbidden);
        }
        self.cut.published = true;
        Ok(Progress::RoutePublicationCompleted)
    }

    /// The SIP connection is observed gone: settled only for the exact
    /// connection and generation, only when the adapter reports it not live,
    /// and only once.
    pub fn connection_absent(
        &mut self,
        expected: (&str, u64),
        observed: (&str, u64),
        live: bool,
    ) -> Result<Progress, Refusal> {
        if expected != observed
            || live
            || self
                .cut
                .target
                .as_ref()
                .is_some_and(|(id, g)| id != expected.0 || *g != expected.1)
        {
            return Err(Refusal::ReconciliationRequired);
        }
        if self.cut.settled {
            return Err(Refusal::Forbidden);
        }
        self.cut.settled = true;
        Ok(Progress::TelephoneConnectionCleanupSettled {
            connection: observed.0.to_owned(),
            generation: observed.1,
        })
    }
}
