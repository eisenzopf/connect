//! Move admission, reservation replies and evidence of track readiness.
use super::*;
use connect_orchestration::typed::connection_selection::Guards;

impl Session {
    /// A replacement may prepare a private copy of an incumbent's directed
    /// edge. This read never installs the candidate in the public graph.
    pub fn permits_replacement_receive(
        &self,
        original: &OriginalId,
        source: &ConnectionId,
        receiver: &ConnectionId,
        track: &TrackId,
    ) -> bool {
        let Some(m) = self.moves.get(original) else {
            return false;
        };
        let MoveVariant::ReplaceAttachment { old, new, .. } = &m.request.variant else {
            return false;
        };
        if self.ended
            || source == receiver
            || !matches!(
                self.phase(original),
                Some(MovePhase::Preparing | MovePhase::CutInFlight { .. })
            )
            || !self.attachments.get(new).is_some_and(
                |a| matches!(&a.state, AttachmentState::Candidate(id) if id == original),
            )
        {
            return false;
        }
        let from = if source == new { old } else { source };
        let to = if receiver == new { old } else { receiver };
        if from != old && to != old {
            return false;
        }
        self.may_send(source)
            && self.may_receive(receiver)
            && self.floor_admits(source, receiver)
            && self.floor_admits(from, to)
            && self.route_permitted(from, to)
            && (receiver != new || m.request.successor_may_receive.contains(source))
            && self.current_edge(&Edge {
                source: from.clone(),
                receiver: to.clone(),
                track: track.clone(),
            })
    }

    /// A transfer always needs a speaker. A replacement can instead carry
    /// an Observer's existing incoming selection. A revoked speaker still
    /// has a send-capable role and cannot qualify through that exception.
    pub(super) fn move_authorized(&self, request: &MoveRequest) -> bool {
        let successor = request.variant.successor();
        if self.may_send(successor) {
            return request.successor_may_receive.is_empty() || self.may_receive(successor);
        }
        let MoveVariant::ReplaceAttachment {
            participant,
            old,
            new,
        } = &request.variant
        else {
            return false;
        };
        let Some(permit) = self
            .permit_of(participant)
            .filter(|p| !p.may_send && p.may_receive)
        else {
            return false;
        };
        [old, new].into_iter().all(|id| {
            self.may_receive(id)
                && self.attachments.get(id).is_some_and(|a| {
                    &a.participant == participant && a.membership_epoch == permit.epoch && !a.sends
                })
        }) && self.by_connection.get(old).is_some_and(|edges| {
            edges.iter().all(|e| &e.source != old)
                && edges.iter().any(|e| {
                    request.successor_may_receive.contains(&e.source)
                        && self.current_edge(e)
                        && self.route_permitted(&e.source, old)
                })
        })
    }

    /// Reserve a move under its original and dispatch private preparation.
    /// The incumbent keeps serving.
    pub fn admit(&mut self, request: MoveRequest) -> Result<AdmitOutcome, MoveError> {
        self.admit_move(request, None)
    }

    /// Admit a device replacement, projecting its candidate only if needed.
    /// The incumbent's authorized receive edges bound the successor's grant.
    /// Replays use the retained receipt and never recreate a retired device.
    pub fn admit_replacement(
        &mut self,
        mut request: MoveRequest,
    ) -> Result<AdmitOutcome, MoveError> {
        let MoveVariant::ReplaceAttachment {
            participant,
            old,
            new,
        } = &request.variant
        else {
            return Err(MoveError::InvalidRequest);
        };
        if self.receipts.get(&request.original).is_some() {
            return self.admit(request);
        }
        let candidate = new.clone();
        let inserted = !self.attachments.contains_key(new);
        if inserted {
            self.attach(new.clone(), participant.clone())?;
        }
        request.successor_may_receive = self
            .by_connection
            .get(old)
            .into_iter()
            .flatten()
            .filter(|edge| &edge.receiver == old && &edge.source != new)
            .map(|edge| edge.source.clone())
            .collect();
        let result = self.admit(request);
        if result.is_err() && inserted {
            // This attachment has never left this turn or acquired routes.
            self.attachments.remove(&candidate);
        }
        result
    }

    /// A linked handoff comes with the consultation the handoff owner
    /// resolved and validated, and whether its private audio was ever heard.
    /// The pair must also agree with any private floor published by membership.
    pub(crate) fn admit_move(
        &mut self,
        request: MoveRequest,
        consultation: Option<(&OriginalId, bool)>,
    ) -> Result<AdmitOutcome, MoveError> {
        if let Some(receipt) = self.receipts.get(&request.original) {
            return if receipt.digest == request.digest {
                Ok(AdmitOutcome::Replay(receipt.clone()))
            } else {
                Err(MoveError::Conflict)
            };
        }
        if request.required.is_empty() || request.digest.is_empty() {
            return Err(MoveError::InvalidRequest);
        }
        let incumbent = request.variant.incumbent().clone();
        let successor = request.variant.successor().clone();
        if incumbent == successor {
            return Err(MoveError::InvalidRequest);
        }
        let heard = consultation.is_some_and(|(_, heard)| heard);
        let consultation = consultation.map(|(id, _)| id);
        // A connection under a private floor moves only by its own
        // consultation's handoff: a transfer between its two Private ends.
        let linked = match (self.floors.get(&incumbent), self.floors.get(&successor)) {
            (None, None) => consultation.is_some(),
            (Some(Floor::Private(a)), Some(Floor::Private(b)))
                if a == b
                    && consultation.is_none_or(|id| id == a)
                    && matches!(request.variant, MoveVariant::TransferResponsibility { .. }) =>
            {
                true
            }
            _ => return Err(MoveError::Busy),
        };
        // Establish the exact participant scope before deriving directional
        // authority for the chart. Losing a permission revokes pending work.
        let (inc, suc) = match (
            self.attachments.get(&incumbent),
            self.attachments.get(&successor),
        ) {
            (Some(i), Some(s)) => (i, s),
            _ => return Err(MoveError::UnknownAttachment),
        };
        if inc.state != AttachmentState::Active || suc.state != AttachmentState::Active {
            return Err(MoveError::Busy);
        }
        let participants = match &request.variant {
            MoveVariant::ReplaceAttachment { participant, .. } => {
                if &inc.participant != participant || &suc.participant != participant {
                    return Err(MoveError::WrongParticipant);
                }
                vec![participant.clone()]
            }
            MoveVariant::TransferResponsibility { from, to, .. } => {
                if &inc.participant != from || &suc.participant != to || from == to {
                    return Err(MoveError::WrongParticipant);
                }
                vec![from.clone(), to.clone()]
            }
        };
        let replace = matches!(request.variant, MoveVariant::ReplaceAttachment { .. });
        let event = match (replace, linked, request.durable) {
            (true, _, true) => Event::ConnectionReplace,
            (true, _, false) => Event::ConnectionReplaceEphemeral,
            (false, true, true) => Event::SessionHandoffLinkedHeard,
            (false, true, false) => Event::SessionHandoffLinkedEphemeralHeard,
            (false, false, true) => Event::SessionHandoff,
            (false, false, false) => Event::SessionHandoffEphemeral,
        };
        // Attachments can carry negotiation media before the Session
        // starts. Select the chart row from the owner's lifecycle fact.
        let state = State {
            session_engagement: request.engagement,
            session_consultation: if linked {
                SessionConsultation::Private
            } else {
                SessionConsultation::Public
            },
            ..State::default()
        };
        let guards = GuardValues {
            fact_current_authority: self.move_authorized(&request),
            event_revision: Some(request.expected_revision),
            fact_revision: Some(self.topology_revision()),
            fact_allowed_overlap: self.connection_authorized(&incumbent)
                && self.connection_authorized(&successor),
            // The service has reserved tenant quota. Each attachment has
            // capacity for one original and its outstanding completion.
            fact_reserved_capacity: !self.busy.contains_key(&incumbent)
                && !self.busy.contains_key(&successor),
            event_now: Some(self.now),
            fact_prepare_deadline: Some(request.deadline),
            fact_same_participant: inc.participant == suc.participant,
            fact_transfer_scope: inc.participant != suc.participant,
            fact_private_scope: linked,
            fact_private_audio_heard: heard,
            ..GuardValues::default()
        };
        let (flow, step) = self
            .model
            .begin(state, event, &guards)
            .map_err(|why| match why {
                Refusal::GuardRejected("currentRevision") => MoveError::StaleRevision,
                Refusal::GuardRejected("finiteCapacity") => MoveError::Busy,
                Refusal::GuardRejected("prepareInTime") => MoveError::InvalidRequest,
                Refusal::GuardRejected("sameParticipant" | "transferScope") => {
                    MoveError::WrongParticipant
                }
                _ => MoveError::NotPermitted,
            })?;
        let expected = Expected {
            attachments: vec![
                (incumbent.clone(), inc.generation),
                (successor.clone(), suc.generation),
            ],
            epochs: participants
                .iter()
                .map(|p| (p.clone(), self.epochs.get(p).copied().unwrap_or(0)))
                .collect(),
        };
        let candidate_generation = suc.generation;
        let target_stay = suc.stay;
        let original = request.original.clone();
        let mut effects = Vec::with_capacity(step.effects.len() + 1);
        for command in step.effects {
            effects.push(match command {
                Command::JournalReserveMoveAndOutbox => Effect::RecordIntent {
                    original: original.clone(),
                    digest: request.digest.clone(),
                },
                Command::AdapterPreparePrivateCandidate => Effect::Prepare {
                    original: original.clone(),
                    candidate: successor.clone(),
                    generation: candidate_generation,
                    required: request.required.clone(),
                },
                _ => return Err(MoveError::InvalidRequest),
            });
        }
        effects.push(Effect::Schedule {
            original: original.clone(),
            at: request.deadline,
            timer: TimerKind::Preparation,
        });
        self.scheduled.push(DeadlineChange::Arm(
            original.clone(),
            request.deadline,
            TimerKind::Preparation,
        ));
        let admitted = self.receipts.accept(&original, &request.digest);
        debug_assert!(
            matches!(admitted, Admission::New),
            "a held original reached accept"
        );
        if flow.selection() == Selection::Preparing {
            let changed = self.receipts.set(&original, ReceiptState::Preparing);
            debug_assert!(changed, "a new receipt moves on");
        }
        self.busy.insert(incumbent, original.clone());
        self.busy.insert(successor.clone(), original.clone());
        if let MoveVariant::ReplaceAttachment { .. } = request.variant {
            if let Some(a) = self.attachments.get_mut(&successor) {
                a.state = AttachmentState::Candidate(original.clone());
            }
        }
        let readiness = Readiness::new(candidate_generation, &request.required);
        self.moves.insert(
            original,
            Move {
                request,
                overlap: None,
                flow,
                readiness,
                expected,
                plan: None,
                issued_sender: false,
                target_stay,
                projected_cut: false,
                public_claim: None,
                cancel_on_nonpublication: false,
                linked_transfer: None,
                deferred: Vec::new(),
            },
        );
        Ok(AdmitOutcome::Accepted(effects))
    }

    /// The Store worker committed the durable reservation. Preparation starts
    /// now. A reservation that lands after the move was abandoned is released
    /// and can never activate a route.
    pub fn reserved(&mut self, original: &OriginalId) -> Vec<Effect> {
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        if !m.flow.awaiting_reservation() {
            return Vec::new();
        }
        let authorized = self.move_authorized(&m.request);
        let guards = GuardValues {
            event_custody_matches_fact_custody: m.request.original == *original,
            event_applied_witness: m.flow.awaiting_reservation(),
            event_now: Some(self.now),
            fact_prepare_deadline: Some(m.request.deadline),
            fact_target_authorized: authorized,
            ..GuardValues::default()
        };
        let mut effects = Vec::new();
        // A timed-out or revoked grant can race the writer completion.
        // Process the loss before applying the ordered writer's answer.
        if m.flow.selection() == Selection::Reserving {
            if guards.prepare_expired(Event::MoveReservationExpired) {
                effects.extend(self.abandon(original, Event::MoveReservationExpired));
            } else if !authorized {
                effects.extend(self.abandon(original, Event::MoveReservationWithdrawn));
            }
        }
        let m = self.moves.get_mut(original).expect("original held");
        let Ok(step) = m
            .flow
            .advance(Event::MoveReserved, guards, Witness::default())
        else {
            return effects;
        };
        for command in step.effects {
            match command {
                Command::AdapterPreparePrivateCandidate => {
                    self.receipts.set(original, ReceiptState::Preparing);
                    effects.push(Effect::Prepare {
                        original: original.clone(),
                        candidate: m.request.variant.successor().clone(),
                        generation: m.readiness.generation(),
                        required: m.request.required.clone(),
                    });
                }
                Command::ExecutorReleaseOriginalReservation => {
                    effects.push(Effect::ReleaseReservation {
                        original: original.clone(),
                    })
                }
                _ => unreachable!("unbound move.reserved effect"),
            }
        }
        effects
    }

    /// The store refused the durable reservation (duplicate original, quota).
    /// Model row ORCH-REPLACE/abort-reserve (`move.reserve-refused`, from
    /// `reserving` or `cancellingReservation`, guards `correlated` and
    /// `noSubmission`, to `incumbent`, no effects).
    ///
    /// Nothing was prepared (`noSubmission` holds: preparation starts only in
    /// [`Self::reserved`]), so the incumbent simply keeps serving: the
    /// affected attachments are released for other moves and the original's
    /// receipt says `Refused("reservation")`. No effect is emitted: there is
    /// no candidate to discard and no reservation to release or settle.
    /// Without this input a refused reservation held both attachments busy
    /// until the preparation deadline.
    ///
    /// A move already abandoned while reserving (the model's
    /// `cancellingReservation`: cancelled, expired or revoked) only learns
    /// that no late reservation will arrive. An answer for a move that is not
    /// awaiting its reservation (`correlated` fails) changes nothing.
    pub fn reserve_refused(&mut self, original: &OriginalId) -> Vec<Effect> {
        self.abandon(original, Event::MoveReserveRefused)
    }

    /// The adapter definitely refused to prepare the successor. The worker
    /// that prepares stops at the deadline of the move, which its timer
    /// reports too, and either may be first. From that tick on both mean that
    /// time ran out.
    pub fn prepare_refused(&mut self, original: &OriginalId) -> Vec<Effect> {
        let late = self.moves.get(original).is_some_and(|m| {
            m.flow.phase() == &MovePhase::Preparing && self.now >= m.request.deadline
        });
        self.abandon(
            original,
            if late {
                Event::MovePreparationExpired
            } else {
                Event::MovePreparationRefused
            },
        )
    }

    /// The call changed under a move still being prepared, so what was
    /// prepared no longer fits it. This is the chart turn of a refused
    /// preparation; only the receipt differs and says `Refused("conflict")`:
    /// nothing was applied and the same move can be asked for again at once.
    pub fn prepare_outdated(&mut self, original: &OriginalId) -> Vec<Effect> {
        if !matches!(self.phase(original), Some(MovePhase::Preparing)) {
            return Vec::new();
        }
        self.outdated = Some(original.clone());
        let effects = self.abandon(original, Event::MovePreparationRefused);
        self.outdated = None;
        effects
    }

    // ---- readiness ------------------------------------------------------

    /// One adapter observation for one track of one candidate generation.
    pub fn observe_ready(
        &mut self,
        original: &OriginalId,
        track: &TrackKey,
        generation: u64,
    ) -> (ReadyOutcome, Vec<Effect>) {
        let Some(m) = self.moves.get_mut(original) else {
            return (ReadyOutcome::Stale, Vec::new());
        };
        if m.flow.selection() != Selection::Preparing {
            return (ReadyOutcome::Stale, Vec::new());
        }
        let outcome = m.readiness.observe(track, generation);
        if matches!(
            outcome,
            ReadyOutcome::Satisfied { .. } | ReadyOutcome::AllReady
        ) {
            self.work.readiness_updates += 1;
        }
        let effects = if outcome == ReadyOutcome::AllReady {
            vec![Effect::Runnable {
                original: original.clone(),
            }]
        } else {
            Vec::new()
        };
        (outcome, effects)
    }
}
