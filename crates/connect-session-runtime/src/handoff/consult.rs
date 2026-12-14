//! Prepare and apply the private consultation, or release an unused reservation.
use super::*;

impl Handoffs {
    /// Admit a consultation. The remote keeps its call; nothing changes on
    /// any route until [`Handoffs::apply`].
    pub fn consult(
        &mut self,
        s: &Session,
        request: ConsultRequest,
    ) -> Result<Admitted, HandoffError> {
        if let Some(answer) = self.replay(&request.original, &request.digest) {
            return answer;
        }
        if s.receipt(&request.original).is_some() || self.links.contains_key(&request.original) {
            return Err(HandoffError::Conflict);
        }
        let named = [&request.remote, &request.primary, &request.candidate];
        if request.digest.is_empty()
            || request.required.is_empty()
            || request.primary_tracks.is_empty()
            || request.candidate_tracks.is_empty()
            || named[0] == named[1]
            || named[0] == named[2]
            || named[1] == named[2]
        {
            return Err(HandoffError::InvalidRequest);
        }
        let mut attachments = Vec::with_capacity(3);
        for c in named {
            match s.attachment(c) {
                None => return Err(HandoffError::UnknownAttachment),
                Some(a) if a.state != AttachmentState::Active => return Err(HandoffError::Busy),
                Some(a) => attachments.push((c.clone(), a.generation, a.participant.clone())),
            }
        }
        // The private set holds two distinct participants and excludes the
        // remote's participant.
        let (rp, pp, cp) = (&attachments[0].2, &attachments[1].2, &attachments[2].2);
        if rp == pp || rp == cp || pp == cp {
            return Err(HandoffError::WrongParticipant);
        }
        if named.iter().any(|c| self.by_connection.contains_key(*c)) {
            return Err(HandoffError::Busy);
        }
        if s.edges()
            .any(|e| e.source == request.candidate || e.receiver == request.candidate)
        {
            return Err(HandoffError::InvalidRequest);
        }
        let participants = [rp.clone(), pp.clone(), cp.clone()];
        let epochs = participants.clone().map(|p| {
            let e = s.epoch(&p);
            (p, e)
        });
        let mut it = attachments.into_iter().map(|(c, g, _)| (c, g));
        let attachments = [
            it.next().expect("three"),
            it.next().expect("three"),
            it.next().expect("three"),
        ];
        let candidate_generation = attachments[2].1;
        let original = request.original.clone();
        let mut effects = vec![HandoffEffect::RecordIntent {
            original: original.clone(),
            digest: request.digest.clone(),
            verb: Verb::Consult,
            linked: None,
        }];
        let phase = if request.durable {
            ConsultPhase::Reserving
        } else {
            effects.push(HandoffEffect::PrepareMuted {
                original: original.clone(),
                candidate: request.candidate.clone(),
                generation: candidate_generation,
                required: request.required.clone(),
            });
            ConsultPhase::Preparing
        };
        effects.push(HandoffEffect::Schedule {
            original: original.clone(),
            at: request.deadline,
            timer: TimerKind::Preparation,
        });
        let admitted = self.receipts.accept(&original, &request.digest);
        debug_assert!(
            matches!(admitted, Admission::New),
            "a held original reached accept"
        );
        if phase == ConsultPhase::Preparing {
            let changed = self.receipts.set(&original, ReceiptState::Preparing);
            debug_assert!(changed, "a new receipt moves on");
        }
        for c in named {
            self.by_connection.insert(c.clone(), original.clone());
        }
        let readiness = Readiness::new(candidate_generation, &request.required);
        self.consultations.insert(
            original,
            Consultation {
                request,
                participants,
                phase,
                readiness,
                attachments,
                epochs,
                held: Vec::new(),
                applied_generation: 0,
                ending: None,
                grants: Grants::default(),
            },
        );
        Ok(Admitted::Accepted(effects))
    }

    /// The Store worker committed the reservation. Preparation starts now; a
    /// reservation that lands after the consultation was abandoned is released.
    pub fn reserved(&mut self, original: &OriginalId) -> Vec<HandoffEffect> {
        if self.abandoned_reservations.remove(original) {
            return vec![HandoffEffect::ReleaseReservation {
                original: original.clone(),
            }];
        }
        let Some(k) = self.consultations.get_mut(original) else {
            return Vec::new();
        };
        if k.phase != ConsultPhase::Reserving {
            return Vec::new();
        }
        k.phase = ConsultPhase::Preparing;
        self.receipts.set(original, ReceiptState::Preparing);
        vec![HandoffEffect::PrepareMuted {
            original: original.clone(),
            candidate: k.request.candidate.clone(),
            generation: k.readiness.generation(),
            required: k.request.required.clone(),
        }]
    }

    /// The Store worker reports that an abandoned reservation never committed.
    pub fn reservation_absent(&mut self, original: &OriginalId) {
        self.abandoned_reservations.remove(original);
    }

    /// One adapter observation for one track of the candidate generation.
    pub fn observe_ready(
        &mut self,
        original: &OriginalId,
        track: &TrackKey,
        generation: u64,
    ) -> (ReadyOutcome, Vec<HandoffEffect>) {
        let Some(k) = self.consultations.get_mut(original) else {
            return (ReadyOutcome::Stale, Vec::new());
        };
        if k.phase != ConsultPhase::Preparing {
            return (ReadyOutcome::Stale, Vec::new());
        }
        let outcome = k.readiness.observe(track, generation);
        let effects = if outcome == ReadyOutcome::AllReady {
            vec![HandoffEffect::Runnable {
                original: original.clone(),
            }]
        } else {
            Vec::new()
        };
        (outcome, effects)
    }

    fn changed(s: &Session, k: &Consultation) -> bool {
        k.attachments
            .iter()
            .any(|(c, g)| s.attachment(c).map(|a| a.generation) != Some(*g))
            || k.epochs.iter().any(|(p, e)| s.epoch(p) != *e)
            || s.attachment(&k.request.candidate).map(|a| a.generation)
                != Some(k.readiness.generation())
    }

    /// Apply the private audience in this owner turn: the exclusion fence,
    /// the private bridge and the hold, published together.
    pub fn apply(
        &mut self,
        s: &mut Session,
        original: &OriginalId,
        now: u64,
    ) -> Result<Vec<HandoffEffect>, ApplyRefusal> {
        let k = self
            .consultations
            .get(original)
            .ok_or(ApplyRefusal::NotPreparing)?;
        if k.phase != ConsultPhase::Preparing {
            return Err(ApplyRefusal::NotPreparing);
        }
        if now >= k.request.deadline {
            return Err(ApplyRefusal::Expired);
        }
        if !k.readiness.ready() {
            return Err(ApplyRefusal::NotReady);
        }
        let (primary, candidate) = (&k.request.primary, &k.request.candidate);
        if Self::changed(s, k)
            || s.edges()
                .any(|e| &e.source == candidate || &e.receiver == candidate)
        {
            return Err(ApplyRefusal::Changed);
        }
        let held: Vec<Edge> = s
            .edges()
            .filter(|e| &e.source == primary || &e.receiver == primary)
            .cloned()
            .collect();
        let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
        for edge in held.iter().filter(|e| &e.source == primary) {
            changes
                .entry(edge.receiver.clone())
                .or_insert_with(|| programme(s, &edge.receiver))
                .remove(&(primary.clone(), edge.track.clone()));
        }
        changes.insert(
            primary.clone(),
            k.request
                .candidate_tracks
                .iter()
                .map(|t| (candidate.clone(), t.clone()))
                .collect(),
        );
        changes.insert(
            candidate.clone(),
            k.request
                .primary_tracks
                .iter()
                .map(|t| (primary.clone(), t.clone()))
                .collect(),
        );
        let applied = match set_programmes(s, changes) {
            Ok(effects) => effects,
            Err(MoveError::Busy) => {
                self.pending.insert(original.clone());
                return Err(ApplyRefusal::Busy);
            }
            Err(_) => return Err(ApplyRefusal::Changed),
        };
        self.pending.remove(original);
        let route_generation = s.route_generation();
        let k = self.consultations.get_mut(original).expect("checked above");
        k.grants = Grants::resolve(s, held.iter().flat_map(|e| [&e.source, &e.receiver]));
        k.held = held;
        k.applied_generation = route_generation;
        k.phase = ConsultPhase::Active { route_generation };
        let outcome = Outcome::Applied { route_generation };
        self.receipts.set(original, outcome.receipt());
        let mut effects: Vec<HandoffEffect> = session(applied).collect();
        effects.push(HandoffEffect::StartHold {
            original: original.clone(),
            remote: k.request.remote.clone(),
            treatment: k.request.hold,
        });
        effects.push(HandoffEffect::Settle {
            original: original.clone(),
            outcome,
        });
        Ok(effects)
    }

    /// The adapter definitely refused to prepare the candidate.
    pub fn prepare_refused(&mut self, original: &OriginalId) -> Vec<HandoffEffect> {
        match self.consultations.get(original).map(|k| &k.phase) {
            Some(ConsultPhase::Preparing) => {
                self.abandon(original, Outcome::Refused("preparation"))
            }
            _ => Vec::new(),
        }
    }

    /// A typed deadline fired. Another kind, an early, late or repeated
    /// wakeup is a no-op.
    pub fn expire(
        &mut self,
        original: &OriginalId,
        timer: TimerKind,
        now: u64,
    ) -> Vec<HandoffEffect> {
        match self.consultations.get(original) {
            Some(k)
                if timer == TimerKind::Preparation
                    && !k.phase.private_floor()
                    && now >= k.request.deadline =>
            {
                self.abandon(original, Outcome::Expired)
            }
            _ => Vec::new(),
        }
    }

    /// Cancel a consultation that has not applied. An applied one ends only
    /// by handoff or return.
    pub fn cancel(&mut self, original: &OriginalId) -> Result<Vec<HandoffEffect>, HandoffError> {
        match self.consultations.get(original) {
            Some(k) if !k.phase.private_floor() => Ok(self.abandon(original, Outcome::Cancelled)),
            Some(_) => Err(HandoffError::NotPreparing),
            None => match self.receipts.get(original).map(|r| &r.state) {
                Some(ReceiptState::Cancelled) => Ok(Vec::new()),
                Some(_) => Err(HandoffError::NotPreparing),
                None => Err(HandoffError::UnknownOriginal),
            },
        }
    }

    pub(super) fn abandon(
        &mut self,
        original: &OriginalId,
        outcome: Outcome,
    ) -> Vec<HandoffEffect> {
        let k = self.forget(original).expect("caller checked");
        self.receipts.set(original, outcome.receipt());
        let settle = HandoffEffect::Settle {
            original: original.clone(),
            outcome,
        };
        if k.phase == ConsultPhase::Reserving {
            // Nothing was prepared. The ordered writer reports how the
            // RecordIntent turned out: a reservation that lands later is
            // released by `reserved`; one that never lands is reported to
            // `reservation_absent`. No durable state is read at run time.
            self.abandoned_reservations.insert(original.clone());
            return vec![settle];
        }
        vec![
            HandoffEffect::Discard {
                original: original.clone(),
                candidate: k.request.candidate.clone(),
            },
            HandoffEffect::ReleaseReservation {
                original: original.clone(),
            },
            settle,
        ]
    }
}
