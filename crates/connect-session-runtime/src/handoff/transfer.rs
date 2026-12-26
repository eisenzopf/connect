//! Transfer responsibility through the move executor and restore the held routes.
use super::*;

impl Handoffs {
    /// Admit a handoff as a [`MoveVariant::TransferResponsibility`] move on
    /// the shared executor. Readiness, the guarded cut and its outcome are the
    /// executor's; feed cut outcomes through [`Handoffs::cut_completed`].
    pub fn handoff(
        &mut self,
        s: &mut Session,
        request: HandoffRequest,
    ) -> Result<Admitted, HandoffError> {
        if self.receipts.get(&request.original).is_some() {
            return Err(HandoffError::Conflict);
        }
        let link = match &request.consultation {
            None => {
                if self.by_connection.contains_key(&request.from_connection)
                    || self.by_connection.contains_key(&request.to_connection)
                {
                    return Err(HandoffError::Busy);
                }
                None
            }
            Some(cid) => {
                let k = self
                    .consultations
                    .get(cid)
                    .ok_or(HandoffError::UnknownOriginal)?;
                match &k.phase {
                    ConsultPhase::Active { .. } => {}
                    // The executor answers the replay of this same handoff.
                    ConsultPhase::Committing { handoff } if handoff == &request.original => {}
                    _ => return Err(HandoffError::NotActive),
                }
                if request.from_connection != k.request.primary
                    || request.to_connection != k.request.candidate
                {
                    return Err(HandoffError::InvalidRequest);
                }
                if request.from != k.participants[1] || request.to != k.participants[2] {
                    return Err(HandoffError::WrongParticipant);
                }
                // The epochs the audience sets were resolved under: every
                // connection a mapped route can touch.
                let grants = Grants::resolve(
                    s,
                    k.held
                        .iter()
                        .flat_map(|e| [&e.source, &e.receiver])
                        .chain([&k.request.primary, &k.request.candidate]),
                );
                Some(Link {
                    grants,
                    consultation: cid.clone(),
                    disposition: request.disposition,
                    successor_may_receive: request.successor_may_receive.clone(),
                    successor_audience: request.successor_audience.clone(),
                    observer_may_receive: request.observer_may_receive.clone(),
                })
            }
        };
        let original = request.original.clone();
        let linked = request.consultation.clone();
        let admitted = s
            .admit_move(
                MoveRequest {
                    engagement: request.engagement,
                    expected_revision: request.expected_revision,
                    original: original.clone(),
                    digest: request.digest,
                    variant: MoveVariant::TransferResponsibility {
                        from: request.from,
                        from_connection: request.from_connection,
                        to: request.to,
                        to_connection: request.to_connection,
                        disposition: request.disposition,
                        scope: request.scope,
                    },
                    required: request.required,
                    deadline: request.deadline,
                    drain: None,
                    durable: request.durable,
                    successor_may_receive: request.successor_may_receive,
                },
                linked.as_ref().map(|id| (id, request.private_audio_heard)),
            )
            .map_err(HandoffError::Move)?;
        let effects = match admitted {
            AdmitOutcome::Replay(receipt) => return Ok(Admitted::Replay(receipt)),
            AdmitOutcome::Accepted(effects) => effects,
        };
        if let Some(link) = link {
            let k = self
                .consultations
                .get_mut(&link.consultation)
                .expect("checked above");
            k.phase = ConsultPhase::Committing {
                handoff: original.clone(),
            };
            self.links.insert(original, link);
        }
        let effects = effects
            .into_iter()
            .map(|e| match e {
                Effect::RecordIntent { original, digest } => HandoffEffect::RecordIntent {
                    original,
                    digest,
                    verb: Verb::Handoff,
                    linked: linked.clone(),
                },
                other => HandoffEffect::Session(other),
            })
            .collect();
        Ok(Admitted::Accepted(effects))
    }

    /// Feed the adapter's publication result for any move in this Session.
    /// A consultation-linked handoff that published restores its held
    /// programme in this turn; programme changes a finished cut was blocking
    /// are retried here.
    pub fn cut_completed(
        &mut self,
        s: &mut Session,
        attempt: &CutAttempt,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<HandoffEffect>, MoveError> {
        let original = &attempt.original;
        let mut effects: Vec<HandoffEffect> =
            session(s.complete_cut(attempt, outcome, now)?).collect();
        // A linked handoff whose successor was revoked while its cut was in
        // flight settles as revoked, not as a success, with the generation
        // the cut published.
        let revoked_successor = self.links.get(original).is_some_and(|l| {
            self.consultations
                .get(&l.consultation)
                .is_some_and(|k| k.ending.as_ref() == Some(&k.request.candidate))
        });
        if revoked_successor {
            let published = s.phase(original).and_then(|p| match p {
                MovePhase::Draining {
                    route_generation, ..
                }
                | MovePhase::Alone {
                    route_generation, ..
                } => Some(*route_generation),
                _ => None,
            });
            if let Some(route_generation) = published {
                let digest = s
                    .receipt(original)
                    .map(|r| r.digest.clone())
                    .unwrap_or_default();
                effects.retain(|e| {
                    !matches!(e, HandoffEffect::Session(Effect::Settle { original: o, .. }) if o == original)
                });
                let outcome = Outcome::RevokedAtCut { route_generation };
                let admitted = self.receipts.accept(original, &digest);
                debug_assert!(
                    matches!(admitted, Admission::New),
                    "a held original reached accept"
                );
                let changed = self.receipts.set(original, outcome.receipt());
                debug_assert!(changed, "a new receipt moves on");
                effects.push(HandoffEffect::Settle {
                    original: original.clone(),
                    outcome,
                });
                let k = &self.consultations[&self.links[original].consultation];
                if live(s, &k.request.remote) {
                    effects.push(HandoffEffect::RemoteAlone {
                        original: original.clone(),
                        remote: k.request.remote.clone(),
                    });
                }
            }
        }
        effects.extend(self.observe_move(s, original));
        effects.extend(self.retry_pending(s, now));
        Ok(effects)
    }

    /// Learn the current phase of a handoff move after any executor call that
    /// can end it (`cancel`, `expire`, `withdraw`, `detach`, `end`). A move
    /// that ended without publishing gives the consultation back to `Active`.
    pub fn observe_move(&mut self, s: &mut Session, original: &OriginalId) -> Vec<HandoffEffect> {
        let Some(link) = self.links.get(original) else {
            return Vec::new();
        };
        let cid = link.consultation.clone();
        match s.phase(original) {
            Some(p) if p.published() => {
                if let Some(k) = self.consultations.get_mut(&cid) {
                    if k.phase
                        == (ConsultPhase::Committing {
                            handoff: original.clone(),
                        })
                    {
                        k.phase = ConsultPhase::Restoring {
                            handoff: original.clone(),
                        };
                        return self.restore_after_handoff(s, &cid);
                    }
                }
                Vec::new()
            }
            Some(p) if p.is_terminal() => {
                self.links.remove(original);
                let Some(k) = self.consultations.get_mut(&cid) else {
                    return Vec::new();
                };
                if let Some(revoked) = k.ending.clone() {
                    return self.end_context(s, &cid, revoked);
                }
                k.phase = ConsultPhase::Active {
                    route_generation: k.applied_generation,
                };
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Map the held programme through the transfer: routes from the primary
    /// now come from the successor, routes into the primary now reach the
    /// successor, and an observing primary keeps its authorized receive
    /// routes. Each mapped route needs the policy owner's permission.
    pub(super) fn restore_after_handoff(
        &mut self,
        s: &mut Session,
        cid: &OriginalId,
    ) -> Vec<HandoffEffect> {
        let k = &self.consultations[cid];
        let ConsultPhase::Restoring { handoff } = &k.phase else {
            return Vec::new();
        };
        let handoff = handoff.clone();
        let link = &self.links[&handoff];
        let (primary, successor) = (&k.request.primary, &k.request.candidate);
        // The successor's connection may have ended while the cut was in
        // flight: then nothing is mapped onto it.
        let successor_live = live(s, successor);
        // Each mapped route needs its source still allowed to send and its
        // receiver still allowed to receive, as resolved at admission: a
        // withdrawal before, during or after the cut drops only the routes
        // in the withdrawn direction.
        let ok = |from: &ConnectionId, to: &ConnectionId| link.grants.route(s, from, to);
        let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
        let mut add =
            |s: &Session, receiver: &ConnectionId, source: &ConnectionId, track: &TrackId| {
                changes
                    .entry(receiver.clone())
                    .or_insert_with(|| programme(s, receiver))
                    .insert((source.clone(), track.clone()));
            };
        for edge in &k.held {
            if &edge.source == primary {
                let y = &edge.receiver;
                if successor_live
                    && y != successor
                    && ok(successor, y)
                    && link.successor_audience.contains(y)
                {
                    add(s, y, successor, &edge.track);
                }
            } else {
                // Held routes never touch the candidate (it had none when the
                // audience applied), and `ok` refuses a source that has ended.
                let x = &edge.source;
                if successor_live && ok(x, successor) && link.successor_may_receive.contains(x) {
                    add(s, successor, x, &edge.track);
                }
                if link.disposition == Disposition::Observe
                    && ok(x, primary)
                    && link.observer_may_receive.contains(x)
                {
                    add(s, primary, x, &edge.track);
                }
            }
        }
        let restored = match set_programmes(s, changes) {
            Ok(effects) => effects,
            Err(MoveError::Busy) => {
                self.pending.insert(cid.clone());
                return Vec::new();
            }
            // Liveness is checked above, so only a cut in flight can refuse.
            // Never panic inside an owner turn: restore nothing instead.
            Err(other) => {
                debug_assert!(false, "restoration refused: {other:?}");
                Vec::new()
            }
        };
        self.links.remove(&handoff);
        let k = self.forget(cid).expect("present");
        let mut effects: Vec<HandoffEffect> = session(restored).collect();
        if live(s, &k.request.remote) {
            effects.push(HandoffEffect::StopHold {
                original: handoff,
                remote: k.request.remote,
            });
        }
        effects
    }
}
