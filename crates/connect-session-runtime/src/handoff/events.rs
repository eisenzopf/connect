//! Handle blocked route changes, lost connections and permission withdrawals.
use super::*;

impl Handoffs {
    /// Retry programme changes that a cut in flight was blocking. Called by
    /// [`Handoffs::cut_completed`]; call it after any other executor step
    /// that ends a cut in flight.
    pub fn retry_pending(&mut self, s: &mut Session, now: u64) -> Vec<HandoffEffect> {
        let mut effects = Vec::new();
        for original in std::mem::take(&mut self.pending) {
            if self.returns.contains_key(&original) {
                effects.extend(self.restore_for_return(s, &original));
                continue;
            }
            let Some(k) = self.consultations.get(&original) else {
                continue;
            };
            match k.phase {
                ConsultPhase::Restoring { .. } => {
                    effects.extend(self.restore_after_handoff(s, &original))
                }
                ConsultPhase::Ending { ref revoked } => {
                    let revoked = revoked.clone();
                    effects.extend(self.end_context(s, &original, revoked))
                }
                ConsultPhase::Preparing => {
                    // Busy re-queues itself; any other refusal waits for its
                    // deadline, cancellation or revocation.
                    if let Ok(applied) = self.apply(s, &original, now) {
                        effects.extend(applied);
                    }
                }
                _ => {}
            }
        }
        effects
    }

    /// The connection ended (call after [`Session::detach`]). A consultation
    /// that has not applied is revoked. After it applied, the private floor
    /// stays until an authorized return or handoff ends it.
    pub fn connection_ended(&mut self, connection: &ConnectionId) -> Vec<HandoffEffect> {
        let Some(cid) = self.by_connection.get(connection).cloned() else {
            return Vec::new();
        };
        if self.consultations[&cid].phase.private_floor() {
            return Vec::new();
        }
        self.abandon(&cid, Outcome::Revoked)
    }

    /// Seam for the shared `binding` module: a `Fence` whose holder is a
    /// consultation party's entry (credential revoked or source lease ended)
    /// lands here with the fenced connection.
    ///
    /// - Before the audience applies, the consultation is revoked.
    /// - After it applied, the connection's routes and sending are fenced in
    ///   this turn ([`Session::detach`]). If it was the agent (primary) or the
    ///   consultant (candidate), the private context ends: at once when it is
    ///   `Active`; after the outcome of a linked handoff cut in flight; and a
    ///   handoff that has not cut is revoked with it. A handoff or return
    ///   already restoring finishes without the fenced connection. If it was
    ///   the remote, the floor stays, as for a departure.
    ///
    /// Ending the context closes the candidate (private for life) and stops
    /// the hold. If the consultant was revoked it works like an automatic
    /// return: the agent's held routes come back where they still pass the
    /// current direction-aware checks. If the agent was revoked the remote
    /// is left alone and [`HandoffEffect::RemoteAlone`] tells the
    /// application. A linked handoff whose successor was revoked while its
    /// cut was in flight settles as [`Outcome::RevokedAtCut`] when the cut
    /// publishes; read its status from [`Handoffs::receipt`], which then
    /// holds the revoked answer while the executor's receipt still says
    /// published.
    pub fn binding_lost(
        &mut self,
        s: &mut Session,
        consultation: &OriginalId,
        connection: &ConnectionId,
    ) -> Vec<HandoffEffect> {
        let Some(k) = self.consultations.get_mut(consultation) else {
            return Vec::new();
        };
        let private = connection == &k.request.primary || connection == &k.request.candidate;
        if !private && connection != &k.request.remote {
            return Vec::new();
        }
        if !k.phase.private_floor() {
            return self.abandon(consultation, Outcome::Revoked);
        }
        let phase = k.phase.clone();
        if private {
            k.ending = Some(connection.clone());
        }
        let mut effects: Vec<HandoffEffect> = session(s.detach(connection)).collect();
        if !private {
            return effects;
        }
        match phase {
            ConsultPhase::Active { .. } => {
                effects.extend(self.end_context(s, consultation, connection.clone()))
            }
            // The detach revoked a move that had not cut; one in flight ends
            // the context when its outcome is known.
            ConsultPhase::Committing { handoff } => effects.extend(self.observe_move(s, &handoff)),
            // Restoration skips connections that are no longer live and ends
            // the context when it completes.
            _ => {}
        }
        effects
    }

    /// End an applied context after a private party's credential was revoked.
    pub(super) fn end_context(
        &mut self,
        s: &mut Session,
        cid: &OriginalId,
        revoked: ConnectionId,
    ) -> Vec<HandoffEffect> {
        let Some(k) = self.consultations.get(cid) else {
            return Vec::new();
        };
        let (primary, candidate, remote) = (
            k.request.primary.clone(),
            k.request.candidate.clone(),
            k.request.remote.clone(),
        );
        // The consultant was revoked: end like an automatic return. The
        // agent's held routes come back where they still pass the current
        // direction-aware checks; none is restored on the old grant alone.
        let mut restored = Vec::new();
        // A revoked agent was detached before this point, so `live` covers
        // it; the candidate's routes go with its detach below.
        if live(s, &primary) {
            let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
            for edge in &k.held {
                if k.grants.route(s, &edge.source, &edge.receiver) {
                    changes
                        .entry(edge.receiver.clone())
                        .or_insert_with(|| programme(s, &edge.receiver))
                        .insert((edge.source.clone(), edge.track.clone()));
                }
            }
            match set_programmes(s, changes) {
                Ok(effects) => restored = effects,
                Err(MoveError::Busy) => {
                    if let Some(k) = self.consultations.get_mut(cid) {
                        k.phase = ConsultPhase::Ending { revoked };
                    }
                    self.pending.insert(cid.clone());
                    return Vec::new();
                }
                Err(other) => debug_assert!(false, "end restoration refused: {other:?}"),
            }
        }
        self.forget(cid);
        let candidate_live = live(s, &candidate);
        let mut effects: Vec<HandoffEffect> = session(restored)
            .chain(session(s.detach(&candidate)))
            .collect();
        if candidate_live {
            effects.push(HandoffEffect::CloseCandidate {
                original: cid.clone(),
                candidate,
            });
        }
        if live(s, &remote) {
            effects.push(HandoffEffect::StopHold {
                original: cid.clone(),
                remote: remote.clone(),
            });
            // Nobody is left for the remote: the agent was revoked, or it had
            // already departed when the consultant was revoked.
            if !live(s, &primary) {
                effects.push(HandoffEffect::RemoteAlone {
                    original: cid.clone(),
                    remote,
                });
            }
        }
        effects.push(HandoffEffect::ContextEnded {
            consultation: cid.clone(),
            revoked,
        });
        effects
    }

    /// A policy owner published a new epoch for `participant` (call after
    /// [`Session::withdraw`]). A consultation that has not applied and
    /// involves the participant is revoked; the executor already withdrew
    /// exactly the affected routes of an applied one.
    /// The direction is recorded for the routes linked handoffs and returns
    /// install later, so only routes in the withdrawn direction are dropped.
    pub fn withdrawn(
        &mut self,
        s: &Session,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
    ) -> Vec<HandoffEffect> {
        let epoch = s.epoch(participant);
        for link in self.links.values_mut() {
            link.grants.record(participant, withdrawal, epoch);
        }
        for r in self.returns.values_mut() {
            r.grants.record(participant, withdrawal, epoch);
        }
        for k in self.consultations.values_mut() {
            k.grants.record(participant, withdrawal, epoch);
        }
        let revoked: Vec<OriginalId> = self
            .consultations
            .iter()
            .filter(|(_, k)| !k.phase.private_floor())
            .filter(|(_, k)| {
                k.epochs
                    .iter()
                    .any(|(p, e)| p == participant && s.epoch(p) != *e)
            })
            .map(|(o, _)| o.clone())
            .collect();
        let mut effects = Vec::new();
        for o in &revoked {
            effects.extend(self.abandon(o, Outcome::Revoked));
        }
        effects
    }
}
