//! Restore the original programme and settle once the private candidate retires.
use super::*;

impl Handoffs {
    /// Admit a return and restore the held programme in this turn when no cut
    /// in flight blocks it.
    pub fn return_to_retained(
        &mut self,
        s: &mut Session,
        request: ReturnRequest,
    ) -> Result<Admitted, HandoffError> {
        if let Some(answer) = self.replay(&request.original, &request.digest) {
            return answer;
        }
        if s.receipt(&request.original).is_some() || self.links.contains_key(&request.original) {
            return Err(HandoffError::Conflict);
        }
        if request.digest.is_empty() {
            return Err(HandoffError::InvalidRequest);
        }
        let k = self
            .consultations
            .get_mut(&request.consultation)
            .ok_or(HandoffError::UnknownOriginal)?;
        if !matches!(k.phase, ConsultPhase::Active { .. }) {
            return Err(HandoffError::NotActive);
        }
        if request.retained != k.request.remote {
            return Err(HandoffError::InvalidRequest);
        }
        let original = request.original.clone();
        k.phase = ConsultPhase::Returning {
            ret: original.clone(),
        };
        let admitted = self.receipts.accept(&original, &request.digest);
        debug_assert!(
            matches!(admitted, Admission::New),
            "a held original reached accept"
        );
        let changed = self.receipts.set(&original, ReceiptState::Publishing);
        debug_assert!(changed, "a new receipt moves on");
        let mut effects = vec![HandoffEffect::RecordIntent {
            original: original.clone(),
            digest: request.digest.clone(),
            verb: Verb::Return,
            linked: Some(request.consultation.clone()),
        }];
        let grants = Grants::resolve(s, k.held.iter().flat_map(|e| [&e.source, &e.receiver]));
        self.returns.insert(
            original.clone(),
            Return {
                request,
                phase: ReturnPhase::Restoring,
                grants,
            },
        );
        effects.extend(self.restore_for_return(s, &original));
        Ok(Admitted::Accepted(effects))
    }

    pub(super) fn restore_for_return(
        &mut self,
        s: &mut Session,
        ret: &OriginalId,
    ) -> Vec<HandoffEffect> {
        let r = &self.returns[ret];
        if r.phase != ReturnPhase::Restoring {
            return Vec::new();
        }
        let cid = r.request.consultation.clone();
        let k = &self.consultations[&cid];
        let (candidate, remote) = (&k.request.candidate, &k.request.remote);
        // The candidate's routes are removed by its detach below, in this
        // same turn, so the primary's programme only gains held routes.
        let mut changes: BTreeMap<ConnectionId, Programme> = BTreeMap::new();
        for edge in &k.held {
            if r.grants.route(s, &edge.source, &edge.receiver)
                && r.request
                    .authorized
                    .contains(&(edge.source.clone(), edge.receiver.clone()))
            {
                changes
                    .entry(edge.receiver.clone())
                    .or_insert_with(|| programme(s, &edge.receiver))
                    .insert((edge.source.clone(), edge.track.clone()));
            }
        }
        let restored = match set_programmes(s, changes) {
            Ok(effects) => effects,
            Err(MoveError::Busy) => {
                self.pending.insert(ret.clone());
                return Vec::new();
            }
            Err(other) => {
                debug_assert!(false, "return restoration refused: {other:?}");
                Vec::new()
            }
        };
        let candidate = candidate.clone();
        let remote = remote.clone();
        let candidate_live = live(s, &candidate);
        // The candidate stays private for life: detach fences its sending and
        // removes its routes in this same turn.
        let detached = s.detach(&candidate);
        let remote_continuing = live(s, &remote);
        let route_generation = s.route_generation();
        self.forget(&cid);
        self.pending.remove(ret);
        let mut effects: Vec<HandoffEffect> = session(restored).chain(session(detached)).collect();
        if remote_continuing {
            effects.push(HandoffEffect::StopHold {
                original: ret.clone(),
                remote,
            });
        }
        self.returns.get_mut(ret).expect("present").phase = ReturnPhase::AwaitingRetirement {
            route_generation,
            remote_continuing,
        };
        if candidate_live {
            effects.push(HandoffEffect::CloseCandidate {
                original: ret.clone(),
                candidate,
            });
        } else {
            // Its retirement was already observed when it departed.
            effects.extend(self.candidate_retired(ret));
        }
        effects
    }

    /// The candidate's native lifetime is observed retired. The return
    /// completes.
    pub fn candidate_retired(&mut self, ret: &OriginalId) -> Vec<HandoffEffect> {
        let Some(Return {
            phase:
                ReturnPhase::AwaitingRetirement {
                    route_generation,
                    remote_continuing,
                },
            ..
        }) = self.returns.get(ret).cloned()
        else {
            return Vec::new();
        };
        self.returns.remove(ret);
        let outcome = Outcome::Returned {
            route_generation,
            remote_continuing,
        };
        self.receipts.set(ret, outcome.receipt());
        vec![HandoffEffect::Settle {
            original: ret.clone(),
            outcome,
        }]
    }
}
