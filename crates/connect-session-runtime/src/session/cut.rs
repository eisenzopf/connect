//! The guarded cut and its physical outcome, including reconciliation.
use super::*;
use connect_orchestration::typed::connection_selection::Guards;

impl Session {
    /// Compare the move's recorded generations with the current ones and, if
    /// nothing changed, hand the adapter one exact cut plan.
    pub fn begin_cut(&mut self, original: &OriginalId, now: u64) -> Result<CutPlan, CutRefusal> {
        self.at(now);
        let Some(m) = self.moves.get(original) else {
            return Err(CutRefusal::NotPreparing);
        };
        let successor = m.request.variant.successor();
        let binding_current = m
            .expected
            .attachments
            .iter()
            .all(|(c, g)| self.attachments.get(c).is_some_and(|a| a.generation == *g))
            && self
                .attachments
                .get(successor)
                .is_some_and(|a| a.generation == m.readiness.generation());
        let guards = GuardValues {
            event_custody_matches_fact_custody: m.request.original == *original,
            event_revision: Some(m.request.expected_revision),
            fact_revision: Some(self.topology_revision()),
            event_binding_matches_fact_binding: binding_current
                && m.expected
                    .epochs
                    .iter()
                    .all(|(p, epoch)| self.epochs.get(p) == Some(epoch)),
            fact_allowed_overlap: self.connection_authorized(m.request.variant.incumbent())
                && self.connection_authorized(successor),
            fact_required_tracks_matches_event_ready_tracks: m.readiness.ready(),
            fact_current_authority: self.move_authorized(&m.request),
            event_now: Some(self.now),
            fact_prepare_deadline: Some(m.request.deadline),
            ..GuardValues::default()
        };
        if matches!(m.flow.phase(), MovePhase::Preparing)
            && !self.publishing.is_empty()
            && m.readiness.ready()
            && guards.prepare_in_time(Event::MovePublishRequest)
        {
            if let Some(blocker) = self.overlapping_cut(m.request.variant.incumbent()) {
                self.cut_waiters.insert(original.clone(), blocker);
                return Err(CutRefusal::NotReady);
            }
        }
        if self.topology_revision() >= 9_007_199_254_740_990 {
            return Err(CutRefusal::Changed);
        }
        let expired = guards.prepare_expired(Event::MovePreparationExpired);
        let route_generation = self
            .route_generation
            .checked_add(1)
            .ok_or(CutRefusal::Changed)?;
        let sequence = self.next_cut.checked_add(1).ok_or(CutRefusal::Changed)?;
        let m = self.moves.get_mut(original).expect("original held");
        let step = m
            .flow
            .advance(
                Event::MovePublishRequest,
                guards,
                Witness {
                    route_generation,
                    ..Witness::default()
                },
            )
            .map_err(|why| match (why, m.flow.selection()) {
                (_, Selection::PublishPending | Selection::Uncertain) => CutRefusal::InFlight,
                (_, Selection::Preparing) if expired => CutRefusal::Expired,
                (_, Selection::Preparing) if !m.readiness.ready() => CutRefusal::NotReady,
                (Refusal::GuardRejected(_), _) => CutRefusal::Changed,
                _ => CutRefusal::NotPreparing,
            })?;
        // The cut is issued only if the chart emitted its compare operation.
        assert_eq!(step.effects, &[Command::CoreCompareAndPublishOriginal]);
        self.next_cut = sequence;
        self.cut_waiters.remove(original);
        self.publishing.insert(original.clone());
        self.work.cut_attempts += 1;
        let incumbent = m.request.variant.incumbent().clone();
        let successor = m.request.variant.successor().clone();
        let keep_receive = match &m.request.variant {
            MoveVariant::ReplaceAttachment { .. } => m.request.drain.is_some(),
            MoveVariant::TransferResponsibility { disposition, .. } => {
                *disposition == Disposition::Observe
            }
        };
        let audio_only = m.overlap.is_some();
        let may_receive = m.request.successor_may_receive.clone();
        let mut plan = CutPlan {
            attempt: CutAttempt {
                original: original.clone(),
                route_generation,
                sequence,
            },
            switch_sources: Vec::new(),
            add_receivers: Vec::new(),
            remove: Vec::new(),
            fence_senders: vec![incumbent.clone()],
        };
        for edge in self.edges_of(&incumbent) {
            if edge.source == incumbent {
                if edge.receiver == successor {
                    // The private leg between the transfer parties closes.
                    plan.remove.push(edge);
                } else {
                    plan.switch_sources.push(edge);
                }
            } else {
                if edge.source != successor && may_receive.contains(&edge.source) {
                    let added = Edge {
                        source: edge.source.clone(),
                        receiver: successor.clone(),
                        track: edge.track.clone(),
                    };
                    if !self.edges.contains_key(&added) {
                        plan.add_receivers.push(added);
                    }
                }
                if !keep_receive || (audio_only && edge.track.as_str() != "audio") {
                    plan.remove.push(edge);
                }
            }
        }
        let issued_sender = self.may_send(&successor);
        let m = self.moves.get_mut(original).expect("checked above");
        m.issued_sender = issued_sender;
        m.projected_cut = false;
        m.plan = Some(plan.clone());
        self.scheduled.push(DeadlineChange::Disarm(
            original.clone(),
            m.request.deadline,
            TimerKind::Preparation,
        ));
        self.receipts.set(original, ReceiptState::Publishing);
        Ok(plan)
    }

    fn overlapping_cut(&self, incumbent: &ConnectionId) -> Option<OriginalId> {
        self.by_connection.get(incumbent)?.iter().find_map(|edge| {
            let other = if &edge.source == incumbent {
                &edge.receiver
            } else {
                &edge.source
            };
            let original = self.busy.get(other)?;
            self.publishing.contains(original).then(|| original.clone())
        })
    }

    /// A coordinator can join an already-issued decision before the external
    /// action starts. Capture this token at that boundary, never on reply.
    pub fn issued_cut(&self, original: &OriginalId) -> Option<&CutAttempt> {
        self.moves.get(original)?.plan.as_ref().map(|p| &p.attempt)
    }

    /// The plan and token form one immutable instruction. A replay of the
    /// same token with altered fences or edges cannot claim delivery.
    pub fn owns_cut(&self, plan: &CutPlan) -> bool {
        self.moves
            .get(&plan.attempt.original)
            .and_then(|m| m.plan.as_ref())
            == Some(plan)
    }

    /// Core selected `carried` of the edges that the issued plan would give to
    /// the successor. Issue that smaller plan under the same attempt. An edge
    /// left out is removed at the cut with everything else that leaves the
    /// incumbent, so no later table can bring it back. The adapter has not
    /// been given the plan yet, so nothing is recalled.
    pub fn narrow_cut(&mut self, issued: &CutPlan, carried: &BTreeSet<Edge>) -> Option<CutPlan> {
        if !self.owns_cut(issued) {
            return None;
        }
        let m = self.moves.get_mut(&issued.attempt.original)?;
        if !matches!(m.flow.phase(), MovePhase::CutInFlight { .. }) {
            return None;
        }
        let (incumbent, successor) = (
            m.request.variant.incumbent().clone(),
            m.request.variant.successor().clone(),
        );
        let mut plan = issued.clone();
        let mut dropped = Vec::new();
        plan.switch_sources.retain(|edge| {
            let kept = carried.contains(&Edge {
                source: successor.clone(),
                ..edge.clone()
            });
            if !kept {
                dropped.push(edge.clone());
            }
            kept
        });
        plan.add_receivers.retain(|edge| {
            let kept = carried.contains(edge);
            if !kept {
                dropped.push(Edge {
                    receiver: incumbent.clone(),
                    ..edge.clone()
                });
            }
            kept
        });
        // Core and the Session cut one set. An edge that only Core selected
        // was never authorized here.
        if plan.switch_sources.len() + plan.add_receivers.len() != carried.len() {
            return None;
        }
        dropped.retain(|edge| !plan.remove.contains(edge));
        plan.remove.extend(dropped);
        m.plan = Some(plan.clone());
        Some(plan)
    }

    /// The Store is the physical writer of this exact followed cut. Its
    /// projection and its reply can arrive in either order.
    #[cfg(feature = "store-projection")]
    pub fn follow_store_cut(&mut self, attempt: &CutAttempt) -> Result<(), MoveError> {
        // Only a Store projection may fold its matching receipt into a
        // previously projected revision. A roster owns every physical cut.
        if self.membership_claimed {
            return Err(MoveError::NotPermitted);
        }
        if self.issued_cut(&attempt.original) != Some(attempt) {
            return Err(MoveError::StaleAttempt);
        }
        self.moves
            .get_mut(&attempt.original)
            .expect("issued")
            .projected_cut = true;
        Ok(())
    }

    /// Feed the adapter's physical publication result back to its original.
    pub fn complete_cut(
        &mut self,
        attempt: &CutAttempt,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        // An old report cannot advance authority time for its replacement.
        if self.issued_cut(&attempt.original) == Some(attempt) {
            self.at(now);
        }
        let mut effects = self.complete_cut_inner(attempt, outcome, self.now)?;
        let ready: Vec<ConnectionId> = self
            .pending_detach
            .iter()
            .filter(|c| !self.cut_in_flight(c))
            .cloned()
            .collect();
        for connection in ready {
            self.pending_detach.remove(&connection);
            effects.extend(self.detach(&connection));
        }
        if self.issued_cut(&attempt.original).is_none() {
            self.publishing.remove(&attempt.original);
            self.cut_waiters.retain(|original, blocker| {
                if *blocker != attempt.original {
                    return true;
                }
                effects.push(Effect::Runnable {
                    original: original.clone(),
                });
                false
            });
        }
        Ok(effects)
    }

    fn complete_cut_inner(
        &mut self,
        attempt: &CutAttempt,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        let original = &attempt.original;
        let m = self
            .moves
            .get_mut(original)
            .ok_or(MoveError::UnknownOriginal)?;
        let plan = m.plan.as_ref().ok_or(MoveError::NotPreparing)?;
        let route_generation = attempt.route_generation;
        let correlated = plan.attempt == *attempt && m.request.original == *original;
        // Target withdrawal has already moved this exact cut to Uncertain.
        // Join its outstanding physical answer. Only a genuinely unknown
        // answer may now tell the durable carrier to reconcile the original.
        if outcome == CutOutcome::Uncertain && m.target_report_due {
            if !correlated {
                return Err(MoveError::StaleAttempt);
            }
            m.target_report_due = false;
            return Ok(vec![Effect::Reconcile {
                attempt: attempt.clone(),
            }]);
        }
        let event = match outcome {
            CutOutcome::Uncertain => Event::MovePublishUnknown,
            CutOutcome::Unpublished
                if self.ended
                    || !m.deferred.is_empty()
                    || (matches!(m.request.variant, MoveVariant::ReplaceAttachment { .. })
                        && self.fenced.contains(m.request.variant.successor())) =>
            {
                Event::MoveCutUnpublishedWithdrawn
            }
            CutOutcome::Unpublished => Event::MoveCutUnpublished,
            CutOutcome::Published => return self.publish(attempt, now),
        };
        let data = Witness {
            route_generation,
            ..Witness::default()
        };
        let step = m
            .flow
            .advance(
                event,
                GuardValues {
                    event_custody_matches_fact_custody: correlated,
                    event_definitely_not_applied: outcome == CutOutcome::Unpublished,
                    ..GuardValues::default()
                },
                data,
            )
            .map_err(|_| {
                if correlated {
                    MoveError::NotPreparing
                } else {
                    MoveError::StaleAttempt
                }
            })?;
        match step.effects {
            [Command::ExecutorReconcileOriginalCut] => {
                self.receipts.set(original, ReceiptState::Uncertain);
                Ok(vec![Effect::Reconcile {
                    attempt: attempt.clone(),
                }])
            }
            [] => {
                m.plan = None;
                self.scheduled.push(DeadlineChange::Arm(
                    original.clone(),
                    m.request.deadline,
                    TimerKind::Preparation,
                ));
                self.receipts.set(original, ReceiptState::Preparing);
                Ok(Vec::new())
            }
            [Command::AuthorityFenceCandidate, ..] => {
                m.plan = None;
                let deferred = std::mem::take(&mut m.deferred);
                let mut effects = self.cleanup_move(original, step);
                for (participant, withdrawal, _) in deferred {
                    effects.extend(self.fence_participant(&participant, withdrawal, None));
                }
                Ok(effects)
            }
            _ => unreachable!("unbound unpublished or uncertain effect"),
        }
    }
}
