//! The guarded cut and its physical outcome, including reconciliation.
use super::*;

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
            correlated: m.request.original == *original,
            current_binding: binding_current,
            current_revision: m
                .expected
                .epochs
                .iter()
                .all(|(p, epoch)| self.epochs.get(p) == Some(epoch)),
            allowed_overlap: self.connection_authorized(m.request.variant.incumbent())
                && self.connection_authorized(successor),
            usable_tracks: m.readiness.ready(),
            current_authority: self.may_send(successor)
                && (m.request.successor_may_receive.is_empty() || self.may_receive(successor)),
            prepare_in_time: self.now < m.request.deadline,
            ..GuardValues::default()
        };
        let route_generation = self.route_generation + 1;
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
                (_, Selection::Preparing) if self.now >= m.request.deadline => CutRefusal::Expired,
                (_, Selection::Preparing) if !m.readiness.ready() => CutRefusal::NotReady,
                (Refusal::GuardRejected(_), _) => CutRefusal::Changed,
                _ => CutRefusal::NotPreparing,
            })?;
        // The cut is issued only if the chart emitted its compare operation.
        assert_eq!(step.effects, &[Command::CoreCompareAndPublishOriginal]);
        self.work.cut_attempts += 1;
        let incumbent = m.request.variant.incumbent().clone();
        let successor = m.request.variant.successor().clone();
        let keep_receive = match &m.request.variant {
            MoveVariant::ReplaceAttachment { .. } => m.request.drain.is_some(),
            MoveVariant::TransferResponsibility { disposition, .. } => {
                *disposition == Disposition::Observe
            }
        };
        let may_receive = m.request.successor_may_receive.clone();
        let mut plan = CutPlan {
            original: original.clone(),
            route_generation,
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
                    if !self.edges.contains(&added) {
                        plan.add_receivers.push(added);
                    }
                }
                if !keep_receive {
                    plan.remove.push(edge);
                }
            }
        }
        let m = self.moves.get_mut(original).expect("checked above");
        m.plan = Some(plan.clone());
        self.scheduled.push(DeadlineChange::Disarm(
            original.clone(),
            m.request.deadline,
            TimerKind::Preparation,
        ));
        self.receipts.set(original, ReceiptState::Publishing);
        Ok(plan)
    }

    /// Feed the adapter's physical publication result back to its original.
    pub fn complete_cut(
        &mut self,
        original: &OriginalId,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        self.at(now);
        let mut effects = self.complete_cut_inner(original, outcome, now)?;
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
        Ok(effects)
    }

    fn complete_cut_inner(
        &mut self,
        original: &OriginalId,
        outcome: CutOutcome,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        let m = self
            .moves
            .get_mut(original)
            .ok_or(MoveError::UnknownOriginal)?;
        let plan = m.plan.as_ref().ok_or(MoveError::NotPreparing)?;
        let route_generation = plan.route_generation;
        let correlated = plan.original == *original && m.request.original == *original;
        let event = match outcome {
            CutOutcome::Uncertain => Event::MovePublishUnknown,
            CutOutcome::Unpublished if !m.deferred.is_empty() => Event::MoveCutUnpublishedWithdrawn,
            CutOutcome::Unpublished => Event::MoveCutUnpublished,
            CutOutcome::Published => return self.publish(original, route_generation, now),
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
                    correlated,
                    not_applied: outcome == CutOutcome::Unpublished,
                    ..GuardValues::default()
                },
                data,
            )
            .map_err(|_| MoveError::NotPreparing)?;
        match step.effects {
            [Command::ExecutorReconcileOriginalCut] => {
                self.receipts.set(original, ReceiptState::Uncertain);
                Ok(vec![Effect::Reconcile {
                    original: original.clone(),
                    route_generation,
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
                    effects.extend(self.fence_participant(&participant, withdrawal));
                }
                Ok(effects)
            }
            _ => unreachable!("unbound unpublished or uncertain effect"),
        }
    }
}
