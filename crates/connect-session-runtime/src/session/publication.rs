//! Apply an attributed publication to the live, authorized route graph.
use super::*;

impl Session {
    // A plan is immutable. A departing or revoked counterparty can still
    // withdraw its edge while the external adapter owns that plan.
    pub(super) fn retains_source(&self, incumbent: &ConnectionId, added: &Edge) -> bool {
        self.edges.contains_key(&Edge {
            source: added.source.clone(),
            receiver: incumbent.clone(),
            track: added.track.clone(),
        }) && self.may_send(&added.source)
            && self.may_receive(&added.receiver)
    }

    pub(super) fn publish(
        &mut self,
        attempt: &CutAttempt,
        now: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        // A physically applied cut cannot be retried even if its successor
        // lost authority while the publication outcome was in flight.
        let original = &attempt.original;
        // Keep the issued stamp for attribution. The installed table also
        // includes every intervening fence and needs a fresh generation.
        let route_generation = self.route_generation + 1;
        let m = &self.moves[original];
        let successor = m.request.variant.successor();
        let plan = m.plan.as_ref().expect("a cut in flight carries its plan");
        let revoked = !self.connection_authorized(successor)
            || (!self.may_send(successor) && !self.may_receive(successor))
            || (!plan.add_receivers.is_empty() && !self.may_receive(successor));
        let drain = m
            .request
            .drain
            .filter(|_| matches!(m.request.variant, MoveVariant::ReplaceAttachment { .. }));
        let event = if revoked {
            Event::PhysicalPublicationRevoked
        } else if drain.is_some() {
            Event::PhysicalPublication
        } else {
            Event::PhysicalPublicationNoDrain
        };
        let guards = GuardValues {
            event_custody_matches_fact_custody: m.request.original == *original
                && plan.attempt == *attempt,
            event_applied_witness: plan.attempt.route_generation == attempt.route_generation,
            // Reconciliation binds the *issued cut*, not a later lease or
            // permission generation. A revoked binding still has to learn
            // whether the original physical cut was published.
            event_binding_matches_fact_binding: matches!(m.flow.phase(),
                MovePhase::CutInFlight { route_generation: g } | MovePhase::Uncertain { route_generation: g }
                if *g == plan.attempt.route_generation),
            ..GuardValues::default()
        };
        let data = Witness {
            route_generation: if revoked {
                self.route_generation.max(plan.attempt.route_generation) + 1
            } else {
                route_generation
            },
            drain_until: match &m.overlap {
                Some(overlap) => Some(
                    overlap
                        .publication
                        .as_ref()
                        .filter(|(cut, _)| cut == attempt)
                        .ok_or(MoveError::StaleAttempt)?
                        .1,
                ),
                None => drain.map(|policy| now.saturating_add(policy.duration)),
            },
            retired: Some(if revoked {
                RetireReason::Revoked
            } else {
                RetireReason::AtCut
            }),
        };
        let current = self.topology_revision();
        let reserves = self.membership_claimed
            && matches!(
                self.moves[original].request.variant,
                MoveVariant::TransferResponsibility { .. }
            );
        let m = self.moves.get_mut(original).expect("original held");
        let selection_before = m.flow.state();
        let correlated = guards.event_custody_matches_fact_custody;
        let drain_until = data.drain_until;
        let step = m.flow.advance(event, guards, data).map_err(|_| {
            if correlated {
                MoveError::NotPreparing
            } else {
                MoveError::StaleAttempt
            }
        })?;
        // The physical publication changes topology exactly once, even if a
        // subsequent withdrawal prevents the successor from serving.
        let projected = m.projected_cut;
        let revision = if m.projected_cut {
            current.max(m.request.expected_revision + 1)
        } else {
            current + 1
        };
        let mut effects = match step.effects {
            [Command::AuthorityFenceCandidate, Command::JournalSettleOriginal] => {
                let link = m.linked_transfer.take();
                let decision = link.and_then(|link| {
                    let (consultation, record) = *link;
                    self.revoked_transfer(&consultation, record, selection_before)
                });
                let mut effects = self.publish_revoked(original);
                effects.extend(decision);
                effects
            }
            [Command::NotifyOriginalPublication, Command::JournalSettleOriginalCut] => {
                self.install_published(original, route_generation)
            }
            _ => unreachable!("unbound publication effect"),
        };
        if drain_until.is_some_and(|until| until <= now) {
            effects.extend(self.retire(original, RetireReason::Deadline));
        }
        effects.extend(self.install_topology_revision(revision));
        if reserves && !projected && revision == current + 1 {
            self.handoff_reservation = Some((attempt.clone(), current));
        }
        Ok(effects)
    }

    fn install_published(&mut self, original: &OriginalId, route_generation: u64) -> Vec<Effect> {
        let held = self.current_claim(self.moves[original].request.variant.incumbent());
        let m = self.moves.get_mut(original).expect("caller checked");
        let plan = m.plan.take().expect("a cut in flight carries its plan");
        let deferred = std::mem::take(&mut m.deferred);
        let mut issued_sender = m.issued_sender;
        let variant = m.request.variant.clone();
        let phase = m.flow.phase().clone();
        self.work.publications += 1;
        let incumbent = variant.incumbent().clone();
        let successor = variant.successor().clone();
        let mut touched: BTreeSet<ConnectionId> = BTreeSet::new();
        for edge in &plan.switch_sources {
            if !self.remove_edge(edge) {
                continue;
            }
            touched.insert(edge.receiver.clone());
            self.insert_edge(Edge {
                source: successor.clone(),
                receiver: edge.receiver.clone(),
                track: edge.track.clone(),
            });
        }
        for edge in &plan.add_receivers {
            if !self.retains_source(&incumbent, edge) {
                continue;
            }
            touched.insert(edge.source.clone());
            self.insert_edge(edge.clone());
        }
        for edge in &plan.remove {
            touched.insert(edge.source.clone());
            touched.insert(edge.receiver.clone());
            self.remove_edge(edge);
        }
        touched.insert(incumbent.clone());
        touched.insert(successor.clone());
        self.route_generation = route_generation;
        let g_inc = self.generation();
        let g_suc = self.generation();
        let mut effects = vec![Effect::Settle {
            original: original.clone(),
            state: ReceiptState::Published { route_generation },
        }];
        if matches!(variant, MoveVariant::ReplaceAttachment { .. }) {
            self.replace_public_device(&incumbent, &successor, held);
        }
        match (&variant, phase) {
            (MoveVariant::ReplaceAttachment { .. }, MovePhase::Draining { until, .. }) => {
                effects.push(Effect::ArmDrain {
                    original: original.clone(),
                    receiver: incumbent.clone(),
                    until,
                });
                effects.push(Effect::Schedule {
                    original: original.clone(),
                    at: until,
                    timer: TimerKind::Drain,
                });
                self.scheduled.push(DeadlineChange::Arm(
                    original.clone(),
                    until,
                    TimerKind::Drain,
                ));
                self.set_attachment(
                    &incumbent,
                    g_inc,
                    false,
                    AttachmentState::ReceiveOnly(original.clone()),
                );
            }
            (MoveVariant::ReplaceAttachment { .. }, MovePhase::Alone { .. }) => {
                self.set_attachment(&incumbent, g_inc, false, AttachmentState::Retired);
                self.busy.remove(&incumbent);
            }
            (MoveVariant::TransferResponsibility { disposition, .. }, MovePhase::Alone { .. }) => {
                let state = if *disposition == Disposition::Observe {
                    AttachmentState::Active
                } else {
                    AttachmentState::Retired
                };
                self.set_attachment(&incumbent, g_inc, false, state);
                self.busy.remove(&incumbent);
            }
            _ => unreachable!("invalid publication phase"),
        }
        self.set_attachment(
            &successor,
            g_suc,
            issued_sender && self.may_send(&successor),
            AttachmentState::Active,
        );
        self.busy.remove(&successor);
        self.receipts
            .set(original, ReceiptState::Published { route_generation });
        effects.push(Effect::Hint {
            route_generation,
            participants: self.participants_of(&touched),
        });
        for (participant, withdrawal, _) in deferred {
            // One post-cut fence for the original speaking generation. Do
            // not open a revoked or receive-only gate to manufacture it.
            let published = if issued_sender
                && withdrawal.send()
                && self
                    .attachments
                    .get(&successor)
                    .is_some_and(|a| a.participant == participant)
            {
                issued_sender = false;
                Some(&successor)
            } else {
                None
            };
            effects.extend(self.fence_participant(&participant, withdrawal, published));
        }
        effects
    }

    /// The cut published physically, but the gate no longer admits its
    /// successor (revoked, lease passed or fenced while the cut was in
    /// flight). Nothing is installed for the successor: the incumbent's old
    /// routes go (the adapter already cut them), no route switches to or is
    /// added for the successor, and the move settles `Revoked`. An observing
    /// transfer's incumbent stays attached and receives again only through
    /// the gate (the handoff family's restoration).
    fn publish_revoked(&mut self, original: &OriginalId) -> Vec<Effect> {
        let m = self.moves.get_mut(original).expect("caller checked");
        let plan = m.plan.take().expect("a cut in flight carries its plan");
        let deferred = std::mem::take(&mut m.deferred);
        let variant = m.request.variant.clone();
        let incumbent = variant.incumbent().clone();
        let successor = variant.successor().clone();
        self.work.publications += 1;
        let mut removed = Vec::new();
        for edge in plan.switch_sources.iter().chain(plan.remove.iter()) {
            if self.remove_edge(edge) {
                removed.push(edge.clone());
            }
        }
        // The cut plan retains receive edges for a prospective drain.
        // A revoked publication never enters that state.
        if matches!(variant, MoveVariant::ReplaceAttachment { .. }) {
            for edge in self.edges_of(&incumbent) {
                if self.remove_edge(&edge) {
                    removed.push(edge);
                }
            }
        }
        // Whatever the successor still holds stops too: its send gate and
        // the routes leaving it (its receive routes are already gone if its
        // receive was withdrawn; a send-only loss keeps what it hears).
        for edge in self.edges_of(&successor) {
            let receive_lost = edge.receiver == successor && !self.may_receive(&successor);
            if (edge.source == successor || receive_lost) && self.remove_edge(&edge) {
                removed.push(edge);
            }
        }
        let mut senders = Vec::new();
        for c in [&incumbent, &successor] {
            if self.attachments.get(c).is_some_and(|a| a.sends) {
                senders.push(c.clone());
            }
        }
        let incumbent_state = match &variant {
            MoveVariant::TransferResponsibility { disposition, .. }
                if !self.ended && *disposition == Disposition::Observe =>
            {
                AttachmentState::Active
            }
            _ => AttachmentState::Retired,
        };
        let g_inc = self.generation();
        let g_suc = self.generation();
        let had_public = self.public_participants() != 0;
        let retired = incumbent_state == AttachmentState::Retired;
        self.set_attachment(&incumbent, g_inc, false, incumbent_state);
        if retired {
            self.retired_by_revoked_cut(&incumbent, had_public);
        }
        let successor_state = if self.ended {
            AttachmentState::Retired
        } else {
            AttachmentState::Active
        };
        self.set_attachment(&successor, g_suc, false, successor_state);
        self.busy.remove(&incumbent);
        self.busy.remove(&successor);
        self.receipts.set(original, ReceiptState::Revoked);
        self.route_generation = self.route_generation.max(plan.attempt.route_generation) + 1;
        let route_generation = self.route_generation;
        let mut touched: BTreeSet<ConnectionId> = BTreeSet::from([incumbent, successor]);
        for e in &removed {
            touched.insert(e.source.clone());
            touched.insert(e.receiver.clone());
        }
        let mut effects = vec![
            Effect::Settle {
                original: original.clone(),
                state: ReceiptState::Revoked,
            },
            Effect::FenceRoutes {
                route_generation,
                removed,
                senders,
            },
            Effect::Hint {
                route_generation,
                participants: self.participants_of(&touched),
            },
        ];
        for (participant, withdrawal, _) in deferred {
            effects.extend(self.fence_participant(&participant, withdrawal, None));
        }
        effects
    }

    pub(super) fn set_attachment(
        &mut self,
        c: &ConnectionId,
        generation: u64,
        sends: bool,
        state: AttachmentState,
    ) {
        if state == AttachmentState::Retired {
            self.lose_flow(c);
        }
        if let Some(a) = self.attachments.get_mut(c) {
            a.generation = generation;
            a.sends = sends;
            a.state = state;
        }
    }

    pub(super) fn participants_of(
        &self,
        connections: &BTreeSet<ConnectionId>,
    ) -> BTreeSet<ParticipantId> {
        connections
            .iter()
            .filter_map(|c| self.attachments.get(c))
            .map(|a| a.participant.clone())
            .collect()
    }
}
