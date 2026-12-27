//! Admission, programmes and detachment of physical connections.
use super::*;
use connect_orchestration::typed::connection_selection::Guards;

impl Session {
    /// The conversation is immutable for this Session incarnation.
    pub fn conversation(&self) -> Option<&str> {
        self.conversation.as_deref()
    }

    /// Public Session topology revision. Independent of the private attachment
    /// generation and the adapter's route generation.
    pub fn topology_revision(&self) -> u64 {
        self.view.revision()
    }

    /// Project an authoritative topology change into this owner turn. A
    /// delayed projection cannot rebind the Session or roll its revision back.
    #[cfg(any(feature = "store-projection", test))]
    pub fn project_topology(
        &mut self,
        conversation: &str,
        revision: u64,
    ) -> Result<Vec<Effect>, MoveError> {
        if conversation.is_empty() || conversation.len() > crate::ids::MAX_ID_BYTES {
            return Err(MoveError::InvalidRequest);
        }
        if self.ended
            || self.membership_claimed
            || self.roster.is_some()
            || self
                .conversation()
                .is_some_and(|current| current != conversation)
        {
            return Err(MoveError::NotPermitted);
        }
        if revision >= 9_007_199_254_740_991 {
            return Err(MoveError::InvalidRequest);
        }
        if revision < self.topology_revision()
            && (self.conversation.is_some() || self.next_cut != 0)
        {
            return Err(MoveError::StaleRevision);
        }
        self.conversation.get_or_insert_with(|| conversation.into());
        Ok(self.install_topology_revision(revision))
    }

    /// A caller's precondition lives through preparation. Once it becomes
    /// stale, settle the old original in this turn. Already-issued cuts
    /// must still learn their physical outcome and cannot be resubmitted.
    pub(crate) fn install_topology_revision(&mut self, revision: u64) -> Vec<Effect> {
        if self.topology_revision() == revision {
            return Vec::new();
        }
        // Any other revision ends the reservation of a published handoff.
        self.handoff_reservation = None;
        self.view.set_revision(revision);
        let stale: BTreeSet<_> = self
            .busy
            .values()
            .filter(|id| {
                let m = &self.moves[*id];
                matches!(m.flow.phase(), MovePhase::Reserving | MovePhase::Preparing)
                    && !GuardValues {
                        event_revision: Some(m.request.expected_revision),
                        fact_revision: Some(revision),
                        ..GuardValues::default()
                    }
                    .current_revision(Event::MovePublishRequest)
            })
            .cloned()
            .collect();
        stale
            .iter()
            .flat_map(|original| self.revoke_move(original))
            .collect()
    }

    /// Revision `base + 1` is held by exactly this published handoff cut.
    pub(crate) fn reserved_for(&self, attempt: &CutAttempt, base: u64) -> bool {
        base.checked_add(1) == Some(self.topology_revision())
            && self.handoff_reservation.as_ref().is_some_and(|(held, at)| {
                // The move, then its exact published attempt.
                held.original == attempt.original
                    && held.route_generation == attempt.route_generation
                    && held.sequence == attempt.sequence
                    && *at == base
            })
    }

    /// The handoff failed after its cut was published. The media stay as they
    /// are; the topology returns to the revision the journal holds.
    pub fn release_handoff_reservation(&mut self, attempt: &CutAttempt) -> Vec<Effect> {
        let Some(base) = self
            .handoff_reservation
            .as_ref()
            .filter(|(held, _)| held == attempt)
            .map(|(_, base)| *base)
        else {
            return Vec::new();
        };
        if !self.reserved_for(attempt, base) {
            self.handoff_reservation = None;
            return Vec::new();
        }
        self.install_topology_revision(base)
    }

    /// Admit a device attachment for a permitted participant. Its sending is
    /// enabled only if the participant's permit allows sending.
    pub fn attach(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError> {
        if self.attachments.contains_key(&connection) {
            return Err(MoveError::Conflict);
        }
        if !self.connection_authorized(&connection) || self.end_reserved() {
            return Err(MoveError::NotPermitted);
        }
        let Some(permit) = self
            .permits
            .get(&participant)
            .copied()
            .filter(|p| p.may_send || p.may_receive)
        else {
            return Err(MoveError::NotPermitted);
        };
        let generation = self.generation();
        self.epochs.entry(participant.clone()).or_insert(0);
        self.attachments.insert(
            connection,
            Attachment {
                membership_epoch: permit.epoch,
                participant,
                generation,
                stay: generation,
                sends: permit.may_send,
                state: AttachmentState::Active,
            },
        );
        Ok(generation)
    }

    /// Install a subscription between two live attachments that the
    /// permission gate admits.
    pub fn subscribe(&mut self, edge: Edge) -> Result<bool, MoveError> {
        let live = |c: &ConnectionId| {
            self.attachments
                .get(c)
                .is_some_and(|a| a.state != AttachmentState::Retired)
        };
        if edge.source == edge.receiver || !live(&edge.source) || !live(&edge.receiver) {
            return Err(MoveError::UnknownAttachment);
        }
        if self.cut_in_flight(&edge.source) || self.cut_in_flight(&edge.receiver) {
            return Err(MoveError::Busy);
        }
        if !self.floor_admits(&edge.source, &edge.receiver) {
            return Err(MoveError::Busy);
        }
        if !self.route_permitted(&edge.source, &edge.receiver) {
            return Err(MoveError::NotPermitted);
        }
        Ok(self.insert_edge(edge))
    }

    /// Replace one receiver's complete programme, as a media audience does:
    /// `sources` is every (source, track) it may receive. Removed routes are
    /// withdrawn in this turn; only affected participants get a hint.
    ///
    /// The programme is clipped to the permission gate: a pair the gate does
    /// not admit is not installed (an existing one is removed), so a caller
    /// restoring an old programme cannot bring back a revoked route, and
    /// every permitted route of the same change still goes in. A private
    /// floor is different: an added route it forbids refuses the whole call
    /// with `Busy`, so the handoff family's multi-receiver rollback holds.
    pub fn set_programme(
        &mut self,
        receiver: &ConnectionId,
        sources: &[(ConnectionId, TrackId)],
    ) -> Result<Vec<Effect>, MoveError> {
        let live = |c: &ConnectionId| {
            self.attachments
                .get(c)
                .is_some_and(|a| a.state != AttachmentState::Retired)
        };
        if !live(receiver) || sources.iter().any(|(s, _)| s == receiver || !live(s)) {
            return Err(MoveError::UnknownAttachment);
        }
        if self.cut_in_flight(receiver) || sources.iter().any(|(s, _)| self.cut_in_flight(s)) {
            return Err(MoveError::Busy);
        }
        let wanted: BTreeSet<Edge> = sources
            .iter()
            .filter(|(source, _)| self.route_permitted(source, receiver))
            .map(|(source, track)| Edge {
                source: source.clone(),
                receiver: receiver.clone(),
                track: track.clone(),
            })
            .collect();
        let current: BTreeSet<Edge> = self
            .edges_of(receiver)
            .into_iter()
            .filter(|e| &e.receiver == receiver)
            .collect();
        // An explicit empty programme can withdraw even an absent
        // direction while an external selector read is in flight.
        #[cfg(any(test, feature = "store-projection"))]
        let withdraw = self
            .observing
            .upgrade()
            .is_some_and(|edge| &edge.receiver == receiver && !wanted.contains(&*edge));
        let effects = self.replace_edges(current, wanted)?;
        #[cfg(any(test, feature = "store-projection"))]
        if withdraw {
            self.observing = std::sync::Weak::new();
        }
        Ok(effects)
    }

    /// Apply a complete selection delta in one turn. Both forms of
    /// projection must honor exactly the same private floors and cuts.
    pub(super) fn replace_edges(
        &mut self,
        current: BTreeSet<Edge>,
        wanted: BTreeSet<Edge>,
    ) -> Result<Vec<Effect>, MoveError> {
        let removed: Vec<Edge> = current.difference(&wanted).cloned().collect();
        let added: Vec<Edge> = wanted.difference(&current).cloned().collect();
        if !added
            .iter()
            .all(|e| self.floor_admits(&e.source, &e.receiver))
        {
            return Err(MoveError::Busy);
        }
        // A route that a cut in flight may switch stays until its outcome.
        if removed
            .iter()
            .chain(&added)
            .any(|e| self.cut_in_flight(&e.source) || self.cut_in_flight(&e.receiver))
        {
            return Err(MoveError::Busy);
        }
        if removed.is_empty() && added.is_empty() {
            return Ok(Vec::new());
        }
        let mut touched = BTreeSet::new();
        for edge in &removed {
            self.remove_edge(edge);
            touched.insert(edge.source.clone());
            touched.insert(edge.receiver.clone());
        }
        for edge in added {
            touched.insert(edge.source.clone());
            touched.insert(edge.receiver.clone());
            self.insert_edge(edge);
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let mut effects = Vec::new();
        if !removed.is_empty() {
            effects.push(Effect::FenceRoutes {
                route_generation,
                removed,
                senders: Vec::new(),
            });
        }
        effects.push(Effect::Hint {
            route_generation,
            participants: self.participants_of(&touched),
        });
        Ok(effects)
    }

    /// The attachment's connection ended. Its routes and sending stop in this
    /// turn and a move that has not cut is revoked. A cut in flight keeps its
    /// exact plan: sending is fenced now and the attachment is detached in
    /// the turn that learns the cut's outcome. A draining receiver retires.
    pub fn detach(&mut self, connection: &ConnectionId) -> Vec<Effect> {
        self.lose_flow(connection);
        match self.attachments.get(connection) {
            None => return Vec::new(),
            Some(a) if a.state == AttachmentState::Retired => return Vec::new(),
            Some(_) => {}
        }
        let mut effects = Vec::new();
        if let Some(original) = self.busy.get(connection).cloned() {
            match self.moves.get(&original).map(|m| m.flow.phase().clone()) {
                Some(MovePhase::Reserving | MovePhase::Preparing) => {
                    effects.extend(self.revoke_move(&original))
                }
                Some(MovePhase::Draining { .. })
                    if self.moves[&original].request.variant.incumbent() == connection =>
                {
                    effects.extend(self.retire(&original, RetireReason::Ended));
                }
                _ => {}
            }
        }
        if self.cut_in_flight(connection) {
            self.pending_detach.insert(connection.clone());
            self.retire_blocked_witnesses(connection);
            let g = self.generation();
            if let Some(a) = self.attachments.get_mut(connection) {
                a.generation = g;
                a.stay = g;
                if a.sends {
                    a.sends = false;
                    effects.push(Effect::FenceSenders {
                        senders: vec![connection.clone()],
                    });
                }
            }
            return effects;
        }
        let removed = self.edges_of(connection);
        let mut touched = BTreeSet::from([connection.clone()]);
        for edge in &removed {
            self.remove_edge(edge);
            touched.insert(edge.source.clone());
            touched.insert(edge.receiver.clone());
        }
        let sends = self.attachments.get(connection).is_some_and(|a| a.sends);
        let g = self.generation();
        self.set_attachment(connection, g, false, AttachmentState::Retired);
        if removed.is_empty() && !sends {
            return effects;
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let participants = self.participants_of(&touched);
        effects.push(Effect::FenceRoutes {
            route_generation,
            removed,
            senders: if sends {
                vec![connection.clone()]
            } else {
                Vec::new()
            },
        });
        effects.push(Effect::Hint {
            route_generation,
            participants,
        });
        effects
    }

    pub(super) fn cut_in_flight(&self, connection: &ConnectionId) -> bool {
        self.busy
            .get(connection)
            .and_then(|o| self.moves.get(o))
            .is_some_and(|m| {
                matches!(
                    m.flow.phase(),
                    MovePhase::CutInFlight { .. } | MovePhase::Uncertain { .. }
                )
            })
    }

    pub(super) fn insert_edge(&mut self, edge: Edge) -> bool {
        let std::collections::btree_map::Entry::Vacant(slot) = self.edges.entry(edge.clone())
        else {
            return false;
        };
        self.last_edge_version += 1;
        slot.insert(EdgeVersion::new(self.last_edge_version));
        self.by_connection
            .entry(edge.source.clone())
            .or_default()
            .insert(edge.clone());
        self.by_connection
            .entry(edge.receiver.clone())
            .or_default()
            .insert(edge);
        self.work.edges_changed += 1;
        true
    }

    pub(super) fn remove_edge(&mut self, edge: &Edge) -> bool {
        if self.edges.remove(edge).is_none() {
            return false;
        }
        #[cfg(any(test, feature = "store-projection"))]
        if self.observing.upgrade().is_some_and(|read| &*read == edge) {
            self.observing = std::sync::Weak::new();
        }
        for end in [&edge.source, &edge.receiver] {
            if let Some(set) = self.by_connection.get_mut(end) {
                set.remove(edge);
                if set.is_empty() {
                    self.by_connection.remove(end);
                }
            }
        }
        self.work.edges_changed += 1;
        true
    }

    pub(super) fn edges_of(&self, connection: &ConnectionId) -> Vec<Edge> {
        self.by_connection
            .get(connection)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }
}
