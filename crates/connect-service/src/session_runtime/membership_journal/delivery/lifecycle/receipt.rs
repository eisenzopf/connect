//! One durable receipt per observation. The durable owner performs one
//! facts INSERT and one delivery INSERT for a whole batch. No actor or
//! authorization data from a recovered body is used as a live credential.
use super::*;
use connect_durable::{session_journal::Entry, Reads};
use connect_session_runtime::membership::INTERRUPTED;

impl Live {
    /// Fold the Connection rows of one committed fact, in journal order.
    fn keep_rows(&mut self, rows: &[Lineage]) -> Result<(), Refusal> {
        for row in rows {
            if row.connection_id.is_empty()
                || row.generation == 0
                || !matches!(
                    row.state.as_str(),
                    "ready" | "retired" | "private" | "attached"
                )
            {
                return Err(Refusal::Conflict);
            }
            if matches!(row.state.as_str(), "private" | "attached") {
                self.unlisted_connections.remove(&row.connection_id);
                // It can have become ready in the meantime.
                self.lineage
                    .entry(row.connection_id.clone())
                    .or_insert_with(|| row.clone());
                continue;
            }
            // Resuming within grace preserves the appearance and thus
            // has no second joined receipt to cancel the old deadline.
            if row.state == "ready" {
                self.grace = None;
            }
            let mut projected = row.clone();
            if row.state == "ready"
                && self.cuts_during_receipt.as_ref().is_some_and(|cuts| {
                    cuts.iter().any(|(id, participant, epoch)| {
                        id == &row.connection_id
                            && participant == &row.participant_id
                            && *epoch == row.membership_epoch
                    })
                })
            {
                projected.state = "retired".into();
            }
            self.lineage.insert(row.connection_id.clone(), projected);
        }
        Ok(())
    }
}

impl Published {
    /// Apply only observations admitted by fold(), at the same position
    /// relative to membership commands during normal publication and replay.
    /// Explicit leave, removal and transfer already changed the roster.
    fn confirm_appearance(
        &self,
        runtime: &Runtime,
        slot: SlotRef,
        now: u64,
    ) -> Result<(), Refusal> {
        use connect_orchestration::typed::presence::AppearanceChange;
        let (id, epoch, change) = match &self.data {
            JournalData::SessionStarted(v) => {
                return runtime
                    .turn(slot, now, |s| {
                        s.confirm_member_start(
                            &v.session.conversation_id,
                            &v.session.id,
                            v.session.topology_revision,
                        )
                    })
                    .map_err(|_| Refusal::Unavailable)?;
            }
            JournalData::SessionParticipantJoined(v) => (
                &v.participant.participant_id,
                v.membership_epoch,
                AppearanceChange::Joined,
            ),
            JournalData::SessionParticipantLeft(v)
                if matches!(v.reason.as_str(), "all-connections-ended" | "disconnected") =>
            {
                (
                    &v.participant_id,
                    v.membership_epoch,
                    AppearanceChange::Left,
                )
            }
            _ => return Ok(()),
        };
        let participant = ParticipantId::new(id).map_err(|_| Refusal::Conflict)?;
        runtime
            .turn(slot, now, |s| {
                s.confirm_member_appearance(&participant, epoch, change)
            })
            .map_err(|_| Refusal::Unavailable)?
    }

    /// Check the lifecycle envelope before it can retire a main or remove a
    /// Session from the historical close roster. Replay also checks each
    /// appearance and drives the corresponding owner transitions.
    pub(in crate::session_runtime::membership_journal) fn checked(
        fact: &Fact,
        address: [i64; 3],
        session: &str,
        conversation: &str,
    ) -> Result<Self, Refusal> {
        let event: Self = serde_json::from_slice(&fact.body).map_err(|_| Refusal::Conflict)?;
        let historical = event.session()?;
        if historical.id != session
            || historical.conversation_id != conversation
            || event.terminal != matches!(event.data, JournalData::SessionEnded(_))
            || event.seal(address, fact.actor_k, fact.occurred_ms)? != *fact
        {
            return Err(Refusal::Conflict);
        }
        Ok(event)
    }

    pub(super) fn session(&self) -> Result<&SessionSnapshot, Refusal> {
        match &self.data {
            JournalData::SessionControl(session)
                if self.members.is_empty()
                    && (self.loss_deadline_ms.is_some() || !self.lineage.is_empty()) =>
            {
                Ok(session)
            }
            JournalData::SessionStarted(v) => Ok(&v.session),
            JournalData::SessionParticipantJoined(v) => Ok(&v.session),
            JournalData::SessionParticipantLeft(v) => Ok(&v.session),
            JournalData::SessionEnded(v) => Ok(&v.session),
            _ => Err(Refusal::Conflict),
        }
    }

    /// Match the event to the accepted Session role at this journal
    /// position. Today's profile must never re-label yesterday's join.
    fn verify_join(
        &self,
        roster: &connect_session_runtime::membership::SessionMembership,
        live: Option<&Directory>,
    ) -> Result<(), Refusal> {
        let JournalData::SessionParticipantJoined(joined) = &self.data else {
            return Ok(());
        };
        let participant = &joined.participant;
        let appearance = connect_session_runtime::membership::SessionMember {
            participant: ParticipantId::new(&participant.participant_id)
                .map_err(|_| Refusal::Conflict)?,
            identity: IdentityId::new(&participant.identity_id).map_err(|_| Refusal::Conflict)?,
            epoch: joined.membership_epoch,
        };
        if roster.session().as_str() != joined.session.id
            || roster.conversation().as_str() != joined.session.conversation_id
            || roster.appearance_role(&appearance)?.as_str() != participant.role
        {
            return Err(Refusal::Conflict);
        }
        let mut audience = self
            .members
            .iter()
            .filter(|member| member.participant == participant.participant_id);
        let original = audience.next().ok_or(Refusal::WrongScope)?;
        if audience.next().is_some()
            || original.identity != participant.identity_id
            || original.epoch != joined.membership_epoch
            || original.kind != participant.kind
            || participant.display_name.trim().is_empty()
            || participant.display_name.len() > 256
            || participant.display_name.chars().any(char::is_control)
        {
            return Err(Refusal::Conflict);
        }
        if let Some(directory) = live {
            if directory.joined_label(original)? != participant.display_name {
                return Err(Refusal::Conflict);
            }
        }
        Ok(())
    }

    pub(in crate::session_runtime::membership_journal) fn seal(
        &self,
        address: [i64; 3],
        actor_k: i64,
        occurred_ms: i64,
    ) -> Result<Fact, Refusal> {
        let [tenant_k, conversation_k, session_k] = address;
        let mut deliveries = self
            .members
            .iter()
            .map(|member| {
                Ok(Delivery {
                    recipient_k: member.principal,
                    membership_epoch: Some(
                        i64::try_from(member.epoch).map_err(|_| Refusal::WrongScope)?,
                    ),
                    projection: 1,
                })
            })
            .collect::<Result<Vec<_>, Refusal>>()?;
        deliveries.sort_unstable_by_key(|d| d.recipient_k);
        let body = serde_json::to_vec(self).map_err(|_| Refusal::InvalidRequest)?;
        let digest: [u8; 32] = Sha256::digest(&body).into();
        let mutation_id = format!("life_{}", hex::encode(digest));
        let revision = i64::try_from(self.session()?.topology_revision)
            .map_err(|_| Refusal::InvalidRequest)?;
        Ok(Fact {
            tenant_k,
            conversation_k: Some(conversation_k),
            session_k: Some(session_k),
            subject_kind: SUBJECT_LIFECYCLE,
            subject_k: session_k,
            actor_k,
            revision: Some(revision),
            occurred_ms,
            phase: Phase::Immediate {
                mutation_id,
                digest,
            },
            body,
            deliveries,
        })
    }
    pub(super) fn fold(&self, live: &mut Live) -> Result<(), Refusal> {
        if live.terminal {
            return Err(Refusal::Ended);
        }
        match &self.data {
            JournalData::SessionControl(_)
                if self.members.is_empty()
                    && (self.loss_deadline_ms.is_some() || !self.lineage.is_empty()) => {}
            JournalData::SessionStarted(_) if !live.started => live.started = true,
            JournalData::SessionParticipantJoined(v) => {
                live.grace = None;
                if live
                    .joined
                    .insert(v.participant.participant_id.clone(), v.membership_epoch)
                    .is_some()
                {
                    return Err(Refusal::Conflict);
                }
            }
            JournalData::SessionParticipantLeft(v) => {
                if live.joined.get(&v.participant_id) != Some(&v.membership_epoch)
                    || !matches!(
                        v.reason.as_str(),
                        "explicit-leave"
                            | "kicked"
                            | "transferred-out"
                            | "all-connections-ended"
                            | "disconnected"
                    )
                    || live
                        .departures
                        .get(&v.participant_id)
                        .is_some_and(|(epoch, cause)| {
                            *epoch != v.membership_epoch || cause.reason() != v.reason
                        })
                {
                    return Err(Refusal::Conflict);
                }
                live.joined.remove(&v.participant_id);
                live.departures.remove(&v.participant_id);
            }
            JournalData::SessionEnded(_) if self.terminal => {
                live.retire();
                live.retention = self.retention.clone();
            }
            _ => return Err(Refusal::Conflict),
        }
        live.remember(self);
        live.keep_rows(&self.lineage)?;
        if let Some(deadline) = self.loss_deadline_ms {
            if deadline <= 0 || self.terminal {
                return Err(Refusal::Conflict);
            }
            live.grace = Some((live.grace.map_or(u64::MAX, |g| g.0), deadline));
        }
        if let JournalData::SessionParticipantLeft(v) = &self.data {
            live.appearance_settled(&v.participant_id, v.membership_epoch);
        }
        Ok(())
    }
}

/// The directory receipt writer serializes observation batches. Arm before
/// enqueueing, under the same queue lock used to project a committed cut.
/// The generation guard still refuses observations invalidated before commit.
struct PendingLineage<'a> {
    events: &'a Events,
    sid: &'a str,
}

impl<'a> PendingLineage<'a> {
    fn register(events: &'a Events, sid: &'a str) -> Result<Self, Refusal> {
        let mut queue = events.lock();
        let live = queue.sessions.get_mut(sid).ok_or(Refusal::Unavailable)?;
        if live.cuts_during_receipt.is_some() {
            return Err(Refusal::Unavailable);
        }
        live.cuts_during_receipt = Some(Vec::new());
        Ok(Self { events, sid })
    }
}

impl Drop for PendingLineage<'_> {
    fn drop(&mut self) {
        if let Some(live) = self.events.lock().sessions.get_mut(self.sid) {
            live.cuts_during_receipt = None;
        }
    }
}

impl Writer {
    pub(in crate::session_runtime::membership_journal) async fn append_observations(
        &self,
        directory: &Arc<Directory>,
        slot: SlotRef,
        generation: u64,
        actor_k: i64,
        occurred_ms: i64,
        events: Vec<Published>,
    ) -> Result<(), Refusal> {
        if events.is_empty() {
            return Ok(());
        }
        let first = events.first().ok_or(Refusal::WrongState)?.session()?;
        let sid = first.id.clone();
        let address = self.runtime.membership_address(slot, &directory.owner)?;
        if address[0] != directory.tenant_k
            || address[1] != directory.conversation_k
            || first.conversation_id != directory.conversation.as_str()
        {
            return Err(Refusal::WrongScope);
        }
        let joining = events
            .iter()
            .any(|e| matches!(e.data, JournalData::SessionParticipantJoined(_)));
        if joining {
            self.runtime.read_membership(slot, |roster| {
                events
                    .iter()
                    .try_for_each(|event| event.verify_join(roster, Some(directory)))?;
                self.delivery
                    .reserve_end(directory, roster, &[], first, &events)
            })??;
        }
        let facts = Arc::new(
            events
                .iter()
                .map(|e| e.seal(address, actor_k, occurred_ms))
                .collect::<Result<Vec<_>, _>>()?,
        );
        let frozen = facts.clone();
        let authority = directory.clone();
        let rev = authority.generation.load(MemoryOrder::Acquire);
        let delivery = self.delivery.clone();
        let subject = sid.clone();
        let terminal = events.iter().any(|e| e.terminal);
        // Nobody stays in a call that has ended, so there is no roster to
        // compare. A start, a join and a loss take nothing from anybody.
        let ended = terminal.then(|| host::Loss::new(&self.host, &sid, None));
        let state = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        // A start beside a called phone commits only while that phone's
        // rights stand. Asked once, at the commit, from memory.
        let rights: Vec<_> = if events
            .iter()
            .any(|e| matches!(e.data, JournalData::SessionStarted(_)))
        {
            state
                .lock()
                .sessions
                .get(&sid)
                .map_or_else(Vec::new, |live| {
                    live.telephone_rights.values().cloned().collect()
                })
        } else {
            Vec::new()
        };
        let _pending = events
            .iter()
            .any(|e| e.lineage.iter().any(|row| row.state == "ready"))
            .then(|| PendingLineage::register(state, &sid))
            .transpose()?;
        // Sampled before the attempt, so a commit racing its refusal counts.
        let before = state
            .writes
            .get_or_init(|| self.journal.write_progress())
            .generation();
        let outcome = self
            .journal
            .write(move |tx| {
                let seq = tx.append_session_facts(&frozen)?;
                // A later job in this same group can invalidate the observation.
                // Do not wait on the flow queue at the final commit boundary.
                tx.guard_session_commit(move || {
                    authority.generation.load(MemoryOrder::Acquire) == rev
                        // Reconciliation may already have advanced the counter
                        // before waiting for this receipt. Check the original
                        // provisioning pins without acquiring the room lock.
                        // Whoever lost their membership must not be named with
                        // their old one, nor be among the recipients.
                        && authority.provisioned()
                        && authority.withdrawing.load(MemoryOrder::Acquire) == 0
                        && !authority.propagation_failed.load(MemoryOrder::Acquire)
                        && rights.iter().all(|rights| rights.current())
                        && (terminal
                            || delivery.events.get().is_some_and(|events| {
                                events.queue.try_lock().is_ok_and(|q| {
                                    q.sessions.get(&subject).is_some_and(|live| {
                                        !live.terminal && live.generation == generation
                                    })
                                })
                            }))
                })?;
                Ok(seq)
            })
            .await;
        let sequences = match outcome {
            Ok(done) => done.value,
            Err(error @ (Storage::Forbidden(_) | Storage::Busy)) => {
                // Proven rollback, including a sibling's denied guard. Reobserve
                // current flows after contention without retrying a stale fact.
                if !terminal {
                    self.delivery.signal(&sid);
                }
                return Err(if matches!(error, Storage::Forbidden(_)) {
                    Refusal::StaleEpoch
                } else {
                    Refusal::Unavailable
                });
            }
            Err(error @ (Storage::Storage | Storage::Closed | Storage::Conflict(_))) => {
                // Resolve the uncertain original. Never mint another identity
                // while the original might have committed.
                let observed = self
                    .journal
                    .read(move |r| {
                        let mut sequences = Vec::with_capacity(facts.len());
                        for f in facts.iter() {
                            let Phase::Immediate { mutation_id, .. } = &f.phase else {
                                return Err(Storage::Storage);
                            };
                            let Some(row) =
                                r.session_original(f.tenant_k, f.actor_k, mutation_id)?
                            else {
                                return Ok(Vec::new());
                            };
                            if row.fact != *f {
                                return Ok(Vec::new());
                            }
                            sequences.push(row.seq);
                        }
                        Ok(sequences)
                    })
                    .await;
                match observed {
                    Ok(done) => {
                        // Proven absent. Nothing was announced, and the flow
                        // may never send another first packet: observe it
                        // again once the writer can commit.
                        if done.value.is_empty() && !terminal && matches!(error, Storage::Storage) {
                            state.lock().refuse(&sid, before);
                            state.wake.notify_one();
                        }
                        done.value
                    }
                    Err(_) => {
                        directory
                            .propagation_failed
                            .store(true, MemoryOrder::Release);
                        if let Some(loss) = &ended {
                            loss.silence(false);
                        }
                        return Err(Refusal::Unavailable);
                    }
                }
            }
            _ => Vec::new(),
        };
        let confirmed = sequences.len() == events.len()
            && sequences.iter().all(|n| *n > 0)
            && sequences.windows(2).all(|w| w[0] < w[1]);
        if !confirmed {
            return Err(Refusal::Unavailable);
        }
        let mut projected = false;
        let mut publish = || -> Result<(), Refusal> {
            for (event, seq) in events.into_iter().zip(sequences) {
                event.fold(
                    state
                        .lock()
                        .sessions
                        .get_mut(&sid)
                        .ok_or(Refusal::Unavailable)?,
                )?;
                if matches!(&event.data, JournalData::SessionStarted(_)) {
                    committed_start(confirmed)?;
                }
                event.confirm_appearance(&self.runtime, slot, tick(self.clock))?;
                match &event.data {
                    JournalData::SessionStarted(v) => {
                        self.views.project_lifecycle(
                            &sid,
                            v.session.topology_revision,
                            "active",
                            occurred_ms,
                            None,
                        )?;
                        self.host.publish(&self.views, directory, address[2])?;
                    }
                    JournalData::SessionEnded(v) => {
                        let previous = v
                            .session
                            .topology_revision
                            .checked_sub(1)
                            .ok_or(Refusal::Conflict)?;
                        self.views.project_lifecycle(
                            &sid,
                            previous,
                            "ended",
                            occurred_ms,
                            Some(&v.reason),
                        )?;
                        projected = true;
                        self.host.publish(&self.views, directory, address[2])?;
                    }
                    _ => {}
                }
                state
                    .lock()
                    .sessions
                    .get_mut(&sid)
                    .ok_or(Refusal::Unavailable)?
                    .kept(seq);
                if !event.members.is_empty() {
                    state.announce(event);
                }
            }
            Ok(())
        };
        let published = publish();
        if published.is_err() {
            directory
                .propagation_failed
                .store(true, MemoryOrder::Release);
            if let Some(loss) = &ended {
                loss.silence(projected);
            }
        }
        published
    }

    /// Recovery already folded observations in source order. No old device,
    /// private lease or transport can be resurrected. A restored Session
    /// which previously had public media enters the ordinary loss path.
    pub(crate) async fn restore_lifecycle(&self) -> Result<(), Refusal> {
        let Some(events) = self.delivery.events.get() else {
            return Ok(());
        };
        let lost = events
            .lock()
            .sessions
            .iter()
            .filter(|(_, live)| !live.terminal)
            .map(|(sid, live)| {
                let heard = live.started || !live.joined.is_empty() || live.grace.is_some();
                (sid.clone(), live.grace, heard)
            })
            .collect::<Vec<_>>();
        for (sid, grace, heard) in lost {
            let directory = self.delivery.directory(&sid).ok_or(Refusal::Unavailable)?;
            let key = SessionKey {
                tenant: directory.tenant.clone(),
                session: SessionId::new(&sid).map_err(|_| Refusal::WrongScope)?,
            };
            let slot = self
                .runtime
                .resolve(&key)
                .map_err(|_| Refusal::Unavailable)?;
            // A call without sound goes on waiting for it, unless everybody
            // left before the deadline that this starts could be saved.
            if !heard
                && self
                    .runtime
                    .read_membership(slot, |m| !m.deserted())?
            {
                continue;
            }
            let remaining = grace.map(|(_, wall)| {
                wall.saturating_sub(chrono::Utc::now().timestamp_millis())
                    .max(0) as u64
            });
            self.runtime
                .turn(slot, tick(self.clock), |s| s.recover_public_loss(remaining))
                .map_err(|_| Refusal::Unavailable)??;
            if let Some((_, wall)) = grace {
                let at = self
                    .runtime
                    .read_membership(slot, |m| m.grace_timer().map(|t| t.at))?
                    .ok_or(Refusal::WrongState)?;
                events
                    .lock()
                    .sessions
                    .get_mut(&sid)
                    .ok_or(Refusal::Unavailable)?
                    .grace = Some((at, wall));
                let key = self.runtime.membership_address(slot, &directory.owner)?[2];
                self.host.publish(&self.views, &directory, key)?;
            }
            self.delivery.signal(&sid);
        }
        Ok(())
    }
}

pub(super) fn committed_start(applied: bool) -> Result<(), Refusal> {
    let (next, _) = step(
        State {
            session_engagement: SessionEngagement::Negotiating,
            ..Default::default()
        },
        Event::SessionStartCommitted,
        &GuardValues {
            event_custody_matches_fact_custody: applied,
            event_applied_witness: applied,
            ..Default::default()
        },
    )
    .map_err(|_| Refusal::WrongState)?;
    if next.session_engagement != SessionEngagement::Active {
        return Err(Refusal::WrongState);
    }
    Ok(())
}

/// Interleave a bounded observation cursor with the ordinary membership
/// replay so a later command sees the original activated Session revision.
#[derive(Default)]
pub(in crate::session_runtime::membership_journal) struct Replay {
    /// What the start-up scan saw, up to and including `scanned`.
    listed: std::collections::VecDeque<i64>,
    scanned: i64,
    after: i64,
    through: i64,
    exhausted: bool,
    buffered: std::collections::VecDeque<Entry>,
}
impl Replay {
    pub(in crate::session_runtime::membership_journal) fn listed(
        rows: Vec<i64>,
        scanned: i64,
    ) -> Self {
        Self {
            listed: rows.into(),
            scanned,
            ..Self::default()
        }
    }

    pub(in crate::session_runtime::membership_journal) fn through(&self) -> i64 {
        self.through
    }

    pub(in crate::session_runtime::membership_journal) fn before(
        &mut self,
        before: i64,
        reader: &Reads<'_>,
        directory: &Directory,
        session_k: i64,
        key: &SessionKey,
        scratch: &Runtime,
        views: &projection::Views,
        staged: &DeliveryIndex,
    ) -> Result<(), Refusal> {
        loop {
            if self.buffered.is_empty() && !self.exhausted {
                let rows = match self.listed.pop_front() {
                    Some(seq) => {
                        let rows = reader
                            .session_recovery(seq - 1, 1)
                            .map_err(|_| Refusal::Unavailable)?;
                        if rows.first().is_none_or(|row| row.seq != seq) {
                            return Err(Refusal::Conflict);
                        }
                        rows
                    }
                    None => {
                        let rows = reader
                            .session_observations(
                                directory.tenant_k,
                                directory.conversation_k,
                                session_k,
                                self.after.max(self.scanned),
                                32,
                            )
                            .map_err(|_| Refusal::Unavailable)?;
                        self.exhausted = rows.len() < 32;
                        rows
                    }
                };
                self.buffered.extend(rows);
            }
            if self.buffered.front().is_none_or(|row| row.seq >= before) {
                return Ok(());
            }
            let row = self.buffered.pop_front().ok_or(Refusal::Conflict)?;
            if row.seq <= self.after {
                return Err(Refusal::Conflict);
            }
            self.after = row.seq;
            if row.fact.subject_kind == connect_durable::session_journal::SUBJECT_MOVEMENT {
                let source = reader
                    .verify_movement(&row)
                    .map_err(|_| Refusal::Conflict)?;
                if source.session_id != key.session.as_str()
                    || source.conversation_id != directory.conversation.as_str()
                {
                    return Err(Refusal::WrongScope);
                }
                // A failed settlement advances the cursor only. The close
                // watermark includes only applied lifecycle and topology facts.
                if let Some(cut) =
                    replacement::Cut::read(&row, source).map_err(|_| Refusal::Conflict)?
                {
                    cut.restore(directory, session_k, key, scratch, views)?;
                    let scope = source.replacement().ok_or(Refusal::WrongScope)?;
                    let mut index = staged.index.lock().map_err(|_| Refusal::Unavailable)?;
                    let session = index
                        .sessions
                        .get_mut(key.session.as_str())
                        .ok_or(Refusal::WrongScope)?;
                    session.replay.retire_predecessor(
                        &scope.source_connection_id,
                        &scope.actor_participant_id,
                        scope.actor_epoch,
                    );
                    if let Some(target) = cut.successor {
                        // Replay only the signed lineage. No physical owner
                        // survives the process that observed the cut.
                        session.replay.ready_successor(
                            &scope.source_connection_id,
                            &scope.actor_participant_id,
                            scope.actor_epoch,
                            target,
                            None,
                        );
                    }
                    self.through = row.seq;
                }
                continue;
            }
            let fact = row.fact;
            let event = Published::checked(
                &fact,
                [directory.tenant_k, directory.conversation_k, session_k],
                key.session.as_str(),
                directory.conversation.as_str(),
            )?;
            let historical = event.session()?;
            if !directory
                .members
                .values()
                .any(|m| m.principal == fact.actor_k)
                || event.members.iter().any(|m| {
                    !directory
                        .member(&m.identity)
                        .is_ok_and(|known| known.same_appearance(m))
                })
            {
                return Err(Refusal::Conflict);
            }
            self.through = row.seq;
            let sid = key.session.as_str();
            let slot = scratch.resolve(key).map_err(|_| Refusal::WrongScope)?;
            let base = scratch.read_membership(slot, |m| {
                event.verify_join(m, None)?;
                Ok::<_, Refusal>(m.revision())
            })??;
            let current = match &event.data {
                JournalData::SessionStarted(v) => {
                    if v.started_at != fact.occurred_ms / 1000 || v.active_connections.is_empty() {
                        return Err(Refusal::Conflict);
                    }
                    committed_start(true)?;
                    views.project_lifecycle(sid, base, "active", fact.occurred_ms, None)?
                }
                JournalData::SessionEnded(v) => {
                    if v.ended_at != fact.occurred_ms / 1000 || v.by_participant.is_some() {
                        return Err(Refusal::Conflict);
                    }
                    let id = OriginalId::new(&v.reason).map_err(|_| Refusal::WrongScope)?;
                    match v.reason.as_str() {
                        "reconnect-grace-expired" => {
                            scratch
                                .turn(slot, 0, |s| s.recover_public_loss(None))
                                .map_err(|_| Refusal::Unavailable)??;
                            let timer = scratch
                                .read_membership(slot, |m| m.grace_timer().cloned())?
                                .ok_or(Refusal::Conflict)?;
                            scratch
                                .turn(slot, timer.at, |s| {
                                    s.expire_member_grace(&timer, false)?;
                                    s.member_grace_joined(&timer, &id)
                                })
                                .map_err(|_| Refusal::Unavailable)??;
                        }
                        INTERRUPTED => {
                            scratch
                                .turn(slot, 0, |s| {
                                    let (interruption, _) = s.interrupt_member_session()?;
                                    s.member_interruption_joined(&interruption, &id)
                                })
                                .map_err(|_| Refusal::Unavailable)??;
                        }
                        FAILED_CONSULTATION => {
                            scratch
                                .turn(slot, 0, |s| {
                                    s.fail_member_session()?;
                                    s.member_failure_joined(&id)
                                })
                                .map_err(|_| Refusal::Unavailable)??;
                        }
                        _ => return Err(Refusal::Conflict),
                    }
                    views.project_lifecycle(
                        sid,
                        base,
                        "ended",
                        fact.occurred_ms,
                        Some(&v.reason),
                    )?
                }
                _ => views.session(sid).ok_or(Refusal::WrongState)?,
            };
            if current.revision != historical.revision
                || current.topology_revision != historical.topology_revision
                || current.state != historical.state
            {
                return Err(Refusal::Conflict);
            }
            let mut index = staged.index.lock().map_err(|_| Refusal::Unavailable)?;
            let session = index.sessions.get_mut(sid).ok_or(Refusal::WrongScope)?;
            event.fold(&mut session.replay)?;
            session.replay.published_through = row.seq;
            if event.terminal {
                session.close();
            }
            drop(index);
            event.confirm_appearance(scratch, slot, 0)?;
        }
    }
}

#[cfg(test)]
#[path = "receipt/tests.rs"]
mod tests;
