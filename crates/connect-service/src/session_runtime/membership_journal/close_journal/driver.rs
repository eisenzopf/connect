//! One explicit close on an already admitted Conversation. Idle expiry
//! does not use this path. Only the installed authority may construct the
//! command, after checking the action and the complete recipient ceiling.
use super::*;
use connect_session_runtime::membership::{
    close::{Action as Next, EmptyProposal, Observation},
    PresenceState,
};

pub(in crate::session_runtime::membership_journal) struct Command {
    pub directory: Arc<Directory>,
    pub actor: Actor,
    pub epoch: u64,
    pub operation: String,
    pub options: CloseOptions,
    pub deadline: u64,
    pub capacity: usize,
    pub retention: connect_protocol::record_retention::Policy,
    /// A nonblocking pin on the original authorized caller and its scope.
    pub current: Arc<dyn Fn() -> bool + Send + Sync>,
}

type Guard = Arc<dyn Fn() -> bool + Send + Sync>;

impl Command {
    fn guard(&self, clock: Instant) -> Guard {
        let directory = self.directory.clone();
        let generation = directory.generation.load(MemoryOrder::Acquire);
        let deadline = self.deadline;
        let authorized = self.current.clone();
        Arc::new(move || {
            tick(clock) < deadline
                && directory.generation.load(MemoryOrder::Acquire) == generation
                && directory.withdrawing.load(MemoryOrder::Acquire) == 0
                && !directory.propagation_failed.load(MemoryOrder::Acquire)
                && directory.provisioning.as_ref().is_none_or(|p| p.current())
                && authorized()
        })
    }

    fn observe(&self, ticket: &Ticket, event: Observation) -> Result<Next, Refusal> {
        self.directory
            .owner
            .lock()
            .map_err(|_| Refusal::Unavailable)?
            .observe_close(ticket, event)
    }
}

struct Empty {
    proposal: EmptyProposal,
    _cut: crate::session_runtime::membership_journal::counted::ReceiptsWrite,
}

// Count the original and each retained dependency against the same
// installation bound the ordered recovery fold enforces.
struct Capacity<'a>(&'a AtomicU64, u64);
impl Drop for Capacity<'_> {
    fn drop(&mut self) {
        if self.1 != 0 {
            self.0.fetch_sub(self.1, MemoryOrder::AcqRel);
        }
    }
}

/// A resumed child whose own slot no longer awaits its commit, or a child
/// end that replays. Neither can happen: only this close holds the ticket for
/// the child's original, and the completion that commits it clears the
/// awaited commit, makes the original replayable and retires the slot before
/// it replies (`execute_with_task`). A committed child therefore has no slot
/// and joins from the journal; a failed publication blocks the directory
/// before any stage, and an unknown commit keeps the owner's proposal. Should
/// the invariant ever break, the close stays parked and reports this conflict
/// instead of joining or issuing anything.
pub(in crate::session_runtime::membership_journal) const CHILD_OUT_OF_STATE: Refusal =
    Refusal::WrongState;

/// Continuation owns the original cut and child commands, never a grant.
/// Only the same live terminal slot may supply a retryable joined proposal.
pub(in crate::session_runtime::membership_journal) struct Children {
    reservation: Reservation,
    ticket: Ticket,
    first: Entry,
    requests: Vec<(Child, Request, SlotRef)>,
    releases: Vec<i64>,
    resumed: Option<SlotRef>,
    directory: std::sync::Weak<Directory>,
    generation: u64,
}

#[cfg(test)]
impl Children {
    /// The next child this parked close still has to join.
    pub(super) fn next_for_test(&self) -> (Ticket, Child, Request) {
        let previous = self.ticket.plan().children.len() - self.requests.len();
        let (child, request, _) = self.requests[self.releases.len() - previous].clone();
        (self.ticket.clone(), child, request)
    }

    pub(super) fn claim_issued_for_test(&mut self) {
        let previous = self.ticket.plan().children.len() - self.requests.len();
        self.resumed = Some(self.requests[self.releases.len() - previous].2);
    }
}

impl Children {
    // A live cut can prove that this owner never issued the next child.
    // Across restart only the authenticated attempt journal can do so.
    pub(super) fn same_cut(&self, dir: &Arc<Directory>) -> bool {
        self.resumed.is_none()
            && self.directory.ptr_eq(&Arc::downgrade(dir))
            && self.generation == dir.generation.load(MemoryOrder::Acquire)
            && dir.provisioning.as_ref().is_some_and(|p| p.current())
    }
}

/// Verified original cut, independent of any physical slot or old grants.
/// Only Ordered::restore publishes this after all Session subjects replay.
pub(in crate::session_runtime::membership_journal) struct Recovered {
    pub(super) first: Entry,
    pub(super) plan: Plan,
    pub(super) joined: Vec<(Child, i64)>,
    pub(super) revisions: BTreeMap<SessionId, u64>,
}

impl Recovered {
    pub(super) fn bind(
        &self,
        writer: &Writer,
        command: &Command,
        guard: &Guard,
        _cut: crate::session_runtime::membership_journal::counted::ReceiptsWrite,
    ) -> Result<Children, Refusal> {
        let dir = &command.directory;
        let original = Reservation::verified(&writer.journal, &self.first.fact)?;
        let scope = &self.plan.scope;
        let actor = dir.active_member(command.actor.identity.as_str())?;
        if !guard()
            || command.actor.identity != scope.actor
            || command.epoch != scope.epoch
            || actor.membership_epoch != scope.epoch
            || command.operation != scope.original.id.as_str()
            || command.options != original.options
            || dir.closed
            || dir.tenant != scope.tenant
            || dir.conversation != scope.conversation
            || dir.tenant_k != self.first.fact.tenant_k
            || dir.conversation_k != scope.conversation_key
            || dir.revision() != self.plan.revision
            || original.roster.iter().any(|member| {
                dir.member(&member.identity) != Ok(member)
                    || dir.active_member(&member.identity).is_err()
            })
        {
            return Err(Refusal::Forbidden);
        }
        let issued = self
            .joined
            .iter()
            .map(|(child, _)| child.session.clone())
            .collect::<std::collections::BTreeSet<_>>();
        let mut requests = Vec::new();
        for child in &self.plan.children {
            if issued.contains(&child.session) {
                continue;
            }
            let key = i64::try_from(child.generation).map_err(|_| Refusal::WrongScope)?;
            // Only the complete verified catalog proves no external attempt.
            // An unanswered attempt can be resolved only by its own owner.
            if writer.end_unresolved(dir.tenant_k, key) {
                return Err(Refusal::Unavailable);
            }
            let slot = writer
                .runtime
                .resolve(&SessionKey {
                    tenant: dir.tenant.clone(),
                    session: child.session.clone(),
                })
                .map_err(|_| Refusal::Unavailable)?;
            let view = writer
                .views
                .session(child.session.as_str())
                .ok_or(Refusal::Unavailable)?;
            if view.conversation_id != dir.conversation.as_str()
                || crate::canonical_sessions::terminal(&view.state)
                || self.revisions.get(&child.session) != Some(&view.topology_revision)
                || writer.runtime.membership_address(slot, &dir.owner)?
                    != [dir.tenant_k, dir.conversation_k, key]
            {
                return Err(Refusal::WrongScope);
            }
            let mut request = Request {
                operation_id: child.operation.as_str().into(),
                conversation_id: view.conversation_id,
                session_id: child.session.as_str().into(),
                expected_revision: Some(view.topology_revision),
                by_participant: None,
                action: end_action(&original.options),
            };
            request.normalize().map_err(|_| Refusal::InvalidRequest)?;
            requests.push((child.clone(), request, slot));
        }
        if requests.is_empty() || requests.len() + self.joined.len() != self.plan.children.len() {
            return Err(Refusal::WrongState);
        }
        // The archived owner cannot issue anything. Re-enroll the original
        // cut on the live owner using the normal v3 guards and exact receipts.
        let mut owner = dir.owner.lock().map_err(|_| Refusal::Unavailable)?;
        let Next::Reserve(ticket) = owner.start_close(
            scope.clone(),
            Some(self.plan.revision),
            guard(),
            self.plan.children.clone(),
            command.capacity,
        )?
        else {
            return Err(Refusal::WrongState);
        };
        let Next::EndOwned(ticket) =
            owner.observe_close(&ticket, Observation::Admitted(self.first.seq))?
        else {
            return Err(Refusal::WrongState);
        };
        let mut releases = Vec::with_capacity(self.plan.children.len());
        for (child, seq) in &self.joined {
            let Next::Pending = owner.observe_close(
                &ticket,
                Observation::Joined {
                    child: child.clone(),
                    release_sequence: *seq,
                },
            )?
            else {
                return Err(Refusal::WrongState);
            };
            releases.push(*seq);
        }
        Ok(Children {
            reservation: original,
            ticket,
            first: self.first.clone(),
            requests,
            releases,
            resumed: None,
            directory: Arc::downgrade(dir),
            generation: dir.generation.load(MemoryOrder::Acquire),
        })
    }
}

struct Work {
    empty: Option<Empty>,
    reservation: Reservation,
    ticket: Ticket,
    first: Fact,
    requests: Vec<(Child, Request, SlotRef)>,
}

impl Writer {
    /// Openings cannot straddle the roster cut. An owned close installs
    /// the fence immediately. An empty close holds receipt admission only
    /// until the single append is decided. Neither holds the owner lock.
    /// Take the exclusive close cut. When it is contended, release the Store
    /// authority before waiting, since a receipts writer can need it; the
    /// command's guard re-validates current authority after the wait. An
    /// uncontended cut keeps the authority for the reservation.
    pub(super) async fn close_cut(
        &self,
        command: &Command,
        authority: Option<Arc<connect_store::AuthorityGuardSet>>,
    ) -> Result<
        (
            crate::session_runtime::membership_journal::counted::ReceiptsWrite,
            Option<Arc<connect_store::AuthorityGuardSet>>,
        ),
        Refusal,
    > {
        let receipts = command.directory.receipts.clone();
        if let Ok(cut) = receipts.clone().try_write_owned() {
            return Ok((cut, authority));
        }
        drop(authority);
        let expires = self
            .clock
            .checked_add(std::time::Duration::from_millis(command.deadline))
            .ok_or(Refusal::Deadline)?;
        let cut = await_receipts(self.host.stop(), expires, receipts.write_owned()).await?;
        if tick(self.clock) >= command.deadline {
            return Err(Refusal::Deadline);
        }
        Ok((cut, None))
    }

    fn reserve_close(
        &self,
        command: &Command,
        guard: &Guard,
        cut: crate::session_runtime::membership_journal::counted::ReceiptsWrite,
    ) -> Result<Result<Work, Next>, Refusal> {
        let dir = &command.directory;
        if !guard() {
            return Err(Refusal::Forbidden);
        }
        let issuer = dir.active_member(command.actor.identity.as_str())?;
        if issuer.membership_epoch != command.epoch || dir.closed {
            return Err(Refusal::Forbidden);
        }
        let subject = Subject::register(SUBJECT_CONVERSATION_CLOSE)?;
        let checkpoint = Checkpoint {
            subject,
            journal: &self.journal,
            original: dir,
            owned: &[],
        };
        let scope = checkpoint.scope(&issuer.identity_id, &command.operation, &command.options)?;
        if let Some(status) = self.host.replay_close(&scope)? {
            return Ok(Err(status));
        }
        let existing = {
            let mut owner = dir.owner.lock().map_err(|_| Refusal::Unavailable)?;
            if owner.is_fenced() {
                // Replay compares the original intent. Never regenerate the
                // child set from the now smaller live roster.
                Some(owner.start_close(
                    scope.clone(),
                    command.options.expected_revision,
                    true,
                    Vec::new(),
                    0,
                )?)
            } else {
                None
            }
        };
        if let Some(status) = existing {
            return Ok(Err(status));
        }
        if command
            .options
            .expected_revision
            .is_some_and(|r| r != dir.revision())
        {
            return Err(Refusal::Conflict);
        }
        let mut owned = Vec::new();
        let mut requests = Vec::new();
        let mut sessions = self.directory_sessions(dir)?;
        sessions.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (session, key) in sessions {
            if self.never_saved(&SessionKey {
                tenant: dir.tenant.clone(),
                session: session.clone(),
            })? {
                continue;
            }
            let view = self
                .views
                .session(session.as_str())
                .ok_or(Refusal::Unavailable)?;
            if view.conversation_id != dir.conversation.as_str()
                || self.lookup_address(dir, &session)? != Some(key)
            {
                return Err(Refusal::WrongScope);
            }
            if crate::canonical_sessions::terminal(&view.state) {
                continue;
            }
            // The exclusive receipt cut prevents any new SIP commit. An
            // already issued Session cut still owns this child's revision.
            // Never wait on its turn while holding Conversation receipts.
            let turn = self
                .views
                .session_turn(dir, key, session.as_str())?
                .ok_or(Refusal::WrongScope)?;
            let _available = turn.try_lock().map_err(|_| Refusal::Unavailable)?;
            let slot = self
                .runtime
                .resolve(&SessionKey {
                    tenant: dir.tenant.clone(),
                    session: session.clone(),
                })
                .map_err(|_| Refusal::Unavailable)?;
            if self.runtime.membership_address(slot, &dir.owner)?
                != [dir.tenant_k, dir.conversation_k, key]
            {
                return Err(Refusal::WrongScope);
            }
            let participant =
                ParticipantId::new(&issuer.participant_id).map_err(|_| Refusal::WrongScope)?;
            if !self.runtime.read_membership(slot, |membership| {
                membership.presence(&participant).is_some_and(|p| {
                    p.identity == command.actor.identity
                        && p.epoch == issuer.membership_epoch
                        && p.state != PresenceState::Removed
                        && (p.state == PresenceState::Accepted
                            || membership.is_manager(&command.actor))
                })
            })? {
                return Err(Refusal::Forbidden);
            }
            let binding = encode(&("child", &scope.original.digest, session.as_str(), key))?;
            let name = hex::encode(
                self.journal
                    .ids()
                    .close_witness(&self.journal.installation_id(), &binding),
            );
            let child = Child {
                session: session.clone(),
                generation: key.try_into().map_err(|_| Refusal::WrongScope)?,
                operation: OriginalId::new(format!("close_{name}"))
                    .map_err(|_| Refusal::InvalidRequest)?,
            };
            let mut request = Request {
                operation_id: child.operation.as_str().into(),
                session_id: session.as_str().into(),
                conversation_id: view.conversation_id,
                expected_revision: Some(view.topology_revision),
                by_participant: None,
                action: end_action(&command.options),
            };
            request.normalize().map_err(|_| Refusal::InvalidRequest)?;
            owned.push((session, key));
            requests.push((child, request, slot));
        }
        let checkpoint = Checkpoint {
            owned: &owned,
            ..checkpoint
        };
        let plan = Plan {
            scope,
            revision: dir.revision(),
            children: requests.iter().map(|(child, _, _)| child.clone()).collect(),
        };
        // Complete all fallible evidence preparation before fencing.
        let first = checkpoint.encode_first(
            &plan,
            command.options.clone(),
            chrono::Utc::now().timestamp_millis(),
        )?;
        let reservation = Reservation::verified(&self.journal, &first)?;
        let count = plan.children.len() as u64 + 1;
        self.host
            .close_receipts
            .fetch_update(MemoryOrder::AcqRel, MemoryOrder::Acquire, |used| {
                used.checked_add(count)
                    .filter(|n| *n <= command.capacity as u64)
            })
            .map_err(|_| Refusal::Capacity)?;
        let mut capacity = Capacity(&self.host.close_receipts, count);
        let (ticket, empty) = if plan.children.is_empty() {
            let proposal = EmptyProposal::stage(
                &dir.owner,
                plan.scope,
                Some(plan.revision),
                true,
                command.capacity,
            )?;
            (
                proposal.ticket().clone(),
                Some(Empty {
                    proposal,
                    _cut: cut,
                }),
            )
        } else {
            let mut owner = dir.owner.lock().map_err(|_| Refusal::Unavailable)?;
            let next = owner.start_close(
                plan.scope,
                Some(plan.revision),
                true,
                plan.children,
                command.capacity,
            )?;
            match next {
                Next::Reserve(ticket) => (ticket, None),
                status => return Ok(Err(status)),
            }
        };
        let mut closes = self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
        if closes.contains_key(dir.conversation.as_str()) {
            return Err(Refusal::Conflict);
        }
        closes.insert(
            dir.conversation.as_str().into(),
            Record {
                scope: ticket.plan().scope.clone(),
                expected_revision: command.options.expected_revision,
                status: connect_store::RuntimeConversationClose::Closing,
                finalize: None,
            },
        );
        capacity.1 = 0;
        Ok(Ok(Work {
            ticket,
            first,
            empty,
            reservation,
            requests,
        }))
    }

    /// One append of the close, answered by what the journal holds. A failed
    /// save alone does not say whether the fact was written, and a close left
    /// undecided could not be finished before the next start.
    pub(super) async fn append_close(
        &self,
        fact: Fact,
        original: &str,
        guard: Guard,
    ) -> connect_durable::Result<i64> {
        let proposed = fact.clone();
        let failed = match self
            .journal
            .write_retained(move |tx| {
                let ids = tx.append_session_facts(&[fact])?;
                tx.guard_session_commit(move || guard())?;
                ids.first().copied().ok_or(Storage::Storage)
            })
            .await
        {
            Ok(done) => return Ok(done.value),
            Err(error) => error,
        };
        if !matches!(failed, Storage::Storage) {
            return Err(failed);
        }
        let original = original.to_owned();
        self.journal
            .read(move |r| {
                let (tenant, actor) = (proposed.tenant_k, proposed.actor_k);
                // Also refused while the writer is fenced after a commit of
                // unknown outcome. Only the next start can decide that one.
                let absent = r.session_mutation_absent(tenant, actor, &original)?;
                let saved = match proposed.phase {
                    _ if absent => None,
                    Phase::Final { .. } => r.session_result(tenant, actor, &original)?,
                    _ => r.session_original(tenant, actor, &original)?,
                };
                match saved {
                    Some(entry) if entry.fact.phase == proposed.phase => Ok(entry.seq),
                    _ => Err(Storage::Busy),
                }
            })
            .await
            .map(|done| done.value)
            .map_err(|error| match error {
                Storage::Busy => error,
                _ => failed,
            })
    }

    /// The dispatching owner retains this future through completion. Losing
    /// a client never authorizes another child issue. Only confirmed, joined
    /// Session end receipts can advance the YAML owner to its final append.
    #[cfg(test)]
    pub(in crate::session_runtime::membership_journal) async fn close_explicit(
        &self,
        command: Command,
    ) -> Result<Next, Refusal> {
        self.close_mounted(command, None).await
    }

    // The standalone writer has no Store or physical host. Exercise the
    // rebind at the same boundary as a new admission for the original scope.
    #[cfg(test)]
    pub(in crate::session_runtime::membership_journal) async fn resume_standalone(
        &self,
        command: Command,
    ) -> Result<Next, Refusal> {
        assert!(!self.host.installed());
        let guard = command.guard(self.clock);
        let (cut, _) = self.close_cut(&command, None).await?;
        match self.reserve_close(&command, &guard, cut)? {
            Err(Next::Pending) => self.finish_recovered(&command, guard, true).await,
            _ => Err(Refusal::WrongState),
        }
    }

    pub(super) async fn close_mounted(
        &self,
        command: Command,
        cut: Option<Arc<connect_store::AuthorityGuardSet>>,
    ) -> Result<Next, Refusal> {
        let writer = self.clone();
        tokio::spawn(async move { writer.close_retained(command, cut).await })
            .await
            .map_err(|_| Refusal::Unavailable)?
    }

    async fn close_retained(
        &self,
        command: Command,
        cut: Option<Arc<connect_store::AuthorityGuardSet>>,
    ) -> Result<Next, Refusal> {
        let generation = command.directory.generation.load(MemoryOrder::Acquire);
        let guard = command.guard(self.clock);
        let freshly_admitted = cut.is_some();
        let (cut, hushed) = self.hush_close(&command, &guard, cut).await?;
        let closed = self
            .close_admitted(&command, guard, cut, freshly_admitted, generation)
            .await;
        if closed.is_err() {
            self.hang_up(hushed).await;
        }
        closed
    }

    /// A Session whose switch waits to be recorded still owns its revision.
    /// Its people are silenced now, and only the close itself waits: without
    /// any Conversation receipt or Store authority, which that record needs.
    async fn hush_close(
        &self,
        command: &Command,
        guard: &Guard,
        cut: Option<Arc<connect_store::AuthorityGuardSet>>,
    ) -> Result<
        (
            Option<Arc<connect_store::AuthorityGuardSet>>,
            Vec<(SessionId, switch_turn::Following)>,
        ),
        Refusal,
    > {
        let dir = &command.directory;
        let mut hushed = Vec::new();
        let mut turns = Vec::new();
        if dir.closed
            || command
                .options
                .expected_revision
                .is_some_and(|r| r != dir.revision())
            || dir
                .owner
                .lock()
                .map_err(|_| Refusal::Unavailable)?
                .is_fenced()
        {
            return Ok((cut, hushed));
        }
        for (session, key) in self.directory_sessions(dir)? {
            if self.host.switching(session.as_str())?.is_none() {
                continue;
            }
            if !guard() {
                return Err(Refusal::Forbidden);
            }
            if let Some(hush) = self.hush(dir, &command.actor, session.as_str(), None, None)? {
                turns.extend(self.views.session_turn(dir, key, session.as_str())?);
                hushed.push((session, hush));
            }
        }
        if turns.is_empty() {
            return Ok((cut, hushed));
        }
        drop(cut);
        let expires = self
            .clock
            .checked_add(std::time::Duration::from_millis(command.deadline))
            .ok_or(Refusal::Deadline)?;
        for turn in turns {
            if let Err(refusal) = await_receipts(self.host.stop(), expires, turn.lock_owned()).await
            {
                self.hang_up(hushed).await;
                return Err(refusal);
            }
        }
        Ok((None, hushed))
    }

    /// The close failed after it had silenced these calls. End them, so that
    /// nobody stays in a call without sound.
    async fn hang_up(&self, hushed: Vec<(SessionId, switch_turn::Following)>) {
        let Some(runtime) = self
            .host
            .server
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return;
        };
        for (session, _hush) in hushed {
            let sid = rvoip_core::ids::SessionId::from_string(session.as_str().to_owned());
            let _ = runtime
                .core
                .end_session(sid, rvoip_core::adapter::EndReason::Normal)
                .await;
        }
    }

    async fn close_admitted(
        &self,
        command: &Command,
        guard: Guard,
        cut: Option<Arc<connect_store::AuthorityGuardSet>>,
        freshly_admitted: bool,
        generation: u64,
    ) -> Result<Next, Refusal> {
        let (receipts, cut) = self.close_cut(command, cut).await?;
        let reserved = self.reserve_close(command, &guard, receipts)?;
        drop(cut);
        let Work {
            empty,
            reservation,
            ticket,
            first,
            requests,
        } = match reserved {
            Ok(work) => work,
            Err(Next::Pending) => {
                return self
                    .finish_recovered(command, guard, freshly_admitted)
                    .await
            }
            Err(current) => return Ok(current),
        };
        let admission = !requests.is_empty();
        let sequence = match self
            .append_close(first.clone(), &command.operation, guard.clone())
            .await
        {
            Ok(sequence) => {
                if let Some(staged) = empty {
                    staged.proposal.install()?;
                }
                sequence
            }
            Err(e) => {
                if matches!(e, Storage::Storage | Storage::Closed) {
                    // A lost ACK might hide a commit. Keep the original
                    // pending until ordered recovery can determine the cut.
                    if let Some(staged) = empty {
                        staged.proposal.install()?;
                    }
                } else {
                    if admission {
                        command.observe(&ticket, Observation::AdmissionRefused)?;
                    }
                    self.host
                        .closes
                        .write()
                        .map_err(|_| Refusal::Unavailable)?
                        .remove(command.directory.conversation.as_str());
                    self.host
                        .close_receipts
                        .fetch_sub(requests.len() as u64 + 1, MemoryOrder::AcqRel);
                }
                return Err(match e {
                    Storage::Forbidden(_) => Refusal::Forbidden,
                    Storage::Conflict(_) => Refusal::Conflict,
                    _ => Refusal::Unavailable,
                });
            }
        };
        if admission {
            let Next::EndOwned(join) = command.observe(&ticket, Observation::Admitted(sequence))?
            else {
                return Err(Refusal::WrongState);
            };
            return self
                .finish_children(
                    command,
                    guard,
                    Children {
                        reservation,
                        ticket: join,
                        first: Entry {
                            seq: sequence,
                            fact: first,
                        },
                        releases: Vec::with_capacity(requests.len()),
                        requests,
                        resumed: None,
                        directory: Arc::downgrade(&command.directory),
                        generation,
                    },
                )
                .await;
        }
        self.publish_terminal(command, &ticket, sequence, first.occurred_ms)
    }

    pub(super) async fn finish_children(
        &self,
        command: &Command,
        guard: Guard,
        mut work: Children,
    ) -> Result<Next, Refusal> {
        let total = work.ticket.plan().children.len();
        let previous = total
            .checked_sub(work.requests.len())
            .ok_or(Refusal::WrongScope)?;
        // A temporary failure (a journal read, a runtime lookup) parks the
        // continuation before propagating; only a crossed proof fails closed.
        macro_rules! parked {
            ($e:expr) => {
                match $e {
                    Ok(value) => value,
                    Err(error) => {
                        if error != Refusal::WrongScope {
                            self.park(command, work)?;
                        }
                        return Err(error);
                    }
                }
            };
        }
        while work.releases.len() < total {
            let index = work
                .releases
                .len()
                .checked_sub(previous)
                .ok_or(Refusal::WrongScope)?;
            let (child, request, reserved_slot) = work.requests[index].clone();
            let key = SessionKey {
                tenant: command.directory.tenant.clone(),
                session: child.session.clone(),
            };
            // Never drop the continuation on a return that makes no progress
            // (independent review, ALIGN-004): a child whose own end already
            // committed joins from the journal, and anything else is parked
            // again for the next authorized retry.
            let seq = 'child: {
                let slot = match self.runtime.resolve(&key) {
                    Ok(slot) => slot,
                    Err(_) => match parked!(self.committed_release(&work, &child).await) {
                        Some(seq) => break 'child seq,
                        None => {
                            self.park(command, work)?;
                            return Err(Refusal::Unavailable);
                        }
                    },
                };
                if slot != reserved_slot {
                    // The same unissued Session re-materialized in a new slot:
                    // adopt it only under the original cut's exact address.
                    // A committed child has no slot (see `CHILD_OUT_OF_STATE`),
                    // and `adopt` refuses a terminal view.
                    if work.resumed.is_some()
                        || !parked!(self.adopt(command, &child, &request, slot))
                    {
                        self.park(command, work)?;
                        return Ok(Next::Pending);
                    }
                    work.requests[index].2 = slot;
                }
                if let Some(original) = work.resumed {
                    // Neither missing slots nor a later incarnation prove release.
                    if original != slot
                        || self.runtime.read(slot, |s| s.awaiting_terminal_commit()) != Ok(true)
                    {
                        self.park(command, work)?;
                        return Err(CHILD_OUT_OF_STATE);
                    }
                } else if !guard() {
                    // No attempt was started. Retain the exact, still-unissued
                    // tail only while its original provisioned cut is live.
                    // Never enter this path after handing a child to the owner.
                    if work.same_cut(&command.directory) {
                        let mut closes =
                            self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
                        let record = closes
                            .get_mut(command.directory.conversation.as_str())
                            .filter(|r| {
                                r.scope == work.ticket.plan().scope
                                    && matches!(
                                        r.status,
                                        connect_store::RuntimeConversationClose::Closing
                                    )
                                    && r.finalize.is_none()
                            })
                            .ok_or(Refusal::WrongScope)?;
                        record.finalize = Some(installed::Resume::Unissued(Box::new(work)));
                    }
                    return Err(Refusal::Forbidden);
                }
                let proof = Admission {
                    actor: command.actor.clone(),
                    directory: command.directory.clone(),
                    closing: Some(work.ticket.clone()),
                    record_retention: Some(command.retention.clone()),
                    session_k: child
                        .generation
                        .try_into()
                        .map_err(|_| Refusal::WrongScope)?,
                    occurred_ms: chrono::Utc::now().timestamp_millis(),
                    deadline: command.deadline,
                    initial: false,
                    original_request: None,
                    follows: None,
                    silences: None,
                    intervals: None,
                    gateway_digest: None,
                    pending: None,
                    codec: None,
                };
                let pinned = guard.clone();
                let host = self.host.clone();
                let result = self
                    .execute_ordered(
                        proof,
                        request,
                        move || pinned(),
                        move |slot, decision, _| host.dispatch(slot, decision),
                    )
                    .await;
                match result {
                    Ok(Outcome::Applied { seq, .. }) => seq,
                    Ok(Outcome::Replay { .. }) => {
                        self.park(command, work)?;
                        return Err(CHILD_OUT_OF_STATE);
                    }
                    Err(error) => {
                        // The Session owner alone decides whether this exact original
                        // has a confirmed join and a rolled-back receipt. An unknown
                        // or still submitted proposal cannot be issued by a retry.
                        if self.runtime.read(slot, |s| s.awaiting_terminal_commit()) == Ok(true) {
                            work.resumed = Some(slot);
                            let mut closes =
                                self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
                            let record = closes
                                .get_mut(command.directory.conversation.as_str())
                                .filter(|r| {
                                    r.scope == work.ticket.plan().scope && r.finalize.is_none()
                                })
                                .ok_or(Refusal::WrongScope)?;
                            record.finalize = Some(installed::Resume::Child(Box::new(work)));
                        } else if matches!(error, Refusal::Forbidden | Refusal::Unavailable)
                            && self.runtime.read(slot, |s| s.fenced_for_end()) == Ok(false)
                            && !i64::try_from(child.generation).is_ok_and(|key| {
                                self.end_unresolved(command.directory.tenant_k, key)
                            })
                            && work.same_cut(&command.directory)
                        {
                            // A definite refusal at the child's own precommit check
                            // (the caller's pin lost after the loop's check), or an
                            // end whose own first save failed: the owner never
                            // ended this Session and no end attempt is open, so
                            // nothing was issued. Retain the exact unissued
                            // tail for a fresh Store-authorized retry, as the
                            // `!guard()` path does; release evidence is owed only
                            // for issued work (independent review, ALIGN-004).
                            let mut closes =
                                self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
                            let record = closes
                                .get_mut(command.directory.conversation.as_str())
                                .filter(|r| {
                                    r.scope == work.ticket.plan().scope
                                        && matches!(
                                            r.status,
                                            connect_store::RuntimeConversationClose::Closing
                                        )
                                        && r.finalize.is_none()
                                })
                                .ok_or(Refusal::WrongScope)?;
                            record.finalize = Some(installed::Resume::Unissued(Box::new(work)));
                        }
                        return Err(error);
                    }
                }
            };
            work.resumed = None;
            work.releases.push(seq);
            let action = match command.observe(
                &work.ticket,
                Observation::Joined {
                    child,
                    release_sequence: seq,
                },
            ) {
                Ok(action) => action,
                Err(error) => {
                    // No live path reaches this (closing fences membership
                    // changes); keep the joined continuation regardless.
                    self.park(command, work)?;
                    return Err(error);
                }
            };
            match (work.releases.len() == total, action) {
                (false, Next::Pending) | (true, Next::Append(_)) => {}
                _ => return Err(Refusal::WrongState),
            }
        }
        let terminal = work.reservation.final_fact(
            &self.journal,
            &work.first,
            &work.releases,
            chrono::Utc::now().timestamp_millis(),
        )?;
        let occurred = terminal.occurred_ms;
        let sequence = self
            .append_joined_close(&work.ticket, &command.directory.owner, terminal, guard)
            .await?;
        self.publish_terminal(command, &work.ticket, sequence, occurred)
    }

    /// The verified release of a child whose own end already committed
    /// under this close's exact original, read from the journal (the same
    /// proof ordered recovery folds). `None` when it has not committed.
    async fn committed_release(
        &self,
        work: &Children,
        child: &Child,
    ) -> Result<Option<i64>, Refusal> {
        let (tenant, actor) = (work.first.fact.tenant_k, work.first.fact.actor_k);
        let id = child.operation.as_str().to_owned();
        let rows = self
            .journal
            .read(move |r| {
                let Some(original) = r.session_original(tenant, actor, &id)? else {
                    return Ok(None);
                };
                let attempt = r.session_recovery(original.seq, 1)?.pop();
                let result = r.session_result(tenant, actor, &id)?;
                Ok(Some((original, attempt, result)))
            })
            .await
            .map_err(|_| Refusal::Unavailable)?
            .value;
        let Some((original, attempt, result)) = rows else {
            return Ok(None);
        };
        let entry = match original.fact.phase {
            Phase::Immediate { .. } => original,
            Phase::Admission { .. } => {
                let (Some(mut attempt), Some(mut settled)) = (attempt, result) else {
                    return Ok(None);
                };
                if !matches!(settled.fact.phase, Phase::Settlement { terminal: true, .. }) {
                    return Ok(None);
                }
                let mut admission = original;
                let mut fold = end_attempt::Fold::default();
                let installation = self.journal.installation_id();
                for entry in [&mut admission, &mut attempt, &mut settled] {
                    fold.observe(entry, self.journal.ids(), &installation)
                        .map_err(|_| Refusal::WrongScope)?;
                }
                fold.complete().map_err(|_| Refusal::WrongScope)?;
                settled
            }
            _ => return Ok(None),
        };
        if work.reservation.release(&work.first.fact, &entry.fact)? != *child {
            return Err(Refusal::WrongScope);
        }
        Ok(Some(entry.seq))
    }

    /// An unissued child re-materialized in another slot is still the same
    /// Session only under the original cut's exact address and revision.
    fn adopt(
        &self,
        command: &Command,
        child: &Child,
        request: &Request,
        slot: SlotRef,
    ) -> Result<bool, Refusal> {
        let dir = &command.directory;
        let key = i64::try_from(child.generation).map_err(|_| Refusal::WrongScope)?;
        if self.end_unresolved(dir.tenant_k, key) {
            return Ok(false);
        }
        let Some(view) = self.views.session(child.session.as_str()) else {
            return Ok(false);
        };
        Ok(view.conversation_id == dir.conversation.as_str()
            && !crate::canonical_sessions::terminal(&view.state)
            && request.expected_revision == Some(view.topology_revision)
            && self.runtime.membership_address(slot, &dir.owner)?
                == [dir.tenant_k, dir.conversation_k, key])
    }

    /// Keep the continuation for the next authorized retry: a resumed child
    /// stays resumed, anything else stays an unissued tail.
    fn park(&self, command: &Command, work: Children) -> Result<(), Refusal> {
        let mut closes = self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
        let record = closes
            .get_mut(command.directory.conversation.as_str())
            .filter(|r| r.scope == work.ticket.plan().scope && r.finalize.is_none())
            .ok_or(Refusal::WrongScope)?;
        record.finalize = Some(if work.resumed.is_some() {
            installed::Resume::Child(Box::new(work))
        } else {
            installed::Resume::Unissued(Box::new(work))
        });
        Ok(())
    }

    fn publish_terminal(
        &self,
        command: &Command,
        ticket: &Ticket,
        terminal: i64,
        occurred: i64,
    ) -> Result<Next, Refusal> {
        let result = command.observe(ticket, Observation::Committed(terminal))?;
        let Next::Closed { revision, sequence } = result else {
            return Err(Refusal::WrongState);
        };
        self.host.publish_close(
            &ticket.plan().scope,
            revision,
            sequence,
            &command.options,
            occurred,
        )?;
        Ok(result)
    }
}

pub(super) fn end_action(options: &CloseOptions) -> Action {
    // The full Conversation reason is sealed in its receipt. Session reasons
    // have a smaller wire limit and cannot carry a longer parent message.
    Action::End {
        reason_code: options.reason_code.unwrap_or(0),
        reason: options
            .reason
            .as_deref()
            .filter(|r| r.len() <= 256)
            .unwrap_or("explicit closure")
            .into(),
    }
}
