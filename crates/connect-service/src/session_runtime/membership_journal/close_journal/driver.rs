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
    _cut: tokio::sync::OwnedRwLockWriteGuard<()>,
}

struct Work {
    empty: Option<Empty>,
    reservation: Reservation,
    ticket: Ticket,
    first: Fact,
    requests: Vec<(Child, Request)>,
}

impl Writer {
    /// Openings cannot straddle the roster cut. An owned close installs
    /// the fence immediately. An empty close holds receipt admission only
    /// until the single append is decided. Neither holds the owner lock.
    fn reserve_close(
        &self,
        command: &Command,
        guard: &Guard,
    ) -> Result<Result<Work, Next>, Refusal> {
        let dir = &command.directory;
        let cut = dir
            .receipts
            .clone()
            .try_write_owned()
            .map_err(|_| Refusal::Unavailable)?;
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
        let mut owned = Vec::new();
        let mut requests = Vec::new();
        let mut sessions = self.directory_sessions(dir)?;
        sessions.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (session, key) in sessions {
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
            requests.push((child, request));
        }
        let checkpoint = Checkpoint {
            owned: &owned,
            ..checkpoint
        };
        let plan = Plan {
            scope,
            revision: dir.revision(),
            children: requests.iter().map(|(child, _)| child.clone()).collect(),
        };
        // Complete all fallible evidence preparation before fencing.
        let first = checkpoint.encode_first(
            &plan,
            command.options.clone(),
            chrono::Utc::now().timestamp_millis(),
        )?;
        let reservation = Reservation::verified(&self.journal, &first)?;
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
        Ok(Ok(Work {
            ticket,
            first,
            empty,
            reservation,
            requests,
        }))
    }

    async fn append_close(&self, fact: Fact, guard: Guard) -> connect_durable::Result<i64> {
        self.journal
            .write_retained(move |tx| {
                let ids = tx.append_session_facts(&[fact])?;
                tx.guard_session_commit(move || guard())?;
                ids.first().copied().ok_or(Storage::Storage)
            })
            .await
            .map(|done| done.value)
    }

    /// The dispatching owner retains this future through completion. Losing
    /// a client never authorizes another child issue. Only confirmed, joined
    /// Session end receipts can advance the YAML owner to its final append.
    pub(in crate::session_runtime::membership_journal) async fn close_explicit(
        &self,
        command: Command,
    ) -> Result<Next, Refusal> {
        let writer = self.clone();
        tokio::spawn(async move { writer.close_retained(command).await })
            .await
            .map_err(|_| Refusal::Unavailable)?
    }

    async fn close_retained(&self, command: Command) -> Result<Next, Refusal> {
        let guard = command.guard(self.clock);
        let Work {
            empty,
            reservation,
            ticket,
            first,
            requests,
        } = match self.reserve_close(&command, &guard)? {
            Ok(work) => work,
            Err(current) => return Ok(current),
        };
        let admission = !requests.is_empty();
        let sequence = match self.append_close(first.clone(), guard.clone()).await {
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
                } else if admission {
                    command.observe(&ticket, Observation::AdmissionRefused)?;
                }
                return Err(match e {
                    Storage::Forbidden(_) => Refusal::Forbidden,
                    Storage::Conflict(_) => Refusal::Conflict,
                    _ => Refusal::Unavailable,
                });
            }
        };
        let terminal = if admission {
            let Next::EndOwned(join) = command.observe(&ticket, Observation::Admitted(sequence))?
            else {
                return Err(Refusal::WrongState);
            };
            let mut releases = Vec::with_capacity(requests.len());
            let total = requests.len();
            for (child, request) in requests {
                if !guard() {
                    return Err(Refusal::Forbidden);
                }
                let proof = Admission {
                    actor: command.actor.clone(),
                    directory: command.directory.clone(),
                    closing: Some(join.clone()),
                    record_retention: Some(command.retention.clone()),
                    session_k: child
                        .generation
                        .try_into()
                        .map_err(|_| Refusal::WrongScope)?,
                    occurred_ms: chrono::Utc::now().timestamp_millis(),
                    deadline: command.deadline,
                    initial: false,
                    original_request: None,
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
                    .await?;
                let Outcome::Applied { seq, .. } = result else {
                    return Err(Refusal::Conflict);
                };
                releases.push(seq);
                let action = command.observe(
                    &ticket,
                    Observation::Joined {
                        child,
                        release_sequence: seq,
                    },
                )?;
                match (releases.len() == total, action) {
                    (false, Next::Pending) | (true, Next::Append(_)) => {}
                    _ => return Err(Refusal::WrongState),
                }
            }
            let terminal = reservation.final_fact(
                &self.journal,
                &Entry {
                    seq: sequence,
                    fact: first,
                },
                &releases,
                chrono::Utc::now().timestamp_millis(),
            )?;
            self.append_close(terminal, guard)
                .await
                .map_err(|_| Refusal::Unavailable)?
        } else {
            sequence
        };
        let result = command.observe(&ticket, Observation::Committed(terminal))?;
        drop(self.host.publication());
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
