//! Transient startup index. Discover obligations in append order, independent
//! of Session hydration order. No opening, timeout or missing slot proves an end.
use super::*;
use crate::session_runtime::membership_journal::catalog::Update;

type Room = (i64, i64);
type ResultAtScan<T> = connect_durable::Result<T>;

/// Look up the historical directory at this cut, never the latest membership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::session_runtime::membership_journal) struct Cut {
    pub tenant_k: i64,
    pub conversation_k: i64,
    pub sequence: i64,
    pub revision: u64,
}

/// A private, recovered owner. No effect is issued by the inverse fold.
pub(in crate::session_runtime::membership_journal) struct Restored {
    pub directory: Directory,
    pub recovery: Recovery,
    pub finalize: Option<Fact>,
    pending: Option<driver::Recovered>,
    scope: Scope,
    options: CloseOptions,
    occurred_ms: i64,
}

struct Group {
    first: Entry,
    owned: Vec<(SessionId, i64)>,
    revisions: BTreeMap<SessionId, u64>,
    releases: Vec<Entry>,
    committed: Option<Entry>,
}

struct Session {
    // Historical appearances, never live grants. A signed departure or
    // withdrawal removes just that participant from the evidentiary cut.
    initiator: String,
    present: BTreeMap<String, Member>,
    generation: i64,
    revision: u64,
    terminal: bool,
    through: i64,
    verified: bool,
}

#[derive(Default)]
struct History {
    identity: Option<(TenantId, ConversationId)>,
    sessions: BTreeMap<SessionId, Session>,
    first: Option<i64>,
}

pub(in crate::session_runtime::membership_journal) struct Ordered {
    journal: std::sync::Weak<Durable>,
    through: i64,
    subject: Subject,
    available: usize,
    rooms: BTreeMap<Room, History>,
    groups: BTreeMap<i64, Group>,
}

impl Ordered {
    pub(in crate::session_runtime::membership_journal) fn new(
        subject: Subject,
        capacity: usize,
        journal: &Arc<Durable>,
    ) -> Self {
        Self {
            journal: Arc::downgrade(journal),
            through: 0,
            subject,
            available: capacity,
            rooms: BTreeMap::new(),
            groups: BTreeMap::new(),
        }
    }

    pub(in crate::session_runtime::membership_journal) fn scanned(&mut self, through: i64) {
        self.through = through;
    }

    pub(in crate::session_runtime::membership_journal) fn remaining(&self) -> usize {
        self.available
    }

    pub(in crate::session_runtime::membership_journal) fn requires_history(&self) -> bool {
        !self.groups.is_empty()
    }

    pub(in crate::session_runtime::membership_journal) fn conversation(
        &mut self,
        entry: Entry,
    ) -> ResultAtScan<()> {
        let fact = &entry.fact;
        if fact.subject_kind != self.subject.0 {
            return Err(Storage::Invalid("unregistered journal subject"));
        }
        let invalid = || Storage::Invalid("invalid Conversation close history");
        if fact.conversation_k != Some(fact.subject_k)
            || fact.session_k.is_some()
            || fact.revision.is_none()
        {
            return Err(invalid());
        }
        let room = self
            .rooms
            .entry((fact.tenant_k, fact.subject_k))
            .or_default();
        match &fact.phase {
            Phase::Immediate { .. } | Phase::Admission { .. } => {
                let reservation: Reservation =
                    serde_json::from_slice(&fact.body).map_err(|_| invalid())?;
                let immediate = matches!(fact.phase, Phase::Immediate { .. });
                if room.first.is_some()
                    || reservation.children.is_empty() != immediate
                    || reservation.roster.is_empty()
                    || (immediate && fact.deliveries != reservation.deliveries())
                    || (!immediate && !fact.deliveries.is_empty())
                {
                    return Err(invalid());
                }
                let required = reservation.children.len() + 1;
                self.available = self
                    .available
                    .checked_sub(required)
                    .ok_or(Storage::Invalid("Conversation close capacity"))?;
                let owned: Vec<_> = room
                    .sessions
                    .iter()
                    .filter(|(_, s)| !s.terminal)
                    .take(required)
                    .map(|(id, s)| (id.clone(), s.generation))
                    .collect();
                if reservation.children.len() != owned.len()
                    || room
                        .identity
                        .as_ref()
                        .is_some_and(|(tenant, conversation)| {
                            tenant.as_str() != reservation.tenant
                                || conversation.as_str() != reservation.conversation
                        })
                {
                    return Err(invalid());
                }
                room.first = Some(entry.seq);
                let revisions = owned
                    .iter()
                    .map(|(sid, _)| (sid.clone(), room.sessions[sid].revision))
                    .collect();
                self.groups.insert(
                    entry.seq,
                    Group {
                        first: entry,
                        owned,
                        revisions,
                        releases: Vec::new(),
                        committed: None,
                    },
                );
            }
            Phase::Final { original_seq } if room.first == Some(*original_seq) => {
                let group = self.groups.get_mut(original_seq).ok_or_else(invalid)?;
                if group.committed.is_some()
                    || !matches!(group.first.fact.phase, Phase::Admission { .. })
                    || group.releases.len() != group.owned.len()
                    || fact.actor_k != group.first.fact.actor_k
                {
                    return Err(invalid());
                }
                group.committed = Some(entry);
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }

    pub(in crate::session_runtime::membership_journal) fn session(
        &mut self,
        key: &SessionKey,
        conversation: &ConversationId,
        entry: &Entry,
        change: Update,
    ) -> ResultAtScan<()> {
        let invalid = || Storage::Invalid("crossed Session and Conversation close");
        let fact = &entry.fact;
        let address = (fact.tenant_k, fact.conversation_k.ok_or_else(invalid)?);
        let room = self.rooms.entry(address).or_default();
        let (tenant, cid) = room
            .identity
            .get_or_insert_with(|| (key.tenant.clone(), conversation.clone()));
        if tenant != &key.tenant || cid != conversation {
            return Err(invalid());
        }
        if let Some(first) = room.first {
            let group = self.groups.get_mut(&first).ok_or_else(invalid)?;
            if group.committed.is_some()
                || matches!(group.first.fact.phase, Phase::Immediate { .. })
            {
                return Err(invalid());
            }
            match change {
                Update::Command {
                    terminal: true,
                    end: true,
                    ..
                } => group.releases.push(entry.clone()),
                // These remain independent obligations. Neither counts as
                // affirmative evidence of a requested child release.
                Update::Withdrawal(..) | Update::Lifecycle(_) => {}
                _ => return Err(invalid()),
            }
        }
        if let Update::Opening(issuer) = change {
            room.sessions.insert(
                key.session.clone(),
                Session {
                    initiator: issuer.identity.clone(),
                    present: BTreeMap::from([(issuer.participant.clone(), issuer)]),
                    generation: fact.subject_k,
                    revision: 0,
                    terminal: false,
                    through: entry.seq,
                    verified: false,
                },
            );
        } else {
            let session = room.sessions.get_mut(&key.session).ok_or_else(invalid)?;
            if session.generation != fact.subject_k || session.terminal {
                return Err(invalid());
            }
            session.terminal = change.terminal();
            session.revision = fact
                .revision
                .and_then(|revision| u64::try_from(revision).ok())
                .ok_or_else(invalid)?;
            match change {
                Update::Command {
                    accepted: Some(member),
                    ..
                } => {
                    session.present.insert(member.participant.clone(), member);
                }
                Update::Command { left: Some(id), .. }
                | Update::Movement(Some(id))
                | Update::Withdrawal(_, id) => {
                    session.present.remove(&id);
                }
                _ => {}
            }
            if session.terminal {
                session.present.clear();
            }
            session.through = entry.seq;
        }
        Ok(())
    }

    /// Record-only settlements still belong to the original even when
    /// authority has since been withdrawn. They can neither authorize a new
    /// issue nor satisfy a Conversation's outstanding Session end.
    pub(in crate::session_runtime::membership_journal) fn movement(
        &self,
        key: &SessionKey,
        conversation: &ConversationId,
        entry: &Entry,
        source: &connect_durable::OperationSource,
    ) -> ResultAtScan<()> {
        let invalid = || Storage::Invalid("movement outside active Session");
        let f = &entry.fact;
        let room = self
            .rooms
            .get(&(f.tenant_k, f.conversation_k.ok_or_else(invalid)?))
            .ok_or_else(invalid)?;
        let session = room.sessions.get(&key.session).ok_or_else(invalid)?;
        if room.identity.as_ref() != Some(&(key.tenant.clone(), conversation.clone()))
            || f.session_k != Some(session.generation)
            || entry.seq <= session.through
        {
            return Err(invalid());
        }
        if f.subject_kind == connect_durable::session_journal::SUBJECT_DEVICE {
            // Only admissions and attempts can initiate new physical work.
            // Never infer a join from an observed device retirement.
            if connect_durable::device_ledger::is_admission(entry)? {
                let issuer = source.device_issuer().ok_or_else(invalid)?;
                if room.first.is_some()
                    || session.terminal
                    || !session
                        .present
                        .get(&issuer.actor_participant_id)
                        .is_some_and(|actor| {
                            actor.principal == f.actor_k
                                && actor.epoch == issuer.actor_epoch
                                && actor.identity == issuer.initiator_identity
                        })
                {
                    return Err(invalid());
                }
            }
            return Ok(());
        }
        if connect_durable::movement_ledger::is_admission(entry)? {
            let authority = source.replacement().ok_or_else(invalid)?;
            if room.first.is_some()
                || session.terminal
                || authority.initiator_identity != session.initiator
                || !session
                    .present
                    .get(&authority.actor_participant_id)
                    .is_some_and(|actor| {
                        actor.principal == f.actor_k && actor.epoch == authority.actor_epoch
                    })
                || !session
                    .present
                    .values()
                    .any(|m| m.identity == authority.retained_identity && m.principal != f.actor_k)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// A completed replacement changes the topology a later close reserves.
    /// It cannot remove a participant or stand in for a Session end.
    pub(in crate::session_runtime::membership_journal) fn replacement(
        &mut self,
        key: &SessionKey,
        entry: &Entry,
        base: u64,
    ) -> ResultAtScan<()> {
        let invalid = || Storage::Invalid("crossed replacement topology");
        let f = &entry.fact;
        let session = self
            .rooms
            .get_mut(&(f.tenant_k, f.conversation_k.ok_or_else(invalid)?))
            .and_then(|r| r.sessions.get_mut(&key.session))
            .ok_or_else(invalid)?;
        if session.terminal || session.revision != base || entry.seq <= session.through {
            return Err(invalid());
        }
        session.revision = base.checked_add(1).ok_or_else(invalid)?;
        session.through = entry.seq;
        Ok(())
    }

    /// Run the same typed replay as ordinary activation. An unrecorded
    /// withdrawal needs a new cut, never a repair during this scan.
    pub(in crate::session_runtime::membership_journal) async fn recover_session(
        &mut self,
        writer: &Writer,
        directory: Arc<Directory>,
        session: SessionId,
        generation: i64,
        current: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<SlotRef, Refusal> {
        let room = self
            .rooms
            .get_mut(&(directory.tenant_k, directory.conversation_k))
            .ok_or(Refusal::WrongScope)?;
        let seen = room.sessions.get_mut(&session).ok_or(Refusal::WrongScope)?;
        if !self.journal.ptr_eq(&Arc::downgrade(&writer.journal))
            || room.identity.as_ref()
                != Some(&(directory.tenant.clone(), directory.conversation.clone()))
            || seen.generation != generation
            || seen.verified
        {
            return Err(Refusal::WrongScope);
        }
        let (slot, through) = writer
            .recover_once(directory, session.clone(), generation, current, None)
            .await?;
        let projected = writer
            .views
            .session(session.as_str())
            .ok_or(Refusal::Unavailable)?;
        if through != seen.through
            || crate::canonical_sessions::terminal(&projected.state) != seen.terminal
        {
            return Err(Refusal::Conflict);
        }
        seen.verified = true;
        Ok(slot)
    }

    /// Authenticate every cut before the installation can leave private
    /// startup. Session bodies still need the full typed replay below.
    pub(in crate::session_runtime::membership_journal) fn verify_archives(
        &self,
        journal: &Durable,
    ) -> Result<(), Refusal> {
        for (&seq, group) in &self.groups {
            let _ = group.rebuild(journal, self.subject, seq, group.first.fact.occurred_ms)?;
        }
        Ok(())
    }

    /// Consume the temporary index only after normal Session and lifecycle
    /// recovery validated every row. Stage owners privately until all close
    /// groups and all historical audiences have been verified.
    pub(in crate::session_runtime::membership_journal) async fn restore(
        self,
        mut check: impl FnMut(Cut, &Directory) -> Result<(), Refusal>,
        now_ms: i64,
    ) -> Result<Vec<Restored>, Refusal> {
        if self
            .rooms
            .values()
            .any(|room| room.sessions.values().any(|s| !s.verified))
        {
            return Err(Refusal::Unavailable);
        }
        let through = self.through;
        let journal = self.journal.upgrade().ok_or(Refusal::Unavailable)?;
        let unchanged = journal
            .read(move |reader| Ok(reader.session_recovery(through, 1)?.is_empty()))
            .await
            .map_err(|_| Refusal::Unavailable)?
            .value;
        if !unchanged {
            return Err(Refusal::Conflict);
        }
        let mut restored = Vec::with_capacity(self.groups.len());
        for (sequence, group) in self.groups {
            let (cut, room) = group.rebuild(&journal, self.subject, sequence, now_ms)?;
            check(cut, &room.directory)?;
            restored.push(room);
        }
        Ok(restored)
    }
}

impl Group {
    fn rebuild(
        &self,
        journal: &Durable,
        subject: Subject,
        sequence: i64,
        now_ms: i64,
    ) -> Result<(Cut, Restored), Refusal> {
        let first = &self.first.fact;
        if sequence != self.first.seq {
            return Err(Refusal::WrongScope);
        }
        let cut = Cut {
            tenant_k: first.tenant_k,
            conversation_k: first.subject_k,
            sequence,
            revision: first
                .revision
                .and_then(|r| {
                    r.checked_sub(i64::from(matches!(first.phase, Phase::Immediate { .. })))
                })
                .and_then(|r| r.try_into().ok())
                .ok_or(Refusal::WrongScope)?,
        };
        // Never recover historical authorization by reusing a live owner.
        let reservation = Reservation::verified(journal, first)?;
        let options = reservation.options.clone();
        let issuer = reservation.issuer.clone();
        let joined = self
            .releases
            .iter()
            .map(|row| Ok((reservation.release(first, &row.fact)?, row.seq)))
            .collect::<Result<Vec<_>, Refusal>>()?;
        let directory = reservation.historical(cut)?;
        let checkpoint = Checkpoint {
            journal,
            subject,
            original: &directory,
            owned: &self.owned,
        };
        let operation = match &first.phase {
            Phase::Immediate { mutation_id, .. } | Phase::Admission { mutation_id, .. } => {
                mutation_id
            }
            _ => return Err(Refusal::WrongState),
        };
        let scope = checkpoint.scope(&issuer, operation, &options)?;
        let (recovery, finalize) = {
            let mut owner = directory.owner.lock().map_err(|_| Refusal::Unavailable)?;
            checkpoint.restore(
                &mut owner,
                &self.first,
                &self.releases,
                self.committed.as_ref(),
                self.owned.len() + 1,
                now_ms,
            )?
        };
        let pending = if let Recovery::Reconcile(ticket) = &recovery {
            Some(driver::Recovered {
                first: self.first.clone(),
                plan: ticket.plan().clone(),
                joined,
                revisions: self.revisions.clone(),
            })
        } else {
            None
        };
        Ok((
            cut,
            Restored {
                scope,
                options,
                occurred_ms: self
                    .committed
                    .as_ref()
                    .map_or(first.occurred_ms, |e| e.fact.occurred_ms),
                directory,
                recovery,
                finalize,
                pending,
            },
        ))
    }
}

impl Restored {
    /// Keep a recovery-only owner for a joined but unpublished original.
    /// No archived participant or credential is used to authorize a retry.
    pub(in crate::session_runtime::membership_journal) fn record(self) -> Result<Record, Refusal> {
        use connect_store::RuntimeConversationClose as Status;
        let (status, finalize) = match (self.recovery, self.finalize) {
            (Recovery::Closed { revision, sequence }, None) => (
                installed::closed(
                    &self.options,
                    self.directory.conversation.as_str(),
                    revision,
                    sequence,
                    self.occurred_ms,
                ),
                None,
            ),
            (Recovery::Reconcile(_), None) => (
                Status::Closing,
                Some(installed::Resume::Reconcile(Box::new(
                    self.pending.ok_or(Refusal::WrongState)?,
                ))),
            ),
            (Recovery::Finalize(ticket), Some(fact)) => (
                Status::Closing,
                Some(installed::Resume::Joined(
                    ticket,
                    fact,
                    self.directory.owner,
                )),
            ),
            _ => return Err(Refusal::WrongState),
        };
        Ok(Record {
            scope: self.scope,
            expected_revision: self.options.expected_revision,
            status,
            finalize,
        })
    }
}
