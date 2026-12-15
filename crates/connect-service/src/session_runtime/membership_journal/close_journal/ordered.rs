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
}

struct Group {
    first: Entry,
    owned: Vec<(SessionId, i64)>,
    releases: Vec<Entry>,
    committed: Option<Entry>,
}

struct Session {
    generation: i64,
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
                    || reservation.recipients.is_empty()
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
                self.groups.insert(
                    entry.seq,
                    Group {
                        first: entry,
                        owned,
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
                } => group.releases.push(entry.clone()),
                // These remain independent obligations. Neither counts as
                // affirmative evidence of a requested child release.
                Update::Withdrawal(_) | Update::Lifecycle(_) => {}
                _ => return Err(invalid()),
            }
        }
        if matches!(change, Update::Opening) {
            room.sessions.insert(
                key.session.clone(),
                Session {
                    generation: fact.subject_k,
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
            session.through = entry.seq;
        }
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

    /// Consume the temporary index only after normal Session and lifecycle
    /// recovery validated every row. Stage owners privately until all close
    /// groups and all historical audiences have been verified.
    pub(in crate::session_runtime::membership_journal) async fn restore(
        self,
        mut historical: impl FnMut(Cut) -> Result<Directory, Refusal>,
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
        let unchanged = self
            .journal
            .upgrade()
            .ok_or(Refusal::Unavailable)?
            .read(move |reader| Ok(reader.session_recovery(through, 1)?.is_empty()))
            .await
            .map_err(|_| Refusal::Unavailable)?
            .value;
        if !unchanged {
            return Err(Refusal::Conflict);
        }
        let mut restored = Vec::with_capacity(self.groups.len());
        for (sequence, group) in self.groups {
            let first = &group.first.fact;
            let revision = first.revision.ok_or(Refusal::WrongScope)?;
            let cut = Cut {
                tenant_k: first.tenant_k,
                conversation_k: first.subject_k,
                sequence,
                revision: (revision - i64::from(matches!(first.phase, Phase::Immediate { .. })))
                    .try_into()
                    .map_err(|_| Refusal::WrongScope)?,
            };
            let mut directory = historical(cut)?;
            if directory.tenant_k != cut.tenant_k
                || directory.conversation_k != cut.conversation_k
                || directory.revision() != cut.revision
                || Arc::get_mut(&mut directory.owner).is_none()
            {
                return Err(Refusal::WrongScope);
            }
            let checkpoint = Checkpoint {
                subject: self.subject,
                original: &directory,
                owned: &group.owned,
            };
            let (recovery, finalize) = {
                let mut owner = directory.owner.lock().map_err(|_| Refusal::Unavailable)?;
                checkpoint.restore(
                    &mut owner,
                    &group.first,
                    &group.releases,
                    group.committed.as_ref(),
                    group.owned.len() + 1,
                    now_ms,
                )?
            };
            restored.push(Restored {
                directory,
                recovery,
                finalize,
            });
        }
        Ok(restored)
    }
}
