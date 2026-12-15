//! Startup discovers public and numeric Session addresses from the journal.
//! Never restore live membership, issuer rights or media from this index.
use super::*;
use close_journal::{Ordered, Subject};
use connect_durable::session_journal::Entry;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Address {
    tenant_k: i64,
    conversation_k: i64,
    session_k: i64,
    conversation: ConversationId,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Catalog {
    pub(super) mains: projection::Mains,
    subjects: HashMap<SessionKey, Address>,
    numeric: HashMap<(i64, i64), SessionKey>,
}

/// The catalog only establishes ordered addresses and terminal markers.
/// Full typed replay remains mandatory before the owner may be restored.
pub(super) enum Update {
    Opening,
    Command { terminal: bool, end: bool },
    Withdrawal(bool),
    Lifecycle(bool),
    Movement,
}

impl Update {
    pub(super) fn terminal(&self) -> bool {
        matches!(
            self,
            Self::Command { terminal: true, .. } | Self::Withdrawal(true) | Self::Lifecycle(true)
        )
    }
}

impl Catalog {
    pub(crate) async fn load(journal: &Durable) -> connect_durable::Result<Self> {
        journal
            .read(|read| Self::scan(read, None))
            .await
            .map(|done| done.value)
    }

    /// The caller must supply the installed discriminator and a bounded
    /// allowance for the close reservations it can restore. This scan alone
    /// cannot establish an authorized close or publish a receipt.
    pub(super) async fn load_registered(
        journal: &Arc<Durable>,
        subject: Subject,
        capacity: usize,
    ) -> connect_durable::Result<(Self, Ordered)> {
        let mut closes = Ordered::new(subject, capacity, journal);
        journal
            .read(move |read| {
                let catalog = Self::scan(read, Some(&mut closes))?;
                Ok((catalog, closes))
            })
            .await
            .map(|done| done.value)
    }

    fn scan(
        read: &connect_durable::Reads<'_>,
        mut closes: Option<&mut Ordered>,
    ) -> connect_durable::Result<Self> {
        let mut next = 0i64;
        let mut catalog = Self::default();

        loop {
            let page = read.session_recovery(next, 128)?;
            let more = page.len() == 128;
            for entry in page {
                if Some(entry.seq) != next.checked_add(1) {
                    return Err(Storage::Invalid("Session sequence gap"));
                }
                next = entry.seq;
                let f = &entry.fact;
                if f.subject_kind != SUBJECT_SESSION
                    && f.subject_kind != delivery::SUBJECT_LIFECYCLE
                {
                    closes
                        .as_deref_mut()
                        .ok_or(Storage::Invalid("unregistered journal subject"))?
                        .conversation(entry)?;
                    continue;
                }
                if f.session_k != Some(f.subject_k)
                    || f.conversation_k.is_none()
                    || f.revision.is_none()
                    || !matches!(f.phase, Phase::Immediate { .. })
                {
                    return Err(Storage::Invalid("crossed Session address"));
                }
                let subject = (f.tenant_k, f.subject_k);
                if f.revision != Some(0) || f.subject_kind == delivery::SUBJECT_LIFECYCLE {
                    let key = catalog
                        .numeric
                        .get(&subject)
                        .ok_or(Storage::Invalid("orphan Session fact"))?;
                    let address = catalog.subjects.get(key).ok_or(Storage::Storage)?;
                    let change = address.update(key, &entry)?;
                    if change.terminal() {
                        catalog
                            .mains
                            .observe(subject, address.conversation_k, false, true);
                    }
                    if let Some(index) = closes.as_deref_mut() {
                        index.session(key, &address.conversation, &entry, change)?;
                    }
                    continue;
                }
                let b: Body = serde_json::from_slice(&f.body)
                    .map_err(|_| Storage::Invalid("Session opening"))?;
                if catalog.numeric.contains_key(&subject)
                    || !b.initial
                    || b.terminal
                    || b.base_revision != 0
                    || b.revision != 0
                    || !matches!(b.request.action, Action::Invite { .. })
                    || b.issuer.principal != f.actor_k
                    || !matches!(f.phase, Phase::Immediate { ref mutation_id, .. } if *mutation_id == b.request.operation_id)
                {
                    return Err(Storage::Invalid("duplicate or malformed Session opening"));
                }
                let key = SessionKey {
                    tenant: TenantId::new(b.tenant)
                        .map_err(|_| Storage::Invalid("Session tenant"))?,
                    session: SessionId::new(b.request.session_id)
                        .map_err(|_| Storage::Invalid("Session address"))?,
                };
                let scope = Address {
                    tenant_k: f.tenant_k,
                    conversation_k: f.conversation_k.ok_or(Storage::Storage)?,
                    session_k: f.subject_k,
                    conversation: ConversationId::new(b.request.conversation_id)
                        .map_err(|_| Storage::Invalid("Session conversation"))?,
                };
                catalog
                    .mains
                    .observe(subject, scope.conversation_k, true, false);
                if let Some(index) = closes.as_deref_mut() {
                    index.session(&key, &scope.conversation, &entry, Update::Opening)?;
                }
                catalog.numeric.insert(subject, key.clone());
                if catalog.subjects.insert(key, scope).is_some() {
                    return Err(Storage::Invalid("ambiguous public Session"));
                }
            }
            if !more {
                if let Some(index) = closes {
                    index.scanned(next);
                }
                return Ok(catalog);
            }
        }
    }
}

impl Address {
    fn update(&self, key: &SessionKey, entry: &Entry) -> connect_durable::Result<Update> {
        let f = &entry.fact;
        let invalid = Storage::Invalid("malformed Session catalog entry");
        if f.conversation_k != Some(self.conversation_k) {
            return Err(invalid);
        }
        let sid = key.session.as_str();
        let cid = self.conversation.as_str();
        if f.subject_kind == delivery::SUBJECT_LIFECYCLE {
            let event = delivery::Published::checked(
                f,
                [self.tenant_k, self.conversation_k, self.session_k],
                sid,
                cid,
            )
            .map_err(|_| invalid)?;
            return Ok(Update::Lifecycle(matches!(
                event.data,
                connect_protocol::events::JournalData::SessionEnded(_)
            )));
        }
        if let Ok(body) = serde_json::from_slice::<Body>(&f.body) {
            if body.initial
                || body.request.session_id != sid
                || body.request.conversation_id != cid
                || body.tenant != key.tenant.as_str()
                || body.issuer.principal != f.actor_k
                || i64::try_from(body.revision).ok() != f.revision
                || !matches!(&f.phase, Phase::Immediate { mutation_id, .. } if mutation_id == &body.request.operation_id)
            {
                return Err(invalid);
            }
            return Ok(Update::Command {
                terminal: body.terminal,
                end: matches!(body.request.action, Action::End { .. }),
            });
        }
        if let Ok(loss) = serde_json::from_slice::<withdrawal::Withdrawal>(&f.body) {
            if loss.session != sid || i64::try_from(loss.revision).ok() != f.revision {
                return Err(invalid);
            }
            return Ok(Update::Withdrawal(loss.terminal));
        }
        if let Ok(change) = serde_json::from_slice::<topology::Movement>(&f.body) {
            if change.effect.session == sid
                && change.effect.conversation == cid
                && change.issuer.principal == f.actor_k
            {
                return Ok(Update::Movement);
            }
        }
        Err(invalid)
    }
}

impl Writer {
    /// The startup index is immutable. Bind new allocations in both directions
    /// under one short lock so concurrent first commands cannot share a key.
    /// A rejected command can retry under the same allocated address.
    pub(super) fn bind_address(
        &self,
        key: &SessionKey,
        directory: &Directory,
        session_k: i64,
        reserve: bool,
    ) -> Result<bool, Refusal> {
        if session_k <= 0 {
            return Err(Refusal::WrongScope);
        }
        let subject = (directory.tenant_k, session_k);
        let address = Address {
            tenant_k: directory.tenant_k,
            conversation_k: directory.conversation_k,
            session_k,
            conversation: directory.conversation.clone(),
        };
        if let Some(scope) = self.catalog.subjects.get(key) {
            return if scope == &address {
                Ok(true)
            } else {
                Err(Refusal::WrongScope)
            };
        }
        if self.catalog.numeric.contains_key(&subject) {
            return Err(Refusal::WrongScope);
        }
        let mut live = self.bindings.lock().map_err(|_| Refusal::Unavailable)?;
        if let Some(known) = live.subjects.get(key) {
            return if known == &address {
                Ok(true)
            } else {
                Err(Refusal::WrongScope)
            };
        }
        if live.numeric.contains_key(&subject) {
            return Err(Refusal::WrongScope);
        }
        if reserve {
            live.numeric.insert(subject, key.clone());
            live.subjects.insert(key.clone(), address);
        }
        Ok(false)
    }

    pub(super) async fn activate_if_cold(
        &self,
        admitted: &Admission,
        session: &SessionId,
        generation: u64,
    ) -> Result<(), Refusal> {
        let directory = &admitted.directory;
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session: session.clone(),
        };
        if !self.bind_address(&key, directory, admitted.session_k, false)? {
            return Ok(());
        }
        match self.runtime.resolve(&key) {
            Ok(slot) => {
                // Another carrier can have a route slot under this public
                // name. That alone cannot replace a committed roster.
                let bound = self.runtime.membership_address(slot, &directory.owner)?;
                return if bound
                    == [
                        directory.tenant_k,
                        directory.conversation_k,
                        admitted.session_k,
                    ] {
                    Ok(())
                } else {
                    Err(Refusal::WrongScope)
                };
            }
            Err(connect_session_runtime::RuntimeError::UnknownSession) => {}
            Err(_) => return Err(Refusal::Unavailable),
        }
        let live = directory.clone();
        let clock = self.clock;
        let deadline = admitted.deadline;
        let duration = std::time::Duration::from_millis(deadline);
        let expires = clock.checked_add(duration).ok_or(Refusal::Unavailable)?;
        let activation = self.recover(
            directory.clone(),
            session.clone(),
            admitted.session_k,
            move || {
                tick(clock) < deadline && live.generation.load(MemoryOrder::Acquire) == generation
            },
        );
        tokio::time::timeout_at(expires, activation)
            .await
            .map_err(|_| Refusal::Unavailable)??;
        Ok(())
    }
}

impl Writer {
    pub(super) fn subjects(&self) -> Vec<(SessionKey, ConversationId, i64)> {
        let mut rows: Vec<_> = self
            .catalog
            .subjects
            .iter()
            .map(|(key, address)| (key.clone(), address.conversation.clone(), address.session_k))
            .collect();
        rows.sort_unstable_by_key(|(_, _, number)| *number);
        rows
    }

    pub(super) fn directory_sessions(
        &self,
        directory: &Directory,
    ) -> Result<Vec<(SessionId, i64)>, Refusal> {
        let live = self.bindings.lock().map_err(|_| Refusal::Unavailable)?;
        Ok(self
            .catalog
            .subjects
            .iter()
            .chain(live.subjects.iter())
            .filter(|(key, a)| {
                key.tenant == directory.tenant && a.conversation == directory.conversation
            })
            .map(|(key, a)| (key.session.clone(), a.session_k))
            .collect())
    }

    pub(super) fn lookup_address(
        &self,
        directory: &Directory,
        session: &SessionId,
    ) -> Result<Option<i64>, Refusal> {
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session: session.clone(),
        };
        let live = self.bindings.lock().map_err(|_| Refusal::Unavailable)?;
        let Some(scope) = self
            .catalog
            .subjects
            .get(&key)
            .or_else(|| live.subjects.get(&key))
        else {
            return Ok(None);
        };
        if (scope.tenant_k, scope.conversation_k, &scope.conversation)
            != (
                directory.tenant_k,
                directory.conversation_k,
                &directory.conversation,
            )
        {
            return Err(Refusal::WrongScope);
        }
        Ok(Some(scope.session_k))
    }
}
