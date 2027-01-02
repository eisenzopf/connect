//! Private, keyed, allowlisted facts. The replay cursor is startup-only.
use super::*;
use connect_durable::movement_ledger::session_address;
use connect_durable::session_journal::FORMAT_VERSION;
use connect_protocol::transitions::id;
use event_listener::{Event, Listener};
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Instant;

// The waiter may withdraw a pending reservation even while SQLite has
// the writer blocked in BEGIN. After the final guard wins, it must drain
// the real receipt. A timeout cannot establish a known rollback then.
const PENDING: u8 = 0;
const WITHDRAWN: u8 = 1;
const COMMITTING: u8 = 2;

/// One physical delivery's original deadline and cancellation boundary.
/// No authority is retained here. This ticket cannot issue a frame.
pub struct SignalReservation {
    deadline: Instant,
    state: AtomicU8,
    changed: Event,
    #[cfg(test)]
    queued: Event,
    connected: Box<dyn Fn() -> bool + Send + Sync>,
}

impl SignalReservation {
    /// The frame lease starts at recipient admission and is never renewed
    /// while waiting for the writer or the physical submission.
    pub const FRAME_LEASE: std::time::Duration = std::time::Duration::from_millis(200);

    pub(crate) fn direct() -> Arc<Self> {
        Self::new(Instant::now() + Self::FRAME_LEASE, || true)
    }

    #[cfg(test)]
    pub(crate) fn queued_for_test(&self) -> event_listener::EventListener {
        self.queued.listen()
    }

    /// The connection check runs on the writer and must be nonblocking.
    pub fn new(
        deadline: Instant,
        connected: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            deadline,
            state: AtomicU8::new(PENDING),
            changed: Event::new(),
            #[cfg(test)]
            queued: Event::new(),
            connected: Box::new(connected),
        })
    }

    /// Wake only a reservation whose final guard has not won.
    pub fn withdraw(&self) {
        if self
            .state
            .compare_exchange(PENDING, WITHDRAWN, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.changed.notify(usize::MAX);
        }
    }

    fn withdrawn(&self) -> bool {
        self.state.load(Ordering::Acquire) == WITHDRAWN
    }

    fn claim(&self) -> bool {
        (self.connected)()
            && Instant::now() < self.deadline
            && self
                .state
                .compare_exchange(PENDING, COMMITTING, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }
}

/// Only refusal to enqueue may be retried on queue space. A submitted job
/// that reports Busy through its completion still needs commit evidence.
#[derive(Default)]
pub(super) struct Submission {
    pub slot: Option<connect_durable::worker::WriteSlot>,
    pub full: bool,
    pub reservation: Option<Arc<SignalReservation>>,
}

#[derive(Clone, Copy, Serialize, PartialEq, Eq)]
pub(super) struct Address {
    tenant: i64,
    actor: i64,
    conversation: i64,
    session: i64,
    subject: i64,
}

#[derive(Serialize)]
pub(super) enum Change<'a> {
    Open(&'a Source),
    Cancel(&'a cancel::Decision),
    Start {
        target: &'a str,
        frame: &'a str,
        channel: &'a str,
    },
    Outcome {
        target: &'a str,
        disposition: Disposition,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum Saved {
    Open(Box<Source>),
    Cancel(cancel::Decision),
    Start {
        target: String,
        frame: String,
        channel: String,
    },
    Outcome {
        target: String,
        disposition: Disposition,
    },
}

impl Address {
    pub(super) fn new(tenant: i64, actor: i64, conversation: i64, source: &Source) -> Self {
        Self {
            tenant,
            actor,
            conversation,
            session: session_address(tenant, conversation, &source.session),
            subject: session_address(tenant, actor, &source.record),
        }
    }

    pub(super) fn append(
        self,
        store: &Store,
        phase: Phase,
        now: i64,
        revision: u64,
        body: &Change<'_>,
        guard: impl Fn() -> bool + Send + 'static,
    ) -> Result<i64> {
        self.append_in(
            store,
            phase,
            now,
            revision,
            body,
            guard,
            &mut Submission::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn append_in(
        self,
        store: &Store,
        phase: Phase,
        now: i64,
        revision: u64,
        body: &Change<'_>,
        guard: impl Fn() -> bool + Send + 'static,
        submission: &mut Submission,
    ) -> Result<i64> {
        let writer = witness::writer(store)?;
        let mut fact = Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.conversation),
            session_k: Some(self.session),
            subject_k: self.subject,
            subject_kind: SUBJECT_SIGNAL,
            revision: Some(revision.try_into().map_err(|_| Error::storage())?),
            occurred_ms: now.checked_mul(1000).ok_or_else(Error::storage)?,
            phase,
            body: serde_json::to_vec(body).map_err(|_| Error::storage())?,
            deliveries: vec![],
        };
        let tag = seal(writer.ids(), &fact, &fact.body)?;
        fact.body.extend_from_slice(&tag);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let start = submission.reservation.take();
        let listener = start.as_ref().map(|ticket| ticket.changed.listen());
        let gate = start.clone();
        let completed = start.clone();
        writer
            .write_observed_in_slot(
                submission.slot.take(),
                move |db| {
                    if gate.as_ref().is_some_and(|ticket| {
                        ticket.withdrawn() || Instant::now() >= ticket.deadline
                    }) {
                        return Err(connect_durable::Error::Forbidden(
                            "withdrawn signal reservation",
                        ));
                    }
                    let seq = db.append_session_facts(&[fact])?;
                    db.guard_session_commit(move || {
                        guard() && gate.as_ref().is_none_or(|ticket| ticket.claim())
                    })?;
                    Ok(seq)
                },
                move |done| {
                    let _ = tx.send(done);
                    if let Some(ticket) = completed {
                        ticket.changed.notify(usize::MAX);
                    }
                },
            )
            .map_err(|e| {
                submission.full = matches!(e, connect_durable::Error::Busy);
                Error::storage()
            })?;
        if let (Some(ticket), Some(listener)) = (start, listener) {
            #[cfg(test)]
            ticket.queued.notify(usize::MAX);
            if !ticket.withdrawn() && listener.wait_deadline(ticket.deadline).is_none() {
                ticket.withdraw();
            }
            if ticket.withdrawn() {
                return Err(Error::forbidden());
            }
        }
        rx.recv()
            .map_err(|_| Error::storage())?
            .map_err(|e| match e {
                connect_durable::Error::Forbidden(_) => Error::forbidden(),
                _ => Error::storage(),
            })?
            .value
            .first()
            .copied()
            .ok_or_else(Error::storage)
    }
}

fn seal(ids: &IdCodec, f: &Fact, body: &[u8]) -> Result<[u8; 32]> {
    let phase = match &f.phase {
        Phase::Immediate {
            mutation_id,
            digest,
        } => json!([1, mutation_id, digest]),
        Phase::Admission {
            mutation_id,
            digest,
        } => json!([2, mutation_id, digest]),
        Phase::Final { original_seq } => json!([3, original_seq]),
        Phase::Attempt { original_seq } => json!([4, original_seq]),
        Phase::Settlement {
            original_seq,
            attempt_seq,
            terminal,
        } => json!([5, original_seq, attempt_seq, terminal]),
        Phase::Unknown {
            original_seq,
            attempt_seq,
        } => json!([6, original_seq, attempt_seq]),
        Phase::Observation { original_seq } => json!([7, original_seq]),
        _ => return Err(Error::storage()),
    };
    let mut input = serde_json::to_vec(&(
        "signal-fact-v1",
        f.tenant_k,
        f.actor_k,
        f.conversation_k,
        f.session_k,
        f.subject_kind,
        f.subject_k,
        f.revision,
        f.occurred_ms,
        phase,
    ))
    .map_err(|_| Error::storage())?;
    input.extend_from_slice(body);
    Ok(ids.signal_witness(&input))
}

fn decode(entry: &Entry, ids: Option<&IdCodec>) -> Result<Saved> {
    let f = &entry.fact;
    if f.subject_kind != SUBJECT_SIGNAL
        || !f.deliveries.is_empty()
        || f.body.len() <= 32
        || !f.conversation_k.is_some_and(|v| v > 0)
        || !f.session_k.is_some_and(|v| v > 0)
        || !f.revision.is_some_and(|v| v > 0)
        || f.occurred_ms <= 0
        || f.occurred_ms % 1000 != 0
    {
        return Err(Error::storage());
    }
    let (body, tag) = f.body.split_at(f.body.len() - 32);
    if let Some(ids) = ids {
        if seal(ids, f, body)?.as_slice() != tag {
            return Err(Error::storage());
        }
    }
    let saved: Saved = serde_json::from_slice(body).map_err(|_| Error::storage())?;
    match (&saved, &f.phase) {
        (
            Saved::Open(s),
            Phase::Admission { mutation_id, .. } | Phase::Immediate { mutation_id, .. },
        ) => {
            let address = Address::new(
                f.tenant_k,
                f.actor_k,
                f.conversation_k.ok_or_else(Error::storage)?,
                s,
            );
            let refused = matches!(s.observation, Origin::Refused);
            if f.revision != Some(1)
                || &s.operation != mutation_id
                || address.subject != f.subject_k
                || Some(address.session) != f.session_k
                || s.epoch == 0
                || s.targets.len() > 512
                || refused != s.targets.is_empty()
                || refused != matches!(f.phase, Phase::Immediate { .. })
            {
                return Err(Error::storage());
            }
            if let Origin::Signed(obs) = &s.observation {
                obs.validate()?;
            }
        }
        (Saved::Cancel(decision), Phase::Immediate { mutation_id, .. })
            if decision.original > 0
                && decision.original < entry.seq
                && &decision.operation == mutation_id
                && decision.at == f.occurred_ms / 1000 =>
        {
            id(&decision.record)?;
        }
        (
            Saved::Start {
                target,
                frame,
                channel,
            },
            Phase::Attempt { original_seq },
        ) if *original_seq < entry.seq
            && matches!(channel.as_str(), "native" | "sip-info" | "sip-rfc4733") =>
        {
            id(target)?;
            id(frame)?;
        }
        (
            Saved::Outcome {
                target,
                disposition,
            },
            phase,
        ) => {
            id(target)?;
            match (disposition, phase) {
                (Disposition::OutcomeUnknown, Phase::Unknown { .. })
                | (
                    Disposition::NotStarted,
                    Phase::Observation { .. } | Phase::Final { .. } | Phase::Settlement { .. },
                )
                | (Disposition::LocalSubmitted, Phase::Settlement { .. }) => (),
                _ => return Err(Error::storage()),
            }
        }
        _ => return Err(Error::storage()),
    }
    Ok(saved)
}

pub fn replay(entry: &Entry) -> connect_durable::Result<()> {
    decode(entry, None)
        .map(|_| ())
        .map_err(|_| connect_durable::Error::Storage)
}

pub(crate) fn entry(row: &rusqlite::Row<'_>) -> Result<Entry> {
    let storage = |_: rusqlite::Error| Error::storage();
    if row.get::<_, bool>(17).map_err(storage)? {
        return Err(Error::storage());
    }
    let seq = row.get(0).map_err(storage)?;
    let kind: i64 = row.get(7).map_err(storage)?;
    let version: i64 = row.get(8).map_err(storage)?;
    let name: Option<String> = row.get(11).map_err(storage)?;
    let digest: Option<Vec<u8>> = row.get(12).map_err(storage)?;
    let original_seq = row.get(13).map_err(storage)?;
    let attempt: Option<i64> = row.get(14).map_err(storage)?;
    let terminal: i64 = row.get(15).map_err(storage)?;
    if version != FORMAT_VERSION
        || original_seq <= 0
        || original_seq > seq
        || (kind > 2 && (name.is_some() || digest.is_some() || original_seq == seq))
    {
        return Err(Error::storage());
    }
    let phase = match (kind, attempt, terminal) {
        (1, None, 1) | (2, None, 0) if original_seq == seq => {
            let mutation_id = name.ok_or_else(Error::storage)?;
            let digest = digest
                .ok_or_else(Error::storage)?
                .try_into()
                .map_err(|_| Error::storage())?;
            if kind == 1 {
                Phase::Immediate {
                    mutation_id,
                    digest,
                }
            } else {
                Phase::Admission {
                    mutation_id,
                    digest,
                }
            }
        }
        (3, None, 1) => Phase::Final { original_seq },
        (4, Some(t), 0) if t == seq => Phase::Attempt { original_seq },
        (5, Some(attempt_seq), 0 | 1) => Phase::Settlement {
            original_seq,
            attempt_seq,
            terminal: terminal == 1,
        },
        (6, Some(attempt_seq), 0) => Phase::Unknown {
            original_seq,
            attempt_seq,
        },
        (7, None, 0) => Phase::Observation { original_seq },
        _ => return Err(Error::storage()),
    };
    Ok(Entry {
        seq,
        fact: Fact {
            tenant_k: row.get(1).map_err(storage)?,
            conversation_k: row.get(2).map_err(storage)?,
            session_k: row.get(3).map_err(storage)?,
            subject_kind: row.get(4).map_err(storage)?,
            subject_k: row.get(5).map_err(storage)?,
            revision: row.get(6).map_err(storage)?,
            occurred_ms: row.get(9).map_err(storage)?,
            actor_k: row.get(10).map_err(storage)?,
            phase,
            body: row.get(16).map_err(storage)?,
            deliveries: vec![],
        },
    })
}

impl Index {
    pub(crate) fn recover(
        c: &rusqlite::Connection,
        ids: &IdCodec,
        limit: u64,
    ) -> Result<Arc<Self>> {
        let mut q=c.prepare("SELECT seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,revision,
            kind,format_version,occurred_ms,actor_k,mutation_id,digest,original_seq,attempt_seq,terminal,body,
            EXISTS(SELECT 1 FROM durable_journal_deliveries d WHERE d.seq=f.seq)
            FROM durable_journal_facts f WHERE subject_kind=?1 ORDER BY seq").map_err(|_|Error::storage())?;
        let mut rows = q.query([SUBJECT_SIGNAL]).map_err(|_| Error::storage())?;
        let mut entries = HashMap::new();
        let mut decisions = cancel::Decisions::new();
        let mut pending = HashMap::<i64, Arc<Receipt>>::new();
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            let e = entry(row)?;
            let saved = decode(&e, Some(ids))?;
            let f = &e.fact;
            let address = Address {
                tenant: f.tenant_k,
                actor: f.actor_k,
                conversation: f.conversation_k.ok_or_else(Error::storage)?,
                session: f.session_k.ok_or_else(Error::storage)?,
                subject: f.subject_k,
            };
            if let Saved::Open(source) = saved {
                let digest = match f.phase {
                    Phase::Admission { digest, .. } | Phase::Immediate { digest, .. } => digest,
                    _ => return Err(Error::storage()),
                };
                if (entries.len() + decisions.len()) as u64 >= limit {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Signal receipt capacity exceeded",
                    ));
                }
                let r = Arc::new(Receipt::new(
                    *source,
                    address,
                    digest,
                    e.seq,
                    f.occurred_ms / 1000,
                ));
                if entries.insert(r.source.key(), r.clone()).is_some() {
                    return Err(Error::storage());
                }
                if !r.lock()?.done {
                    pending.insert(e.seq, r.clone());
                }
                continue;
            }
            if let Saved::Cancel(d) = saved {
                if (entries.len() + decisions.len()) as u64 >= limit {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Signal receipt capacity exceeded",
                    ));
                }
                let Phase::Immediate { digest, .. } = f.phase else {
                    return Err(Error::storage());
                };
                let r = pending.get(&d.original).ok_or_else(Error::storage)?;
                let mut state = r.lock()?;
                if !r.permits_io()
                    || r.address != address
                    || Some((state.revision + 1) as i64) != f.revision
                {
                    return Err(Error::storage());
                }
                state.revision += 1;
                state.updated = d.at;
                r.cancelled
                    .store(true, std::sync::atomic::Ordering::Release);
                if decisions
                    .insert(
                        (r.source.owner.clone(), d.operation.clone()),
                        (r.clone(), d, digest),
                    )
                    .is_some()
                {
                    return Err(Error::storage());
                }
                continue;
            }
            let original = match f.phase {
                Phase::Attempt { original_seq }
                | Phase::Observation { original_seq }
                | Phase::Final { original_seq }
                | Phase::Settlement { original_seq, .. }
                | Phase::Unknown { original_seq, .. } => original_seq,
                _ => return Err(Error::storage()),
            };
            let receipt = pending.get(&original).ok_or_else(Error::storage)?.clone();
            let mut state = receipt.lock()?;
            if receipt.address != address || Some((state.revision + 1) as i64) != f.revision {
                return Err(Error::storage());
            }
            match saved {
                Saved::Start {
                    target,
                    frame,
                    channel,
                } => {
                    let recipient = receipt
                        .source
                        .targets
                        .get(&target)
                        .ok_or_else(Error::storage)?;
                    if (channel == "native") != (recipient.kind == "native") {
                        return Err(Error::storage());
                    }
                    let t = state.targets.get_mut(&target).ok_or_else(Error::storage)?;
                    if !receipt.permits_io() || t.attempt.is_some() || t.outcome.is_some() {
                        return Err(Error::storage());
                    }
                    t.attempt = Some((e.seq, frame));
                }
                Saved::Outcome {
                    target,
                    disposition,
                } => {
                    let (phase, complete) = state
                        .outcome_phase(&target, disposition, original)
                        .map_err(|_| Error::storage())?;
                    if phase != f.phase {
                        return Err(Error::storage());
                    }
                    state
                        .targets
                        .get_mut(&target)
                        .ok_or_else(Error::storage)?
                        .outcome = Some(disposition);
                    state.done = complete;
                    if state.done {
                        pending.remove(&original);
                    }
                }
                _ => return Err(Error::storage()),
            }
            state.revision += 1;
            state.updated = f.occurred_ms / 1000;
        }
        let mut recovered = [0u32; 2];
        for r in pending.into_values() {
            recovered[usize::from(matches!(r.source.observation, Origin::Telephone(_)))] += 1;
            // A restart proves lost custody, never a successful submission.
            // Known outcomes dominate a missing final acknowledgement.
            let mut s = r.lock()?;
            s.interrupted = r.permits_io() && s.targets.values().all(|t| t.attempt.is_none());
            for t in s.targets.values_mut() {
                if t.outcome.is_none() {
                    t.outcome = Some(if t.attempt.is_some() {
                        Disposition::OutcomeUnknown
                    } else {
                        Disposition::NotStarted
                    });
                }
            }
            s.done = true;
        }
        let operations = entries
            .keys()
            .chain(decisions.keys())
            .map(|(_, operation)| operation.clone())
            .collect();
        Ok(Arc::new(Self {
            operations: std::sync::RwLock::new(operations),
            unrecorded: Default::default(),
            unqueued: Default::default(),
            recovery: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            lose_receipt: Default::default(),
            reserved: Default::default(),
            entries: Mutex::new(entries),
            recovered: Mutex::new(recovered),
            decisions: Mutex::new(decisions),
        }))
    }
}

#[cfg(feature = "test-support")]
mod inspect;
#[cfg(test)]
mod tests;
