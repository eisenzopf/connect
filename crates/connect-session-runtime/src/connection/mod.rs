//! Live Connection state: prepare, offer, answer, ready and retire, the
//! physical binding to the media adapter, and lifetime retirement.
//!
//! This replaces what SQLite holds today in `connection_offers`,
//! `native_offer_operations`, `native_connection_lifetimes` and the live
//! columns of `connections` (`state`, `generation`, `revision`,
//! `observed_runtime_id`, `observed_at`, `readiness_json`):
//!
//! | Today (SQL)                                   | Here (memory)                         |
//! |-----------------------------------------------|---------------------------------------|
//! | `connection_offers` row and its UNIQUE Core ID | [`PrepareSpec`] kept on the entry; Core ID index |
//! | `native_offer_operations.effect_started`, attempt, runtime | the bound [`AttemptId`]   |
//! | `connections.readiness_json`, `observed_*`     | [`Answer`], [`Readiness`], `observed_at` |
//! | `native_connection_lifetimes.retired`          | [`ConnectionState`] and [`RetireCause`] |
//! | binding/immutability triggers                  | typed transitions; stale reports refused |
//!
//! Every method is one bounded synchronous step on one Session's book: hash
//! lookups plus work proportional to the offer's streams (at most
//! [`MAX_STREAMS`]) and the frozen recipients. Nothing depends on how many
//! Connections or Sessions are resident. There is no I/O, clock or storage:
//! callers pass monotonic ticks, and every durable result leaves as a
//! [`Durable`] value inside a [`ConnectionEffect`] for the durable store.
//!
//! Durable results per Connection lifetime, at most three: `Accepted` and
//! `Finished` for the offer original, and `Retired` once a ready Connection
//! ends. A Connection that never became ready ends inside `Finished`. Prepare,
//! answer, retiring and stale or duplicate reports write nothing.
//!
//! Media never waits for storage: readiness takes effect in the turn that
//! learns it and the `Finished` record follows on the store lane. The one
//! wait on storage comes before any media exists: negotiation starts only
//! after the store commits `Accepted` ([`ConnectionBook::reserved`]). So no
//! `Finished` is ever emitted for an original whose acceptance was refused:
//! a cancel, deadline or retire that arrives while the acceptance is pending
//! is held until the store answers, then either finishes the original
//! (committed) or leaves no record at all (refused).
//!
//! Duplicate protection: an original's status is answered from memory only
//! while its entry is retained (see [`ConnectionBook::new`]). After a retired
//! entry is evicted, a retry of the same original is protected only by the
//! durable store, which must keep `Accepted` keyed by original and refuse a
//! second acceptance of it.
mod types;

#[cfg(test)]
mod properties;
#[cfg(test)]
mod tests;

pub use types::{
    Answer, AttemptId, ConnectionEffect, ConnectionError, ConnectionFact, ConnectionState,
    ConnectionView, Durable, EndpointId, Medium, NegotiatedStream, Observed, Offer, OfferAdmit,
    OfferOutcome, OfferPhase, OfferRequest, OfferStatus, OfferedStream, PrepareSpec, Readiness,
    ReadyReport, RetireCause, RuntimeConnectionId, StreamDirection, MAX_STREAMS,
};

use crate::ids::{ConnectionId, OriginalId};
use std::collections::{BTreeSet, HashMap, VecDeque};

type Effects = Vec<ConnectionEffect>;

struct OfferOp {
    original: OriginalId,
    digest: String,
    deadline: u64,
    phase: OfferPhase,
}

struct Entry<B> {
    spec: PrepareSpec,
    /// The binding seam: identity, tenant, credential, key, device, source
    /// lease expiry, resources and preparation record belong to the shared
    /// `binding` module (and quota to `capacity`), not to this one. The book
    /// stores whatever that module hands in at prepare, keeps it with the
    /// entry until eviction, and never reads it.
    binding: B,
    generation: u64,
    revision: u64,
    state: ConnectionState,
    observed_at: Option<u64>,
    offer: Option<OfferOp>,
    /// The attempt bound at the adapter. `Some` from `Negotiate` until the
    /// adapter reports the attempt refused or released.
    attempt: Option<AttemptId>,
    answer: Option<Answer>,
    readiness: Option<Readiness>,
    /// Requested cause while a release is in flight, then the final cause.
    retire: Option<RetireCause>,
    /// A `Release` was sent for the bound attempt.
    releasing: bool,
}

impl<B> Entry<B> {
    fn fact(&self) -> ConnectionFact {
        ConnectionFact {
            connection: self.spec.connection.clone(),
            participant: self.spec.participant.clone(),
            membership_epoch: self.spec.membership_epoch,
            endpoint: self.spec.endpoint.clone(),
            generation: self.generation,
            revision: self.revision,
            state: self.state,
            replaces: self.spec.replaces.clone(),
            stream_revision: self.readiness.as_ref().map(|r| r.stream_revision),
        }
    }

    fn status(&self) -> Option<OfferStatus> {
        self.offer.as_ref().map(|o| OfferStatus {
            original: o.original.clone(),
            connection: self.spec.connection.clone(),
            digest: o.digest.clone(),
            phase: o.phase,
        })
    }

    fn terminal(&self) -> bool {
        self.state == ConnectionState::Retired
    }

    /// Publish a client-visible change: the revision moves exactly when a
    /// fact leaves the book.
    fn publish(&mut self, state: ConnectionState) -> ConnectionFact {
        self.state = state;
        self.revision += 1;
        self.fact()
    }

    /// End the lifetime. Generation advances as the stored row's did, so a
    /// retired Connection's generation is never a live one's.
    /// Returns the fact and whether an attempt was still bound.
    fn retire_now(&mut self, cause: RetireCause) -> (ConnectionFact, bool) {
        self.generation += 1;
        let was_bound = self.attempt.take().is_some();
        self.retire = Some(cause);
        (self.publish(ConnectionState::Retired), was_bound)
    }
}

/// Counters for "work does not depend on residency" checks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BookStats {
    pub resident: usize,
    pub live: usize,
    pub bound_attempts: usize,
    pub retained_terminal: usize,
}

/// One Session's Connections.
///
/// `B` is the per-Connection binding the shared `binding` module defines;
/// the book only carries it (see [`ConnectionBook::prepare_bound`] and
/// [`ConnectionBook::binding`]). Revocation found through that module's own
/// credential/key/device index ends a Connection by calling
/// [`ConnectionBook::retire`] with [`RetireCause::Revoked`]. `()` until that
/// module lands.
pub struct ConnectionBook<B = ()> {
    entries: HashMap<ConnectionId, Entry<B>>,
    by_runtime: HashMap<RuntimeConnectionId, ConnectionId>,
    by_original: HashMap<OriginalId, ConnectionId>,
    next_attempt: u64,
    /// Retired entries kept for status and replay, oldest first.
    terminal: VecDeque<ConnectionId>,
    retain: usize,
    live: usize,
    bound: usize,
}

impl ConnectionBook<()> {
    /// A book without bindings. See [`ConnectionBook::with_bindings`].
    pub fn new(retain: usize) -> Self {
        Self::with_bindings(retain)
    }

    /// `connection.prepare` for a book without bindings.
    pub fn prepare(&mut self, spec: PrepareSpec) -> Result<Effects, ConnectionError> {
        self.prepare_bound(spec, ())
    }
}

impl<B> ConnectionBook<B> {
    /// `retain` bounds how many retired Connections stay readable in memory.
    /// Once an entry is evicted, duplicate protection for its original rests
    /// on the durable store keeping `Accepted` keyed by original.
    pub fn with_bindings(retain: usize) -> Self {
        Self {
            entries: HashMap::new(),
            by_runtime: HashMap::new(),
            by_original: HashMap::new(),
            next_attempt: 0,
            terminal: VecDeque::new(),
            retain: retain.max(1),
            live: 0,
            bound: 0,
        }
    }

    pub fn stats(&self) -> BookStats {
        BookStats {
            resident: self.entries.len(),
            live: self.live,
            bound_attempts: self.bound,
            retained_terminal: self.terminal.len(),
        }
    }

    /// The binding handed in at prepare. Present while the entry is held,
    /// retired entries included, so the binding module can drop its index
    /// entries when it sees the `Retired` fact.
    pub fn binding(&self, connection: &ConnectionId) -> Option<&B> {
        self.entries.get(connection).map(|e| &e.binding)
    }

    pub fn get(&self, connection: &ConnectionId) -> Option<ConnectionView> {
        self.entries.get(connection).map(|e| ConnectionView {
            fact: e.fact(),
            runtime_connection: e.spec.runtime_connection.clone(),
            attempt: e.attempt,
            observed_at: e.observed_at,
            answer: e.answer.clone(),
            readiness: e.readiness.clone(),
            offer: e.status(),
            retired: if e.terminal() { e.retire } else { None },
        })
    }

    /// Status of an original, answered from memory.
    pub fn status(&self, original: &OriginalId) -> Option<OfferStatus> {
        let id = self.by_original.get(original)?;
        self.entries.get(id)?.status()
    }

    /// Which Connection and bound attempt a Core connection ID names.
    pub fn resolve(
        &self,
        runtime: &RuntimeConnectionId,
    ) -> Option<(ConnectionId, Option<AttemptId>)> {
        let id = self.by_runtime.get(runtime)?;
        let e = self.entries.get(id)?;
        Some((id.clone(), e.attempt))
    }

    // ---- commands -------------------------------------------------------

    /// `connection.prepare`: hold a new Connection in `preparing` with its
    /// immutable offer. Nothing durable: a crash before the offer finishes
    /// loses it and the client prepares again.
    ///
    /// `binding` is the shared binding module's value for this Connection;
    /// the book keeps it until the entry is evicted and never interprets it.
    pub fn prepare_bound(
        &mut self,
        spec: PrepareSpec,
        binding: B,
    ) -> Result<Effects, ConnectionError> {
        if spec.generation == 0
            || spec.membership_epoch == 0
            || !spec.offer.valid()
            || spec.replaces.as_ref() == Some(&spec.connection)
        {
            return Err(ConnectionError::InvalidRequest);
        }
        if self.entries.contains_key(&spec.connection)
            || self.by_runtime.contains_key(&spec.runtime_connection)
            || self.by_original.contains_key(&spec.offer_original)
        {
            return Err(ConnectionError::Exists);
        }
        if let Some(old) = spec.replaces.as_ref().and_then(|r| self.entries.get(r)) {
            // Lineage: the same participant, a strictly newer generation than
            // any the replaced Connection had while live.
            let live_generation = if old.terminal() {
                old.generation - 1
            } else {
                old.generation
            };
            if old.spec.participant != spec.participant || spec.generation <= live_generation {
                return Err(ConnectionError::InvalidRequest);
            }
        }
        let id = spec.connection.clone();
        self.by_runtime
            .insert(spec.runtime_connection.clone(), id.clone());
        self.by_original
            .insert(spec.offer_original.clone(), id.clone());
        let mut entry = Entry {
            generation: spec.generation,
            revision: 0,
            state: ConnectionState::Preparing,
            observed_at: None,
            offer: None,
            attempt: None,
            answer: None,
            readiness: None,
            retire: None,
            releasing: false,
            spec,
            binding,
        };
        let fact = entry.publish(ConnectionState::Preparing);
        let recipients = entry.spec.recipients.clone();
        self.entries.insert(id, entry);
        self.live += 1;
        Ok(vec![ConnectionEffect::Hint { fact, recipients }])
    }

    /// `connection.offer`: accept the original bound at prepare. Negotiation
    /// starts only once the store commits `Accepted` ([`Self::reserved`]).
    pub fn offer(
        &mut self,
        request: OfferRequest,
        now: u64,
    ) -> Result<OfferAdmit, ConnectionError> {
        let Some(e) = self.entries.get(&request.connection) else {
            return Err(ConnectionError::UnknownConnection);
        };
        if e.spec.offer_original != request.original {
            return Err(ConnectionError::Conflict);
        }
        if let Some(op) = &e.offer {
            return if op.digest == request.digest {
                Ok(OfferAdmit::Replay(e.status().expect("offer present")))
            } else {
                Err(ConnectionError::Conflict)
            };
        }
        if e.state != ConnectionState::Preparing {
            return Err(ConnectionError::WrongState);
        }
        if request.digest.is_empty() {
            return Err(ConnectionError::InvalidRequest);
        }
        if request.deadline <= now {
            return Err(ConnectionError::Expired);
        }
        let mut effects = Vec::with_capacity(2);
        let e = self.entries.get_mut(&request.connection).expect("checked");
        e.offer = Some(OfferOp {
            original: request.original.clone(),
            digest: request.digest.clone(),
            deadline: request.deadline,
            phase: OfferPhase::Reserving,
        });
        effects.push(ConnectionEffect::Durable(Durable::Accepted {
            original: request.original.clone(),
            digest: request.digest,
            connection: request.connection.clone(),
            participant: e.spec.participant.clone(),
            membership_epoch: e.spec.membership_epoch,
            deadline: request.deadline,
        }));
        effects.push(ConnectionEffect::Schedule {
            original: request.original,
            connection: request.connection.clone(),
            at: request.deadline,
        });
        Ok(OfferAdmit::Accepted(effects))
    }

    /// The store committed `Accepted`. Start negotiating, or, if the
    /// original was stopped while the acceptance was pending, finish it now
    /// that there is an acceptance to finish.
    pub fn reserved(&mut self, original: &OriginalId) -> Result<Effects, ConnectionError> {
        let id = self.connection_of(original)?;
        let e = &self.entries[&id];
        match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Reserving) => Ok(vec![self.negotiate(&id)]),
            Some(OfferPhase::Aborting(why)) if e.attempt.is_none() => {
                Ok(self.unestablished(&id, why))
            }
            // Already confirmed: a duplicate answer from the store.
            Some(_) => Ok(Vec::new()),
            None => Err(ConnectionError::UnknownOriginal),
        }
    }

    /// The store refused `Accepted` (duplicate original, quota). The original
    /// was never accepted, so nothing is recorded for it, now or later. The
    /// Connection returns to `preparing` without an offer and the client may
    /// offer again, unless it was retired while waiting: then it retires now
    /// with a hint, as a Connection that was never offered does.
    ///
    /// Only an original still waiting for its acceptance can be refused. A
    /// refusal after [`Self::reserved`] contradicts the store's own answer and
    /// is rejected with `WrongState` without changing anything.
    pub fn reservation_failed(
        &mut self,
        original: &OriginalId,
    ) -> Result<Effects, ConnectionError> {
        let id = self.connection_of(original)?;
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Reserving) => {
                e.offer = None;
                Ok(Vec::new())
            }
            Some(OfferPhase::Aborting(why)) if e.attempt.is_none() => {
                e.offer = None;
                if why != OfferOutcome::Ended && e.retire.is_none() {
                    return Ok(Vec::new());
                }
                let cause = e.retire.take().unwrap_or(RetireCause::Ended);
                let (fact, was_bound) = e.retire_now(cause);
                let recipients = e.spec.recipients.clone();
                self.end_lifetime(&id, was_bound);
                Ok(vec![ConnectionEffect::Hint { fact, recipients }])
            }
            Some(_) => Err(ConnectionError::WrongState),
            None => Err(ConnectionError::UnknownOriginal),
        }
    }

    /// The owner cancels the original before it is ready.
    pub fn cancel(&mut self, original: &OriginalId) -> Result<Effects, ConnectionError> {
        let id = self.connection_of(original)?;
        match self.entries[&id].offer.as_ref().map(|o| o.phase) {
            None => Err(ConnectionError::UnknownOriginal),
            Some(OfferPhase::Finished(_)) => Err(ConnectionError::Finished),
            Some(OfferPhase::Aborting(_)) => Ok(Vec::new()),
            Some(_) => Ok(self.abandon(&id, OfferOutcome::Cancelled)),
        }
    }

    /// A scheduled deadline fired. Acts only if the original is still
    /// unfinished and its deadline has passed; any other wake is stale.
    pub fn expire(&mut self, original: &OriginalId, now: u64) -> Effects {
        let Ok(id) = self.connection_of(original) else {
            return Vec::new();
        };
        let due = self.entries[&id].offer.as_ref().is_some_and(|o| {
            now >= o.deadline
                && matches!(
                    o.phase,
                    OfferPhase::Reserving | OfferPhase::Negotiating | OfferPhase::Answered
                )
        });
        if !due {
            return Vec::new();
        }
        self.abandon(&id, OfferOutcome::Expired)
    }

    /// End a Connection's lifetime. Idempotent. A ready Connection releases
    /// its physical binding and retires when the adapter confirms; one still
    /// negotiating is aborted and its original ends as `Ended`.
    pub fn retire(
        &mut self,
        connection: &ConnectionId,
        cause: RetireCause,
    ) -> Result<Effects, ConnectionError> {
        if matches!(cause, RetireCause::Lost | RetireCause::Unestablished(_)) {
            // Only adapter reports and offer outcomes produce these.
            return Err(ConnectionError::InvalidRequest);
        }
        let Some(e) = self.entries.get_mut(connection) else {
            return Err(ConnectionError::UnknownConnection);
        };
        match (e.state, e.offer.as_ref().map(|o| o.phase)) {
            (ConnectionState::Retired | ConnectionState::Retiring, _) => Ok(Vec::new()),
            (ConnectionState::Preparing, None) => {
                // Never offered: nothing was recorded, so its end is a hint.
                let (fact, was_bound) = e.retire_now(cause);
                let recipients = e.spec.recipients.clone();
                self.end_lifetime(connection, was_bound);
                Ok(vec![ConnectionEffect::Hint { fact, recipients }])
            }
            (ConnectionState::Preparing, Some(OfferPhase::Aborting(_))) => {
                // Already stopping. Remember the retire, so a refused
                // acceptance still ends the Connection rather than
                // returning it to `preparing`.
                e.retire.get_or_insert(cause);
                Ok(Vec::new())
            }
            (ConnectionState::Preparing, Some(_)) => {
                e.retire = Some(cause);
                Ok(self.abandon(connection, OfferOutcome::Ended))
            }
            (ConnectionState::Unknown, _) if e.releasing => Ok(Vec::new()),
            (ConnectionState::Ready | ConnectionState::Unknown, _) => {
                let attempt = e.attempt.expect("ready and unknown keep their binding");
                if e.state == ConnectionState::Ready {
                    e.state = ConnectionState::Retiring;
                }
                e.retire = Some(cause);
                e.releasing = true;
                Ok(vec![ConnectionEffect::Release {
                    connection: connection.clone(),
                    runtime_connection: e.spec.runtime_connection.clone(),
                    attempt,
                    generation: e.generation,
                }])
            }
        }
    }

    // ---- adapter reports ------------------------------------------------

    /// The adapter answered the offer for this attempt.
    pub fn answered(
        &mut self,
        runtime: &RuntimeConnectionId,
        attempt: AttemptId,
        answer: Answer,
    ) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Negotiating) => {}
            Some(OfferPhase::Answered) => {
                return if e.answer.as_ref() == Some(&answer) {
                    Observed::Duplicate
                } else {
                    Observed::Invalid
                };
            }
            _ => return Observed::Stale,
        }
        if !answer_fits(&e.spec.offer, e.generation, &answer) {
            return Observed::Invalid;
        }
        e.answer = Some(answer);
        e.offer.as_mut().expect("negotiating").phase = OfferPhase::Answered;
        Observed::Applied(Vec::new())
    }

    /// The adapter admitted media on the answered streams. The Connection is
    /// ready in this turn; the `Finished` record follows on the store lane.
    pub fn ready(
        &mut self,
        runtime: &RuntimeConnectionId,
        attempt: AttemptId,
        report: ReadyReport,
        now: u64,
    ) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Answered) => {}
            Some(OfferPhase::Negotiating) => return Observed::Invalid,
            Some(OfferPhase::Finished(OfferOutcome::Completed)) => return Observed::Duplicate,
            _ => return Observed::Stale,
        }
        if report.stream_revision == 0 || report.participant_revision == 0 {
            return Observed::Invalid;
        }
        let answer = e.answer.as_ref().expect("answered");
        let readiness = Readiness {
            streams: answer.streams.clone(),
            stream_revision: report.stream_revision,
            participant_revision: report.participant_revision,
        };
        e.readiness = Some(readiness.clone());
        e.observed_at = Some(now);
        let op = e.offer.as_mut().expect("answered");
        op.phase = OfferPhase::Finished(OfferOutcome::Completed);
        let original = op.original.clone();
        let fact = e.publish(ConnectionState::Ready);
        Observed::Applied(vec![ConnectionEffect::Durable(Durable::Finished {
            original,
            outcome: OfferOutcome::Completed,
            fact,
            readiness: Some(readiness),
            recipients: e.spec.recipients.clone(),
        })])
    }

    /// The adapter definitely allocated nothing for this attempt.
    pub fn refused(&mut self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let outcome = match self.entries[&id].offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Negotiating | OfferPhase::Answered) => OfferOutcome::Refused,
            Some(OfferPhase::Aborting(why)) => why,
            _ => return Observed::Stale,
        };
        Observed::Applied(self.unestablished(&id, outcome))
    }

    /// The adapter could not say whether it allocated. The original ends as
    /// `Unknown`; the attempt stays bound until the adapter reports release.
    pub fn uncertain(&mut self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        let requested = match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Negotiating | OfferPhase::Answered) => None,
            Some(OfferPhase::Aborting(why)) => Some(why),
            Some(OfferPhase::Finished(OfferOutcome::Unknown)) => return Observed::Duplicate,
            _ => return Observed::Stale,
        };
        let op = e.offer.as_mut().expect("present");
        op.phase = OfferPhase::Finished(OfferOutcome::Unknown);
        let original = op.original.clone();
        e.answer = None;
        e.retire = requested.map(RetireCause::Unestablished);
        let fact = e.publish(ConnectionState::Unknown);
        Observed::Applied(vec![ConnectionEffect::Durable(Durable::Finished {
            original,
            outcome: OfferOutcome::Unknown,
            fact,
            readiness: None,
            recipients: e.spec.recipients.clone(),
        })])
    }

    /// The adapter released this attempt's physical binding, asked or not.
    pub fn released(&mut self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.state {
            ConnectionState::Preparing => {
                let outcome = match e.offer.as_ref().map(|o| o.phase) {
                    Some(OfferPhase::Aborting(why)) => why,
                    // Dropped before ready without being asked.
                    _ => OfferOutcome::Failed,
                };
                Observed::Applied(self.unestablished(&id, outcome))
            }
            ConnectionState::Ready | ConnectionState::Retiring | ConnectionState::Unknown => {
                let cause = e.retire.unwrap_or(RetireCause::Lost);
                let (fact, was_bound) = e.retire_now(cause);
                let recipients = e.spec.recipients.clone();
                self.end_lifetime(&id, was_bound);
                Observed::Applied(vec![ConnectionEffect::Durable(Durable::Retired {
                    fact,
                    cause,
                    recipients,
                })])
            }
            ConnectionState::Retired => Observed::Stale,
        }
    }

    // ---- internals ------------------------------------------------------

    fn connection_of(&self, original: &OriginalId) -> Result<ConnectionId, ConnectionError> {
        self.by_original
            .get(original)
            .cloned()
            .ok_or(ConnectionError::UnknownOriginal)
    }

    /// The Connection whose bound attempt is exactly `attempt`.
    fn bound(&self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Option<ConnectionId> {
        let id = self.by_runtime.get(runtime)?;
        (self.entries.get(id)?.attempt == Some(attempt)).then(|| id.clone())
    }

    fn negotiate(&mut self, id: &ConnectionId) -> ConnectionEffect {
        self.next_attempt += 1;
        let attempt = AttemptId(self.next_attempt);
        let e = self.entries.get_mut(id).expect("indexed");
        debug_assert!(e.attempt.is_none(), "one attempt per Connection");
        e.attempt = Some(attempt);
        self.bound += 1;
        let op = e.offer.as_mut().expect("offer present");
        op.phase = OfferPhase::Negotiating;
        ConnectionEffect::Negotiate {
            original: op.original.clone(),
            connection: id.clone(),
            runtime_connection: e.spec.runtime_connection.clone(),
            attempt,
            generation: e.generation,
            offer: e.spec.offer.clone(),
        }
    }

    /// Stop an unfinished original. While its acceptance is pending it waits
    /// for the store's answer (no record may name an unaccepted original);
    /// with an attempt bound, the adapter is asked to abort and the original
    /// ends when it reports the attempt refused or released.
    fn abandon(&mut self, id: &ConnectionId, outcome: OfferOutcome) -> Effects {
        let e = self.entries.get_mut(id).expect("indexed");
        match e.attempt {
            None => {
                let op = e.offer.as_mut().expect("offer present");
                debug_assert_eq!(op.phase, OfferPhase::Reserving);
                op.phase = OfferPhase::Aborting(outcome);
                Vec::new()
            }
            Some(attempt) => {
                e.offer.as_mut().expect("offer present").phase = OfferPhase::Aborting(outcome);
                vec![ConnectionEffect::Abort {
                    connection: id.clone(),
                    runtime_connection: e.spec.runtime_connection.clone(),
                    attempt,
                }]
            }
        }
    }

    /// The original ended before ready and nothing is bound: one durable
    /// record finishes the original and retires the Connection together.
    fn unestablished(&mut self, id: &ConnectionId, outcome: OfferOutcome) -> Effects {
        let e = self.entries.get_mut(id).expect("indexed");
        let op = e.offer.as_mut().expect("offer present");
        op.phase = OfferPhase::Finished(outcome);
        let original = op.original.clone();
        e.answer = None;
        let (fact, was_bound) = e.retire_now(RetireCause::Unestablished(outcome));
        let recipients = e.spec.recipients.clone();
        self.end_lifetime(id, was_bound);
        vec![ConnectionEffect::Durable(Durable::Finished {
            original,
            outcome,
            fact,
            readiness: None,
            recipients,
        })]
    }

    /// Bookkeeping when a lifetime ends: release the attempt count, keep the
    /// entry readable, and evict the oldest retained entries past the bound.
    fn end_lifetime(&mut self, id: &ConnectionId, was_bound: bool) {
        if was_bound {
            self.bound -= 1;
        }
        self.live -= 1;
        self.terminal.push_back(id.clone());
        while self.terminal.len() > self.retain {
            if let Some(old) = self.terminal.pop_front() {
                self.evict(&old);
            }
        }
    }

    fn evict(&mut self, id: &ConnectionId) {
        if let Some(e) = self.entries.remove(id) {
            self.by_runtime.remove(&e.spec.runtime_connection);
            self.by_original.remove(&e.spec.offer_original);
        }
    }

    /// All recipients the book would notify, for tests and diagnostics.
    #[cfg(test)]
    pub(crate) fn recipients_of(&self, id: &ConnectionId) -> BTreeSet<crate::ids::ParticipantId> {
        self.entries[id].spec.recipients.clone()
    }
}

/// The answer must narrow the offer: known streams, same medium, a codec the
/// offer listed, a permitted direction, this generation, unique IDs.
fn answer_fits(offer: &Offer, generation: u64, answer: &Answer) -> bool {
    if answer.streams.is_empty() || answer.streams.len() > MAX_STREAMS {
        return false;
    }
    let mut ids = BTreeSet::new();
    let mut locals = BTreeSet::new();
    answer.streams.iter().all(|s| {
        let Some(offered) = offer.stream(&s.id) else {
            return false;
        };
        ids.insert(&s.id)
            && locals.insert(s.local_id)
            && s.medium == offered.medium
            && offered.direction.permits(s.direction)
            && offered.codecs.contains(&s.codec)
            && s.connection_generation == generation
            && s.stream_generation != 0
    })
}
