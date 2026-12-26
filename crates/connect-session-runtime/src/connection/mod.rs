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
//! while its entry is retained (see [`ConnectionBook::with_model`]). After a retired
//! entry is evicted, a retry of the same original is protected only by the
//! durable store, which must keep `Accepted` keyed by original and refuse a
//! second acceptance of it.
mod commands;
mod control;
mod flow;
mod observations;
mod signal;
mod types;
pub use control::{ControlEffect, ControlFacts, ControlIntent, ControlTurn};
pub use flow::OfferAuthority;
pub use signal::{SignalEffect, SignalFacts, SignalIntent};

#[cfg(test)]
mod properties;
#[cfg(test)]
pub(crate) mod tests;

pub use types::{
    Answer, AttemptId, ConnectionEffect, ConnectionError, ConnectionFact, ConnectionState,
    ConnectionView, Durable, EndpointId, Medium, NegotiatedStream, Observed, Offer, OfferAdmit,
    OfferOutcome, OfferPhase, OfferRequest, OfferStatus, OfferedStream, PrepareSpec, Readiness,
    ReadyReport, Reservation, RetireCause, RuntimeConnectionId, StreamDirection, MAX_STREAMS,
};

use crate::ids::{ConnectionId, OriginalId};
use std::collections::{BTreeSet, HashMap, VecDeque};

type Effects = Vec<ConnectionEffect>;

struct OfferOp {
    reservation: Reservation,
    original: OriginalId,
    digest: String,
    deadline: u64,
    phase: OfferPhase,
}

struct Entry<B> {
    transport: flow::Flow,
    spec: PrepareSpec,
    /// The binding seam: identity, tenant, credential, key, device, source
    /// lease expiry, resources and preparation record belong to the shared
    /// `binding` module (and quota to `capacity`), not to this one. The book
    /// stores whatever that module hands in at prepare, keeps it with the
    /// entry until eviction. The host checks it on each admission.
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
        // The Finished result owns the historical Ready observation.
        // It is never evidence for the new, retired generation.
        self.answer = None;
        self.readiness = None;
        self.observed_at = None;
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
    model: crate::RuntimeModel,
    authority: fn(&B, &PrepareSpec, u64) -> OfferAuthority,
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

#[cfg(test)]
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
    #[cfg(test)]
    pub fn with_bindings(retain: usize) -> Self {
        Self::with_model(crate::RuntimeModel::compiled(), retain, |_, _, revision| {
            OfferAuthority {
                current: true,
                binding: true,
                capacity: true,
                expected_revision: Some(revision),
            }
        })
    }

    /// The Session supplies the approved startup chart and its non-blocking
    /// authorization check. Only tests may use uncredentialed bindings.
    pub fn with_model(
        model: crate::RuntimeModel,
        retain: usize,
        authority: fn(&B, &PrepareSpec, u64) -> OfferAuthority,
    ) -> Self {
        Self {
            model,
            authority,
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

    pub(crate) fn owns(&self, id: &ConnectionId, ticket: &Reservation) -> bool {
        self.entries
            .get(id)
            .and_then(|e| e.offer.as_ref())
            .is_some_and(|o| &o.reservation == ticket)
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
    fn abandon(
        &mut self,
        id: &ConnectionId,
        outcome: OfferOutcome,
        now: u64,
    ) -> Result<Effects, ConnectionError> {
        let e = self.entries.get_mut(id).expect("indexed");
        let op = e.offer.as_mut().expect("offer present");
        let abort = e
            .transport
            .stop(outcome, e.attempt.is_some(), now, op.deadline, e.revision)?;
        op.phase = OfferPhase::Aborting(outcome);
        Ok(if abort {
            vec![ConnectionEffect::Abort {
                connection: id.clone(),
                runtime_connection: e.spec.runtime_connection.clone(),
                attempt: e.attempt.expect("abort names the submitted attempt"),
            }]
        } else {
            Vec::new()
        })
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
impl<B> ConnectionBook<B> {
    /// Until when this device's offer may still bring its first audio. Only an
    /// unexpired offer with currently authorized binding counts, while it is
    /// negotiated or once it completed. A releasing device never does.
    fn returns_until(&self, entry: &Entry<B>, now: u64) -> Option<u64> {
        let op = entry.offer.as_ref()?;
        if !matches!(
            entry.state,
            ConnectionState::Preparing | ConnectionState::Ready
        ) || entry.releasing
            || entry.attempt.is_none()
            || op.deadline <= now
        {
            return None;
        }
        let proof = (self.authority)(&entry.binding, &entry.spec, entry.revision);
        (proof.current && proof.binding).then_some(op.deadline)
    }

    /// The offers that defer an expired reconnect timer, by the first to end.
    pub(crate) fn pending_until(&self, now: u64) -> Option<u64> {
        self.entries
            .values()
            .filter_map(|entry| self.returns_until(entry, now))
            .min()
    }

    pub(crate) fn device_pending_until(
        &self,
        runtime: &RuntimeConnectionId,
        now: u64,
    ) -> Option<u64> {
        self.returns_until(self.entries.get(self.by_runtime.get(runtime)?)?, now)
    }
}
