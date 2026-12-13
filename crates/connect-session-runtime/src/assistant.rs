//! Live state of public assistant sessions (command C1: start and end) and
//! their context updates (command C2).
//!
//! This replaces the live columns of `native_assistant_providers` and
//! `native_assistant_context_updates` in connect-store (attempt, runtime
//! epoch, the started flags and leases, `uncertain`, the running provider
//! session) and the triggers that guarded their order:
//!
//! | Today (SQL)                                   | Here (memory)                              |
//! |-----------------------------------------------|--------------------------------------------|
//! | `creation_started`, `export_started`, `end_started` flags and their trigger order | [`Phase`] and one awaited effect at a time |
//! | `creation_expires_at`, `export_expires_at`, `end_expires_at` leases | one deadline per session ([`Request::expires_at`]) |
//! | `uncertain`, `end_uncertain`, `problem`       | [`Receipt`] fields, written once at the finish |
//! | `provider_ref` capture (never replaced)       | [`Assistants::created`] refuses a second reference |
//! | update ordinal and `instance_delivery_id`     | [`Update`] entries of the live instance    |
//! | credential re-checks per poll                 | the [`BindingIndex`] fences the session once |
//!
//! Durable results are not kept here. Every turn returns [`Intent`]s that the
//! host forwards to its durable worker: accept an operation, begin an
//! external effect (committed as Submitting before anything is sent), settle
//! it, and finish the operation with its receipt. An operation finishes once,
//! after its last effect, so the finish carries the whole receipt.
//!
//! Rules (each has a counter-test in `assistant/tests.rs`):
//!
//! * Nothing leaves the process before its effect is committed: a turn that
//!   wants provider IO returns [`Intent::BeginEffect`] and the host may send
//!   only after [`Assistants::committed`] answers [`Send`].
//! * One effect is awaited at a time per session, in the order create, then
//!   export (after-creation timing only), then end. Initialization timing
//!   carries the context in the creation itself, so it has no export effect.
//! * An unanswered effect is never retried here. A lost answer finishes the
//!   operation `uncertain` with problem `unknown`; the attempt stays
//!   Submitting until restart recovery closes it Unknown.
//! * A provider reference is captured once and never replaced.
//! * A cancel is acknowledged only as [`CancelAck::Pending`]; the outcome is
//!   the finish's receipt.
//! * A deadline that passes before any effect closes the operation Failed with
//!   code `expired` ([`Intent::Expire`]). Once an effect is in flight the
//!   deadline is an unknown outcome for that effect.
//! * A revocation reaches a session only through the binding index and stops
//!   it once; its receipt keeps what was confirmed.
//! * Updates (C2) run only on a live instance, one at a time, each its own
//!   operation and export effect.
//!
//! Pure memory: no I/O, clock, randomness or storage. IDs and ticks (Unix
//! milliseconds, the durable store's deadline unit) are passed in.
mod document;
#[cfg(test)]
mod properties;
#[cfg(test)]
mod tests;

use crate::binding::{Binding, BindingIndex, Fence, Subject};
use std::collections::{BTreeMap, HashMap};

/// Provider name of every assistant effect.
pub const PROVIDER: &str = "vapi-assistant";
/// Durable command type of an assistant session (C1).
pub const SESSION_COMMAND: &str = "assistant.session";
/// Durable command type of a context update (C2).
pub const UPDATE_COMMAND: &str = "assistant.context_update";
/// Most updates one live instance may hold (pending or finished).
pub const MAX_UPDATES: usize = 16;

/// The idempotency key: the client's logical operation within its owner.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub tenant: String,
    pub owner: String,
    pub operation: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Timing {
    /// Create the provider session, then export the context to it.
    AfterCreation,
    /// The creation request carries the context.
    Initialization,
}

/// The exact public native Connection the assistant serves.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Destination {
    pub conversation: String,
    pub session: String,
    pub connection: String,
    pub generation: u64,
}

/// One accepted logical assistant session request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub key: Key,
    pub credential: String,
    pub endpoint: String,
    pub destination: Destination,
    pub timing: Timing,
    /// Wall-clock deadline (Unix ms) for the whole start.
    pub expires_at: u64,
}

impl Request {
    /// The canonical command the durable digest is taken over. The same
    /// logical operation with any other binding is a conflict.
    pub fn canonical(&self) -> String {
        let d = &self.destination;
        format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}",
            SESSION_COMMAND,
            self.key.operation,
            self.credential,
            self.endpoint,
            d.conversation,
            d.session,
            d.connection,
            d.generation,
            match self.timing {
                Timing::AfterCreation => "after_creation",
                Timing::Initialization => "initialization",
            }
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum EffectKind {
    Create,
    Export,
    End,
    /// The export of update `ordinal` (C2).
    Update(u16),
}

/// One external attempt as the durable store records it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectRef {
    pub id: String,
    pub provider: &'static str,
    pub idempotency_key: String,
}

impl EffectRef {
    fn new(delivery: &str, kind: EffectKind) -> Self {
        let id = match kind {
            EffectKind::Create => format!("create_{delivery}"),
            EffectKind::Export => format!("export_{delivery}"),
            EffectKind::End => format!("end_{delivery}"),
            EffectKind::Update(n) => format!("update_{n}_{delivery}"),
        };
        Self {
            idempotency_key: id.clone(),
            id,
            provider: PROVIDER,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiptState {
    Pending,
    Delivered,
    Failed,
    Uncertain,
}

impl ReceiptState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Uncertain => "uncertain",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Problem {
    Rejected,
    /// The provider echoed only a prefix of the context.
    Truncated,
    /// The provider session ended before it confirmed the context.
    Incomplete,
    Unknown,
}

impl Problem {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rejected => "rejected",
            Self::Truncated => "truncated",
            Self::Incomplete => "incomplete",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiptPhase {
    Initialization,
    PostCreation,
    Update,
}

/// What the effects reached, as the client's receipt reports it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Lifecycle {
    pub creation_admitted: bool,
    pub creation_confirmed: bool,
    pub export_admitted: bool,
    pub delivery_confirmed: bool,
    pub cleanup_admitted: bool,
    pub cleanup_uncertain: bool,
    pub closed: bool,
}

/// The durable result of one operation, written once at its finish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub delivery: String,
    pub state: ReceiptState,
    pub problem: Option<Problem>,
    pub provider_ref: Option<String>,
    pub phase: ReceiptPhase,
    /// The instance's delivery for an update.
    pub parent: Option<String>,
    pub destination: Destination,
    pub lifecycle: Lifecycle,
}

impl Receipt {
    /// The durable failure code, or `None` for a success. Never `expired` or
    /// `interrupted`, which only close-out writes.
    pub fn failure_code(&self) -> Option<&'static str> {
        match (self.state, self.problem) {
            (ReceiptState::Delivered, _) => None,
            (_, Some(Problem::Rejected)) => Some("provider-rejected"),
            (_, Some(Problem::Truncated)) => Some("provider-context-truncated"),
            (_, Some(Problem::Incomplete)) => Some("provider-context-incomplete"),
            (_, Some(Problem::Unknown)) => Some("provider-outcome-unknown"),
            (ReceiptState::Failed, None) => Some("not-delivered"),
            (_, None) => Some("not-delivered"),
        }
    }
}

/// A durable write the host forwards, in order, to its durable worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Intent {
    /// Accept the operation (`command` is [`SESSION_COMMAND`] or
    /// [`UPDATE_COMMAND`]) with a digest over `canonical`.
    Accept {
        delivery: String,
        key: Key,
        command: &'static str,
        canonical: String,
        destination: Destination,
        expires_at: Option<u64>,
    },
    /// Commit the attempt as Submitting (and the operation Committing).
    /// Report the commit with [`Assistants::committed`] before sending.
    BeginEffect {
        delivery: String,
        operation: Key,
        kind: EffectKind,
        effect: EffectRef,
    },
    /// Record the provider's answer once.
    SettleEffect {
        delivery: String,
        effect: EffectRef,
        confirmed: bool,
        provider_ref: Option<String>,
    },
    /// Finish the operation with its receipt. Its last intent.
    Finish { operation: Key, receipt: Receipt },
    /// The deadline passed before any effect: close the Accepted operation
    /// Failed with code `expired`.
    Expire { operation: Key, delivery: String },
}

/// Permission to send exactly one committed effect.
#[derive(Debug, PartialEq, Eq)]
pub struct Send {
    pub delivery: String,
    pub kind: EffectKind,
    pub effect: EffectRef,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelAck {
    /// Recorded; the outcome comes from the committed finish.
    Pending,
}

/// Where a session is. Only one effect is ever awaited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The durable accept is not committed yet.
    Accepting,
    /// Accepted; no effect begun.
    Ready,
    /// The effect was asked for; its Submitting row is not committed yet.
    Committing(EffectKind),
    /// The effect may be in flight.
    Awaiting(EffectKind),
    /// Created (after-creation timing), export not begun.
    Created,
    /// The context is applied; the instance takes updates.
    Live,
    /// Finished; only receipt reads remain until [`Assistants::remove`].
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No such live session (or update).
    Unknown,
    /// The same operation is bound to another destination or command.
    Conflict,
    /// The turn does not apply in this phase.
    OutOfOrder,
    /// The credential, key, device or identity is revoked or its lease passed.
    Forbidden,
    /// A second provider reference, or an invalid one.
    InvalidReference,
    /// The instance holds [`MAX_UPDATES`] updates.
    Capacity,
}

/// What an admission did.
#[derive(Debug, PartialEq, Eq)]
pub enum Admit {
    /// New: forward the intents (one Accept).
    New(Vec<Intent>),
    /// The same logical request is live in this process: its delivery.
    Live { delivery: String },
}

/// One context update (C2) of a live instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Update {
    pub key: Key,
    pub delivery: String,
    pub ordinal: u16,
    pub phase: Phase,
    pub receipt: Option<Receipt>,
}

struct Live {
    request: Request,
    delivery: String,
    phase: Phase,
    provider_ref: Option<String>,
    lifecycle: Lifecycle,
    problem: Option<Problem>,
    delivered: bool,
    cancel_requested: bool,
    fenced: bool,
    updates: BTreeMap<u16, Update>,
    update_keys: HashMap<Key, u16>,
    receipt: Option<Receipt>,
}

impl Live {
    fn receipt(&self) -> Receipt {
        Receipt {
            delivery: self.delivery.clone(),
            state: if self.delivered {
                ReceiptState::Delivered
            } else if matches!(self.problem, Some(Problem::Unknown | Problem::Incomplete)) {
                // The provider ended or never answered: whether the context
                // applied is not known.
                ReceiptState::Uncertain
            } else if self.phase == Phase::Finished {
                ReceiptState::Failed
            } else {
                ReceiptState::Pending
            },
            problem: if self.delivered { None } else { self.problem },
            provider_ref: self.provider_ref.clone(),
            phase: match self.request.timing {
                Timing::Initialization => ReceiptPhase::Initialization,
                Timing::AfterCreation => ReceiptPhase::PostCreation,
            },
            parent: None,
            destination: self.request.destination.clone(),
            lifecycle: self.lifecycle,
        }
    }
    fn busy_update(&self) -> bool {
        self.updates
            .values()
            .any(|u| !matches!(u.phase, Phase::Finished))
    }
}

/// Every live assistant session of one shard (or the installation).
#[derive(Default)]
pub struct Assistants {
    live: HashMap<String, Live>,
    by_key: HashMap<Key, String>,
    /// Update delivery -> (instance delivery, ordinal).
    updates: HashMap<String, (String, u16)>,
    deadlines: std::collections::BTreeSet<(u64, String)>,
    bindings: BindingIndex<String>,
}

fn valid_reference(reference: &str) -> bool {
    !reference.is_empty()
        && reference.len() <= 512
        && reference
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

impl Assistants {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.live.len()
    }

    pub fn is_empty(&self) -> bool {
        self.live.is_empty()
    }

    pub fn phase(&self, delivery: &str) -> Option<Phase> {
        self.live.get(delivery).map(|l| l.phase)
    }

    pub fn provider_ref(&self, delivery: &str) -> Option<&str> {
        self.live.get(delivery)?.provider_ref.as_deref()
    }

    pub fn request(&self, delivery: &str) -> Option<&Request> {
        self.live.get(delivery).map(|l| &l.request)
    }

    /// The receipt as it stands (the finished one once finished).
    pub fn receipt(&self, delivery: &str) -> Option<Receipt> {
        let live = self.live.get(delivery)?;
        Some(live.receipt.clone().unwrap_or_else(|| live.receipt()))
    }

    pub fn update(&self, delivery: &str) -> Option<&Update> {
        let (instance, ordinal) = self.updates.get(delivery)?;
        self.live.get(instance)?.updates.get(ordinal)
    }

    pub fn fenced(&self, delivery: &str) -> bool {
        self.live.get(delivery).is_some_and(|l| l.fenced)
    }

    /// The contexts a live instance's observations may draw on: the instance
    /// itself and its applied updates, in ordinal order. `None` unless the
    /// instance is delivered, live, unfenced and not cancelled, so a closing,
    /// ended or revoked session publishes nothing. An update whose export was
    /// begun and is not confirmed applied (in flight, refused or unknown) may
    /// have changed the provider's memory: `None` from then on. An update
    /// accepted but not begun does not taint it.
    pub fn memory(&self, delivery: &str) -> Option<Vec<String>> {
        let live = self.live.get(delivery)?;
        if !live.delivered || live.phase != Phase::Live || live.fenced || live.cancel_requested {
            return None;
        }
        let mut out = vec![live.delivery.clone()];
        for update in live.updates.values() {
            let begun = match update.phase {
                Phase::Committing(_) | Phase::Awaiting(_) => true,
                Phase::Finished => update
                    .receipt
                    .as_ref()
                    .is_some_and(|r| r.lifecycle.export_admitted),
                _ => false,
            };
            if !begun {
                continue;
            }
            match &update.receipt {
                Some(r) if r.state == ReceiptState::Delivered => out.push(update.delivery.clone()),
                _ => return None,
            }
        }
        Some(out)
    }

    /// The earliest session deadline or binding lease, for the host's timer.
    pub fn next_deadline(&self) -> Option<u64> {
        let session = self.deadlines.iter().next().map(|(t, _)| *t);
        match (session, self.bindings.next_deadline()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Admit a new logical request under `binding`, with the delivery ID the
    /// host chose. The same key live in this process answers its delivery;
    /// the same key with another binding is a conflict.
    pub fn admit(
        &mut self,
        request: Request,
        delivery: String,
        binding: Binding,
        now: u64,
    ) -> Result<Admit, Refusal> {
        if let Some(existing) = self.by_key.get(&request.key) {
            let live = &self.live[existing];
            if live.request != request {
                return Err(Refusal::Conflict);
            }
            return Ok(Admit::Live {
                delivery: existing.clone(),
            });
        }
        if self.live.contains_key(&delivery) || self.updates.contains_key(&delivery) {
            return Err(Refusal::Conflict);
        }
        if request.expires_at <= now {
            return Err(Refusal::Forbidden);
        }
        self.bindings
            .bind(delivery.clone(), binding, now)
            .map_err(|_| Refusal::Forbidden)?;
        let intent = Intent::Accept {
            delivery: delivery.clone(),
            key: request.key.clone(),
            command: SESSION_COMMAND,
            canonical: request.canonical(),
            destination: request.destination.clone(),
            expires_at: Some(request.expires_at),
        };
        self.deadlines
            .insert((request.expires_at, delivery.clone()));
        self.by_key.insert(request.key.clone(), delivery.clone());
        self.live.insert(
            delivery.clone(),
            Live {
                request,
                delivery,
                phase: Phase::Accepting,
                provider_ref: None,
                lifecycle: Lifecycle::default(),
                problem: None,
                delivered: false,
                cancel_requested: false,
                fenced: false,
                updates: BTreeMap::new(),
                update_keys: HashMap::new(),
                receipt: None,
            },
        );
        Ok(Admit::New(vec![intent]))
    }

    /// The durable accept committed.
    pub fn accepted(&mut self, delivery: &str) -> Result<(), Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        if live.phase != Phase::Accepting {
            return Err(Refusal::OutOfOrder);
        }
        live.phase = Phase::Ready;
        Ok(())
    }

    /// The durable accept was refused or answered with a stored record: the
    /// live entry goes, nothing was begun.
    pub fn abandon(&mut self, delivery: &str) -> Result<(), Refusal> {
        let live = self.live.get(delivery).ok_or(Refusal::Unknown)?;
        if live.phase != Phase::Accepting {
            return Err(Refusal::OutOfOrder);
        }
        self.remove(delivery);
        Ok(())
    }

    fn ask(&mut self, delivery: &str, kind: EffectKind) -> Result<Vec<Intent>, Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        let allowed = match kind {
            EffectKind::Create => live.phase == Phase::Ready,
            EffectKind::Export => {
                live.phase == Phase::Created
                    && live.request.timing == Timing::AfterCreation
                    && !live.lifecycle.export_admitted
                    && live.problem.is_none()
            }
            EffectKind::End => {
                live.provider_ref.is_some()
                    && matches!(live.phase, Phase::Created | Phase::Live)
                    && !live.lifecycle.cleanup_admitted
                    && !live.busy_update()
            }
            EffectKind::Update(_) => false,
        };
        if !allowed || live.fenced && kind != EffectKind::End {
            return Err(Refusal::OutOfOrder);
        }
        if live.cancel_requested && kind != EffectKind::End {
            return Err(Refusal::OutOfOrder);
        }
        live.phase = Phase::Committing(kind);
        Ok(vec![Intent::BeginEffect {
            delivery: delivery.to_owned(),
            operation: live.request.key.clone(),
            kind,
            effect: EffectRef::new(delivery, kind),
        }])
    }

    /// Ask to create the provider session.
    pub fn begin_create(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        self.ask(delivery, EffectKind::Create)
    }

    /// Ask to export the context (after-creation timing).
    pub fn begin_export(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        self.ask(delivery, EffectKind::Export)
    }

    /// Ask to end the captured provider session.
    pub fn begin_end(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        self.ask(delivery, EffectKind::End)
    }

    /// The Submitting row of `kind` committed: send it now, once.
    pub fn committed(&mut self, delivery: &str, kind: EffectKind) -> Result<Send, Refusal> {
        if let EffectKind::Update(n) = kind {
            let (instance, update) = self.update_entry(delivery, n)?;
            if update.phase != Phase::Committing(kind) {
                return Err(Refusal::OutOfOrder);
            }
            update.phase = Phase::Awaiting(kind);
            let instance = instance.to_owned();
            return Ok(Send {
                delivery: delivery.to_owned(),
                kind,
                effect: EffectRef::new(&instance, kind),
            });
        }
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        if live.phase != Phase::Committing(kind) {
            return Err(Refusal::OutOfOrder);
        }
        live.phase = Phase::Awaiting(kind);
        match kind {
            EffectKind::Create => {
                live.lifecycle.creation_admitted = true;
                if live.request.timing == Timing::Initialization {
                    live.lifecycle.export_admitted = true;
                }
            }
            EffectKind::Export => live.lifecycle.export_admitted = true,
            EffectKind::End => live.lifecycle.cleanup_admitted = true,
            EffectKind::Update(_) => {}
        }
        Ok(Send {
            delivery: delivery.to_owned(),
            kind,
            effect: EffectRef::new(delivery, kind),
        })
    }

    /// The begin was refused: nothing was sent. The session finishes with
    /// what it has (an end refusal leaves cleanup uncertain).
    pub fn begin_refused(
        &mut self,
        delivery: &str,
        kind: EffectKind,
    ) -> Result<Vec<Intent>, Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        if live.phase != Phase::Committing(kind) {
            return Err(Refusal::OutOfOrder);
        }
        if kind == EffectKind::End {
            live.lifecycle.cleanup_uncertain = true;
        }
        Ok(self.finish(delivery))
    }

    fn awaiting(&mut self, delivery: &str, kind: EffectKind) -> Result<&mut Live, Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        if live.phase != Phase::Awaiting(kind) {
            return Err(Refusal::OutOfOrder);
        }
        Ok(live)
    }

    /// The creation answered with its reference.
    pub fn created(&mut self, delivery: &str, reference: &str) -> Result<Vec<Intent>, Refusal> {
        let live = self.awaiting(delivery, EffectKind::Create)?;
        if live.provider_ref.is_some() || !valid_reference(reference) {
            return Err(Refusal::InvalidReference);
        }
        live.provider_ref = Some(reference.to_owned());
        live.lifecycle.creation_confirmed = true;
        live.phase = Phase::Created;
        Ok(vec![Intent::SettleEffect {
            delivery: delivery.to_owned(),
            effect: EffectRef::new(delivery, EffectKind::Create),
            confirmed: true,
            provider_ref: Some(reference.to_owned()),
        }])
    }

    /// The provider refused the creation: nothing exists to end.
    pub fn create_rejected(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        let live = self.awaiting(delivery, EffectKind::Create)?;
        // Nothing was created, so nothing is closed (the public receipt's
        // `closed` reports a provider session that was ended).
        live.problem = Some(Problem::Rejected);
        let mut out = vec![Intent::SettleEffect {
            delivery: delivery.to_owned(),
            effect: EffectRef::new(delivery, EffectKind::Create),
            confirmed: false,
            provider_ref: None,
        }];
        out.extend(self.finish(delivery));
        Ok(out)
    }

    /// The creation's answer was lost or timed out: never resubmitted.
    pub fn create_unknown(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        let live = self.awaiting(delivery, EffectKind::Create)?;
        live.problem = Some(Problem::Unknown);
        Ok(self.finish(delivery))
    }

    /// The exact context was acknowledged (the export, or the initialization
    /// carried by the creation).
    pub fn delivered(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        let settle = match (live.phase, live.request.timing) {
            (Phase::Awaiting(EffectKind::Export), Timing::AfterCreation) => {
                Some(EffectKind::Export)
            }
            (Phase::Created, Timing::Initialization) => None,
            _ => return Err(Refusal::OutOfOrder),
        };
        // A fenced or cancelled session still records the answer: it is
        // what the provider holds.
        live.delivered = true;
        live.lifecycle.delivery_confirmed = true;
        live.phase = Phase::Live;
        Ok(settle
            .map(|kind| Intent::SettleEffect {
                delivery: delivery.to_owned(),
                effect: EffectRef::new(delivery, kind),
                confirmed: true,
                provider_ref: None,
            })
            .into_iter()
            .collect())
    }

    /// The context was not applied: the provider refused or truncated the
    /// export, ended first, or (`Unknown`) never answered. For initialization
    /// timing nothing separate was exported. The provider session must still
    /// be ended.
    pub fn not_delivered(
        &mut self,
        delivery: &str,
        problem: Problem,
    ) -> Result<Vec<Intent>, Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        let settle = match live.phase {
            Phase::Awaiting(EffectKind::Export) => Some(EffectKind::Export),
            Phase::Created => None,
            _ => return Err(Refusal::OutOfOrder),
        };
        live.problem = Some(problem);
        live.phase = Phase::Created;
        Ok(match settle {
            Some(kind) if problem != Problem::Unknown => vec![Intent::SettleEffect {
                delivery: delivery.to_owned(),
                effect: EffectRef::new(delivery, kind),
                confirmed: false,
                provider_ref: None,
            }],
            // An unanswered export stays Submitting.
            _ => Vec::new(),
        })
    }

    /// The provider session ended (by our end, or on its own while live).
    pub fn closed(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        let settle = match live.phase {
            Phase::Awaiting(EffectKind::End) => true,
            Phase::Live | Phase::Created => false,
            _ => return Err(Refusal::OutOfOrder),
        };
        live.lifecycle.closed = true;
        let mut out = Vec::new();
        if settle {
            out.push(Intent::SettleEffect {
                delivery: delivery.to_owned(),
                effect: EffectRef::new(delivery, EffectKind::End),
                confirmed: true,
                provider_ref: None,
            });
        }
        out.extend(self.finish(delivery));
        Ok(out)
    }

    /// The end's answer was lost: cleanup is uncertain, never resent.
    pub fn end_unknown(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        let live = self.awaiting(delivery, EffectKind::End)?;
        live.lifecycle.cleanup_uncertain = true;
        Ok(self.finish(delivery))
    }

    /// A cancel is recorded; before any effect it finishes the operation.
    pub fn cancel(&mut self, delivery: &str) -> Result<(CancelAck, Vec<Intent>), Refusal> {
        let live = self.live.get_mut(delivery).ok_or(Refusal::Unknown)?;
        if live.phase == Phase::Finished {
            return Ok((CancelAck::Pending, Vec::new()));
        }
        live.cancel_requested = true;
        let intents = if live.phase == Phase::Ready {
            self.finish(delivery)
        } else {
            Vec::new()
        };
        Ok((CancelAck::Pending, intents))
    }

    /// Apply a revocation through the binding index. Returns the sessions it
    /// stopped; the host ends each one's provider session.
    pub fn revoke(&mut self, subject: Subject, refuse_until: u64, now: u64) -> Vec<String> {
        let fences = self.bindings.revoke(subject, refuse_until, now).fences;
        self.fence(fences)
    }

    fn fence(&mut self, fences: Vec<Fence<String>>) -> Vec<String> {
        let mut stopped = Vec::new();
        for fence in fences {
            if let Some(live) = self.live.get_mut(&fence.holder) {
                if !live.fenced && live.phase != Phase::Finished {
                    live.fenced = true;
                    stopped.push(fence.holder);
                }
            }
        }
        stopped
    }

    /// Fire due deadlines: binding leases fence; a session deadline before any
    /// effect expires the operation, during an effect it is that effect's
    /// unknown outcome (reported in `timed_out` for the host to stop its IO).
    pub fn expire(&mut self, now: u64) -> Expired {
        let (fences, _) = self.bindings.expire(now);
        let mut done = Expired {
            stopped: self.fence(fences),
            ..Expired::default()
        };
        while let Some((at, delivery)) = self.deadlines.iter().next().cloned() {
            if at > now {
                break;
            }
            self.deadlines.remove(&(at, delivery.clone()));
            let Some(live) = self.live.get_mut(&delivery) else {
                continue;
            };
            match live.phase {
                Phase::Accepting | Phase::Ready => {
                    let key = live.request.key.clone();
                    live.phase = Phase::Finished;
                    live.receipt = Some(live.receipt());
                    self.bindings.release(&delivery);
                    done.intents.push(Intent::Expire {
                        operation: key,
                        delivery: delivery.clone(),
                    });
                }
                Phase::Committing(_) | Phase::Awaiting(_) => done.timed_out.push(delivery),
                _ => {}
            }
        }
        done
    }

    /// Admit a context update (C2) of a live instance.
    pub fn admit_update(
        &mut self,
        instance: &str,
        key: Key,
        delivery: String,
    ) -> Result<Admit, Refusal> {
        let live = self.live.get_mut(instance).ok_or(Refusal::Unknown)?;
        if let Some(ordinal) = live.update_keys.get(&key) {
            return Ok(Admit::Live {
                delivery: live.updates[ordinal].delivery.clone(),
            });
        }
        if key.owner != live.request.key.owner || key == live.request.key {
            return Err(Refusal::Conflict);
        }
        if live.phase != Phase::Live || live.fenced || live.cancel_requested || live.busy_update() {
            return Err(Refusal::OutOfOrder);
        }
        if live.updates.len() >= MAX_UPDATES {
            return Err(Refusal::Capacity);
        }
        if self.live.contains_key(&delivery) || self.updates.contains_key(&delivery) {
            return Err(Refusal::Conflict);
        }
        let live = self.live.get_mut(instance).ok_or(Refusal::Unknown)?;
        let ordinal = live.updates.len() as u16 + 1;
        let intent = Intent::Accept {
            delivery: delivery.clone(),
            key: key.clone(),
            command: UPDATE_COMMAND,
            canonical: format!("{UPDATE_COMMAND}\n{}\n{instance}", key.operation),
            destination: live.request.destination.clone(),
            expires_at: None,
        };
        live.update_keys.insert(key.clone(), ordinal);
        live.updates.insert(
            ordinal,
            Update {
                key,
                delivery: delivery.clone(),
                ordinal,
                phase: Phase::Accepting,
                receipt: None,
            },
        );
        self.updates
            .insert(delivery, (instance.to_owned(), ordinal));
        Ok(Admit::New(vec![intent]))
    }

    fn update_entry(
        &mut self,
        delivery: &str,
        ordinal: u16,
    ) -> Result<(&str, &mut Update), Refusal> {
        let (instance, n) = self.updates.get(delivery).ok_or(Refusal::Unknown)?;
        if *n != ordinal {
            return Err(Refusal::OutOfOrder);
        }
        let live = self.live.get_mut(instance).ok_or(Refusal::Unknown)?;
        let update = live.updates.get_mut(&ordinal).ok_or(Refusal::Unknown)?;
        Ok((instance.as_str(), update))
    }

    /// The update's accept committed: ask for its export effect.
    pub fn update_accepted(&mut self, delivery: &str) -> Result<Vec<Intent>, Refusal> {
        let (instance, ordinal) = self
            .updates
            .get(delivery)
            .cloned()
            .ok_or(Refusal::Unknown)?;
        let live = self.live.get_mut(&instance).ok_or(Refusal::Unknown)?;
        let fenced = live.fenced || live.phase != Phase::Live;
        let update = live.updates.get_mut(&ordinal).ok_or(Refusal::Unknown)?;
        if update.phase != Phase::Accepting {
            return Err(Refusal::OutOfOrder);
        }
        if fenced {
            return Ok(self.finish_update(delivery, None));
        }
        let kind = EffectKind::Update(ordinal);
        update.phase = Phase::Committing(kind);
        Ok(vec![Intent::BeginEffect {
            delivery: delivery.to_owned(),
            operation: update.key.clone(),
            kind,
            effect: EffectRef::new(&instance, kind),
        }])
    }

    /// The update export's answer: `Ok` applied; a refused or truncated
    /// export failed; `Incomplete` (the provider ended first) or `Unknown`
    /// (no answer, stays Submitting, never resent) leave it uncertain.
    pub fn update_answered(
        &mut self,
        delivery: &str,
        answer: Result<(), Problem>,
    ) -> Result<Vec<Intent>, Refusal> {
        let (instance, ordinal) = self
            .updates
            .get(delivery)
            .cloned()
            .ok_or(Refusal::Unknown)?;
        let kind = EffectKind::Update(ordinal);
        {
            let (_, update) = self.update_entry(delivery, ordinal)?;
            if update.phase != Phase::Awaiting(kind) {
                return Err(Refusal::OutOfOrder);
            }
        }
        let mut out = Vec::new();
        if answer != Err(Problem::Unknown) {
            out.push(Intent::SettleEffect {
                delivery: delivery.to_owned(),
                effect: EffectRef::new(&instance, kind),
                confirmed: answer.is_ok(),
                provider_ref: None,
            });
        }
        out.extend(self.finish_update(delivery, Some(answer)));
        Ok(out)
    }

    fn finish_update(
        &mut self,
        delivery: &str,
        answer: Option<Result<(), Problem>>,
    ) -> Vec<Intent> {
        let Some((instance, ordinal)) = self.updates.get(delivery).cloned() else {
            return Vec::new();
        };
        let Some(live) = self.live.get_mut(&instance) else {
            return Vec::new();
        };
        let reference = live.provider_ref.clone();
        let destination = live.request.destination.clone();
        let base = live.lifecycle;
        let Some(update) = live.updates.get_mut(&ordinal) else {
            return Vec::new();
        };
        let (state, problem, export_admitted) = match answer {
            None => (ReceiptState::Failed, Some(Problem::Rejected), false),
            Some(Ok(())) => (ReceiptState::Delivered, None, true),
            Some(Err(p @ (Problem::Unknown | Problem::Incomplete))) => {
                (ReceiptState::Uncertain, Some(p), true)
            }
            Some(Err(p)) => (ReceiptState::Failed, Some(p), true),
        };
        let receipt = Receipt {
            delivery: delivery.to_owned(),
            state,
            problem,
            provider_ref: reference,
            phase: ReceiptPhase::Update,
            parent: Some(instance.clone()),
            destination,
            lifecycle: Lifecycle {
                creation_admitted: false,
                creation_confirmed: base.creation_confirmed,
                export_admitted,
                delivery_confirmed: state == ReceiptState::Delivered,
                cleanup_admitted: base.cleanup_admitted,
                cleanup_uncertain: base.cleanup_uncertain,
                closed: base.closed,
            },
        };
        update.phase = Phase::Finished;
        update.receipt = Some(receipt.clone());
        vec![Intent::Finish {
            operation: update.key.clone(),
            receipt,
        }]
    }

    fn finish(&mut self, delivery: &str) -> Vec<Intent> {
        let Some(live) = self.live.get_mut(delivery) else {
            return Vec::new();
        };
        if live.phase == Phase::Finished {
            return Vec::new();
        }
        live.phase = Phase::Finished;
        let receipt = live.receipt();
        live.receipt = Some(receipt.clone());
        let key = live.request.key.clone();
        let at = live.request.expires_at;
        self.deadlines.remove(&(at, delivery.to_owned()));
        self.bindings.release(&delivery.to_owned());
        vec![Intent::Finish {
            operation: key,
            receipt,
        }]
    }

    /// Drop a finished (or abandoned) session and its updates.
    pub fn remove(&mut self, delivery: &str) {
        if let Some(live) = self.live.remove(delivery) {
            self.by_key.remove(&live.request.key);
            self.deadlines
                .remove(&(live.request.expires_at, delivery.to_owned()));
            self.bindings.release(&delivery.to_owned());
            for update in live.updates.values() {
                self.updates.remove(&update.delivery);
            }
        }
    }
}

/// What [`Assistants::expire`] decided.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Expired {
    /// Sessions whose binding lease passed: stop and end them.
    pub stopped: Vec<String>,
    /// Sessions whose deadline passed with an effect in flight.
    pub timed_out: Vec<String>,
    pub intents: Vec<Intent>,
}
