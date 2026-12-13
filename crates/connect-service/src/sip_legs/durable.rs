//! Telephone results in `connect-durable` (schema v3), boundary ruling (b):
//! a switched telephone command is accepted, recorded and finished there,
//! never in `connect-store`.
//!
//! Two narrow traits face the runtime path: [`TelephoneOperations`] (the
//! leg's own operation: accept before placement, finish once) and
//! [`CallRecords`](super::CallRecords) (the leg's effect and call records).
//! [`DurableTelephone`] binds both to one [`Durable`]; the unit tests use
//! [`memory::MemoryTelephone`].
//!
//! What this binding holds in memory is the live legs' write handles only:
//! the [`Accepted`] token (connect-durable's proof of the open attempt), the
//! effect key and the answered call, each dropped when its leg is done. No
//! row content is kept and nothing is read back on the write path. Keys
//! come from runtime key blocks ([`KeyAllocator`]): until the conversation
//! owner assigns conversation and session keys (boundary entry 3), each leg
//! takes its own from the blocks (transition, boundary entry 10).
use super::CallRecords;
use crate::session_runtime::DurableOutcome;
use connect_durable::{
    Accept, AcceptIntent, Accepted, AnsweredCall, CallAnswered, Command, ConversationKey, Durable,
    EffectIntent, EffectKey, EndReason, Error as DurableError, FailureCode, KeyAllocator, KeyKind,
    OperationLink, Outcome, PrincipalKey, Provider, SessionKey as DurableSession, TenantKey, Tx,
};
use connect_session_runtime::telephony::{
    CallId, Direction, EffectId, EndCause, Record, Settlement,
};
use connect_session_runtime::{OriginalId, SessionKey};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// What accepting a leg's telephone operation needs. The owner is the
/// target member's identity (the old path's operation owner).
#[derive(Clone, Debug)]
pub(crate) struct TelephoneIntent {
    pub(crate) original: OriginalId,
    pub(crate) tenant_id: String,
    pub(crate) owner_id: String,
    pub(crate) operation_id: Vec<u8>,
    pub(crate) digest: [u8; 32],
    /// Milliseconds since the Unix epoch.
    pub(crate) expires_at: Option<i64>,
}

/// How accepting went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TelephoneAccept {
    /// A new attempt is open: place the leg.
    New,
    /// The operation already finished: place nothing.
    Replay,
}

/// How a leg's operation finishes: once, when the leg is connected or ends
/// before that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LegOutcome {
    Connected,
    Ended(EndCause),
}

#[async_trait::async_trait]
pub(crate) trait TelephoneOperations: Send + Sync + 'static {
    /// Accept the leg's own operation before it is placed.
    async fn accept(
        &self,
        intent: TelephoneIntent,
    ) -> Result<TelephoneAccept, connect_protocol::Error>;
    /// Finish the operation once. A second finish changes nothing.
    async fn finish(&self, original: &OriginalId, outcome: LegOutcome) -> DurableOutcome;
}

pub(crate) fn failure(cause: EndCause) -> FailureCode {
    match cause {
        EndCause::Revoked => FailureCode::Forbidden,
        EndCause::Rejected(_) => FailureCode::Refused,
        EndCause::NoAnswer => FailureCode::Timeout,
        EndCause::Refused | EndCause::Unknown => FailureCode::Unavailable,
        EndCause::Local | EndCause::Replaced | EndCause::Shutdown => FailureCode::Conflict,
        EndCause::Remote => FailureCode::ProviderFailed,
    }
}

pub(crate) fn end_reason(cause: EndCause) -> EndReason {
    match cause {
        EndCause::Local => EndReason::Hangup,
        EndCause::Remote => EndReason::RemoteHangup,
        EndCause::Replaced => EndReason::Transferred,
        EndCause::Rejected(486 | 600) => EndReason::Busy,
        EndCause::Rejected(487) => EndReason::Cancelled,
        EndCause::NoAnswer => EndReason::NoAnswer,
        EndCause::Shutdown | EndCause::Revoked => EndReason::Cancelled,
        EndCause::Rejected(_) | EndCause::Refused | EndCause::Unknown => EndReason::Failure,
    }
}

fn outcome_of(result: connect_durable::Result<()>) -> DurableOutcome {
    match result {
        Ok(()) => DurableOutcome::Committed,
        Err(DurableError::Storage | DurableError::Closed | DurableError::Busy) => {
            DurableOutcome::Unknown
        }
        Err(_) => DurableOutcome::Refused,
    }
}

/// One live leg's write handles.
struct Leg {
    tenant: TenantKey,
    conversation: ConversationKey,
    session: DurableSession,
    link: OperationLink,
    accepted: Option<Accepted>,
    effect: Option<EffectKey>,
    call: Option<AnsweredCall>,
    /// The answered call's end is recorded.
    ended: bool,
}

#[derive(Default)]
struct Live {
    legs: HashMap<OriginalId, Leg>,
    effects: HashMap<EffectId, OriginalId>,
    calls: HashMap<CallId, OriginalId>,
}

impl Live {
    fn by_call(&mut self, call: &CallId) -> Option<&mut Leg> {
        let original = self.calls.get(call)?.clone();
        self.legs.get_mut(&original)
    }

    fn drop_leg(&mut self, original: &OriginalId) {
        self.legs.remove(original);
        self.effects.retain(|_, o| o != original);
        self.calls.retain(|_, o| o != original);
    }
}

struct Allocators {
    conversation: KeyAllocator,
    session: KeyAllocator,
    call: KeyAllocator,
}

fn take(tx: &mut Tx<'_>, allocator: &mut KeyAllocator) -> connect_durable::Result<i64> {
    if let Some(key) = allocator.take() {
        return Ok(key);
    }
    let block = tx.reserve_block(allocator.kind())?;
    allocator.fill(block)?;
    allocator.take().ok_or(DurableError::Storage)
}

/// Process-wide durable cost of telephone writes (data statements, VM
/// steps), for per-call measurements in tests.
#[cfg(feature = "test-support")]
static TEST_COST: (std::sync::atomic::AtomicU64, std::sync::atomic::AtomicU64) = (
    std::sync::atomic::AtomicU64::new(0),
    std::sync::atomic::AtomicU64::new(0),
);

/// Durable telephone writes so far: (data statements, VM steps).
#[cfg(feature = "test-support")]
pub fn telephone_durable_cost_for_test() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (TEST_COST.0.load(Relaxed), TEST_COST.1.load(Relaxed))
}

/// The v3 binding of both traits.
pub(crate) struct DurableTelephone {
    durable: Arc<Durable>,
    live: Mutex<Live>,
    keys: Arc<Mutex<Allocators>>,
    /// Statements of the last write, for measurements.
    statements: std::sync::atomic::AtomicU64,
}

impl DurableTelephone {
    pub(crate) fn new(durable: Arc<Durable>) -> Arc<Self> {
        Arc::new(Self {
            durable,
            live: Mutex::new(Live::default()),
            keys: Arc::new(Mutex::new(Allocators {
                conversation: KeyAllocator::new(KeyKind::Conversation),
                session: KeyAllocator::new(KeyKind::Session),
                call: KeyAllocator::new(KeyKind::Call),
            })),
            statements: std::sync::atomic::AtomicU64::new(0),
        })
    }

    fn live(&self) -> std::sync::MutexGuard<'_, Live> {
        self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Data statements written by this binding since it started.
    pub(crate) fn statements(&self) -> u64 {
        self.statements.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn count(&self, cost: connect_durable::Cost) {
        self.statements
            .fetch_add(cost.data_statements(), std::sync::atomic::Ordering::Relaxed);
        #[cfg(feature = "test-support")]
        {
            use std::sync::atomic::Ordering::Relaxed;
            TEST_COST.0.fetch_add(cost.data_statements(), Relaxed);
            TEST_COST.1.fetch_add(cost.vm_steps, Relaxed);
        }
    }

    /// Run one write job from the ordered store worker's blocking thread.
    fn blocking<R, F>(&self, body: F) -> connect_durable::Result<R>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> connect_durable::Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let durable = self.durable.clone();
        let done = tokio::runtime::Handle::current().block_on(durable.write(body))?;
        self.count(done.cost);
        Ok(done.value)
    }

    fn begin(&self, original: &OriginalId, effect: &EffectId, call: &CallId) -> DurableOutcome {
        let Some(mut accepted) = self
            .live()
            .legs
            .get_mut(original)
            .and_then(|leg| leg.accepted.take())
        else {
            // Finished or never accepted here: nothing may be sent.
            return DurableOutcome::Refused;
        };
        let provider_ref = call.as_str().to_owned();
        let result = self.blocking(move |tx| {
            let key = tx.begin_effect(
                &mut accepted,
                EffectIntent {
                    provider: Provider::SipInitial,
                    provider_ref: Some(&provider_ref),
                },
            );
            Ok((key, accepted))
        });
        match result {
            Ok((key, accepted)) => {
                let mut live = self.live();
                let Some(leg) = live.legs.get_mut(original) else {
                    return DurableOutcome::Refused;
                };
                leg.accepted = Some(accepted);
                match key {
                    Ok(key) => {
                        leg.effect = Some(key);
                        live.effects.insert(effect.clone(), original.clone());
                        live.calls.insert(call.clone(), original.clone());
                        DurableOutcome::Committed
                    }
                    Err(error) => outcome_of(Err(error)),
                }
            }
            // The token went with the job: the attempt can no longer be
            // finished from here; restart recovery closes it.
            Err(error) => outcome_of(Err(error)),
        }
    }

    fn settle(&self, effect: &EffectId, settlement: Settlement, call: &CallId) -> DurableOutcome {
        let key = {
            let live = self.live();
            live.effects
                .get(effect)
                .and_then(|o| live.legs.get(o))
                .and_then(|leg| leg.effect)
        };
        let Some(key) = key else {
            return DurableOutcome::Refused;
        };
        let settlement = match settlement {
            Settlement::Confirmed => connect_durable::Settlement::Confirmed,
            Settlement::Failed => connect_durable::Settlement::Failed,
        };
        let provider_ref = call.as_str().to_owned();
        outcome_of(self.blocking(move |tx| {
            tx.settle_effect(key, settlement, Some(&provider_ref))
                .map(|_| ())
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn answered(
        &self,
        call_id: &CallId,
        direction: Direction,
        from_uri: &str,
        to_uri: &str,
        answered_at: i64,
    ) -> DurableOutcome {
        let leg = {
            let mut live = self.live();
            live.by_call(call_id)
                .map(|leg| (leg.tenant, leg.conversation, leg.session, leg.link.clone()))
        };
        let Some((tenant, conversation, session, link)) = leg else {
            return DurableOutcome::Refused;
        };
        let keys = self.keys.clone();
        let (call, from, to) = (
            call_id.as_str().to_owned(),
            from_uri.to_owned(),
            to_uri.to_owned(),
        );
        let direction = match direction {
            Direction::Inbound => connect_durable::Direction::Inbound,
            Direction::Outbound => connect_durable::Direction::Outbound,
        };
        let result = self.blocking(move |tx| {
            let mut keys = keys.lock().unwrap_or_else(|e| e.into_inner());
            let key = take(tx, &mut keys.call)?;
            tx.call_answered(CallAnswered {
                call: connect_durable::CallKey::new(key),
                call_id: &call,
                tenant,
                conversation,
                session: Some(session),
                operation: Some(&link),
                parent: None,
                direction,
                from_uri: &from,
                to_uri: &to,
                answered_at,
            })
        });
        match result {
            Ok(answered) => {
                if let Some(leg) = self.live().by_call(call_id) {
                    leg.call = Some(answered);
                }
                DurableOutcome::Committed
            }
            Err(error) => {
                self.reset_keys();
                outcome_of(Err(error))
            }
        }
    }

    fn ended(&self, call_id: &CallId, ended_at: i64, cause: EndCause) -> DurableOutcome {
        let answered = self.live().by_call(call_id).and_then(|leg| leg.call);
        let Some(answered) = answered else {
            return DurableOutcome::Refused;
        };
        let reason = end_reason(cause);
        let outcome =
            outcome_of(self.blocking(move |tx| tx.call_ended(answered, ended_at, reason)));
        if outcome == DurableOutcome::Committed {
            let mut live = self.live();
            let original = live.calls.get(call_id).cloned();
            if let (Some(original), Some(leg)) = (original, live.by_call(call_id)) {
                leg.ended = true;
                if leg.accepted.is_none() {
                    live.drop_leg(&original);
                }
            }
        }
        outcome
    }

    /// A rolled-back job may have filled an allocator from a block that was
    /// never reserved: start the next key from a fresh block.
    fn reset_keys(&self) {
        let mut keys = self.keys.lock().unwrap_or_else(|e| e.into_inner());
        keys.conversation = KeyAllocator::new(KeyKind::Conversation);
        keys.session = KeyAllocator::new(KeyKind::Session);
        keys.call = KeyAllocator::new(KeyKind::Call);
    }
}

impl CallRecords for DurableTelephone {
    fn write(&self, _session: &SessionKey, record: &Record) -> DurableOutcome {
        match record {
            Record::EffectBegun {
                original,
                effect,
                idempotency_key,
                ..
            } => self.begin(original, effect, idempotency_key),
            Record::EffectSettled {
                effect,
                settlement,
                provider_ref,
            } => self.settle(effect, *settlement, provider_ref),
            Record::CallAnswered {
                call_id,
                direction,
                from_uri,
                to_uri,
                answered_at,
                ..
            } => self.answered(call_id, *direction, from_uri, to_uri, *answered_at),
            Record::CallEnded {
                call_id,
                ended_at,
                reason,
            } => self.ended(call_id, *ended_at, *reason),
        }
    }
}

#[async_trait::async_trait]
impl TelephoneOperations for DurableTelephone {
    async fn accept(
        &self,
        intent: TelephoneIntent,
    ) -> Result<TelephoneAccept, connect_protocol::Error> {
        let keys = self.keys.clone();
        let TelephoneIntent {
            original,
            tenant_id,
            owner_id,
            operation_id,
            digest,
            expires_at,
        } = intent;
        let done = self
            .durable
            .write(move |tx| {
                // Provisioning facts: written once, read by key here (off
                // the media path) until the credential binding carries them.
                let tenant = match tx.reads().tenant_by_id(&tenant_id)? {
                    Some(tenant) => tenant,
                    None => tx.provision_tenant(&tenant_id)?,
                };
                let owner: PrincipalKey = match tx.reads().principal_by_id(tenant, &owner_id)? {
                    Some(owner) => owner,
                    None => tx.provision_principal(tenant, &owner_id)?,
                };
                let mut keys = keys.lock().unwrap_or_else(|e| e.into_inner());
                let conversation = ConversationKey::new(take(tx, &mut keys.conversation)?);
                let session = DurableSession::new(take(tx, &mut keys.session)?);
                let accept = tx.accept(AcceptIntent {
                    owner,
                    operation_id: &operation_id,
                    command: Command::TelephoneOffer,
                    digest: &digest,
                    session: Some(session),
                    // TelephoneOffer is an Operation-kind command: its
                    // reservation is the runtime CapacityLedger's.
                    terminal_reserve: None,
                    expires_at,
                })?;
                Ok((accept, tenant, conversation, session))
            })
            .await;
        let done = match done {
            Ok(done) => done,
            Err(error) => {
                self.reset_keys();
                return Err(match error {
                    DurableError::Conflict(_) => {
                        connect_protocol::Error::new("conflict", "Telephone operation conflicts")
                    }
                    DurableError::Invalid(_) => connect_protocol::Error::forbidden(),
                    _ => connect_protocol::Error::storage(),
                });
            }
        };
        self.count(done.cost);
        let (accept, tenant, conversation, session) = done.value;
        match accept {
            Accept::Replay(_) => Ok(TelephoneAccept::Replay),
            Accept::New(accepted) => {
                let link = accepted.link();
                self.live().legs.insert(
                    original,
                    Leg {
                        tenant,
                        conversation,
                        session,
                        link,
                        accepted: Some(accepted),
                        effect: None,
                        call: None,
                        ended: false,
                    },
                );
                Ok(TelephoneAccept::New)
            }
        }
    }

    async fn finish(&self, original: &OriginalId, outcome: LegOutcome) -> DurableOutcome {
        let accepted = {
            let mut live = self.live();
            let Some(leg) = live.legs.get_mut(original) else {
                return DurableOutcome::Refused;
            };
            leg.accepted.take()
        };
        let Some(accepted) = accepted else {
            return DurableOutcome::Refused;
        };
        let result = self
            .durable
            .write(move |tx| {
                match outcome {
                    LegOutcome::Connected => tx.finish(accepted, Outcome::Succeeded(None)),
                    LegOutcome::Ended(cause) => tx.finish(
                        accepted,
                        Outcome::Failed {
                            code: failure(cause),
                            payload: None,
                        },
                    ),
                }
                .map(|_| ())
            })
            .await;
        let result = result.map(|done| self.count(done.cost));
        // The handles go once nothing more is written for the leg: it ended
        // never answered, or its call end is already recorded. A connected
        // leg keeps them: its answer and end may still be queued behind this
        // finish (the call end then drops them).
        let mut live = self.live();
        if !matches!(outcome, LegOutcome::Connected)
            && live
                .legs
                .get(original)
                .is_some_and(|leg| leg.call.is_none() || leg.ended)
        {
            live.drop_leg(original);
        }
        drop(live);
        outcome_of(result)
    }
}

/// In-memory fakes for unit tests: the same contract, no SQL.
#[cfg(test)]
pub(crate) mod memory {
    use super::*;

    #[derive(Default)]
    pub(crate) struct MemoryTelephone {
        pub(crate) operations: Mutex<HashMap<OriginalId, Option<LegOutcome>>>,
        pub(crate) records: Mutex<Vec<Record>>,
    }

    impl CallRecords for MemoryTelephone {
        fn write(&self, _session: &SessionKey, record: &Record) -> DurableOutcome {
            if let Record::EffectBegun { original, .. } = record {
                let operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
                if !matches!(operations.get(original), Some(None)) {
                    return DurableOutcome::Refused;
                }
            }
            self.records
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(record.clone());
            DurableOutcome::Committed
        }
    }

    #[async_trait::async_trait]
    impl TelephoneOperations for MemoryTelephone {
        async fn accept(
            &self,
            intent: TelephoneIntent,
        ) -> Result<TelephoneAccept, connect_protocol::Error> {
            let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
            match operations.get(&intent.original) {
                Some(Some(_)) => Ok(TelephoneAccept::Replay),
                _ => {
                    operations.insert(intent.original, None);
                    Ok(TelephoneAccept::New)
                }
            }
        }

        async fn finish(&self, original: &OriginalId, outcome: LegOutcome) -> DurableOutcome {
            let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
            match operations.get_mut(original) {
                Some(slot @ None) => {
                    *slot = Some(outcome);
                    DurableOutcome::Committed
                }
                _ => DurableOutcome::Refused,
            }
        }
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod tests;
