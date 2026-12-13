//! Host of the runtime's live assistant state (C1, C2) in the service.
//!
//! One installation-wide [`AssistantHost`] owns the runtime's
//! [`Assistants`] (live phases, binding index) and forwards every intent a
//! turn returns to the durable port in order. The provider adapter in
//! connect-server drives it: it asks for an effect, sends only after
//! [`AssistantHost::begin`] returned, and reports each answer. The Store is
//! read for the context selection and written once for the receipt's listing
//! row (boundary exception in `receipt.rs`); nothing else here touches it.
//!
//! Revocation: until the credential family moves, a credential change
//! reaches the host as the Store's `PeerAuthority` commit hint. On each hint
//! the host revalidates the credentials its live sessions are bound to (one
//! read per distinct credential, only when such a hint arrived) and turns a
//! revoked one into a binding-index revocation, which fences exactly the
//! sessions bound to it. Nothing is read on a timer.
use super::assistant_durable::{self as port, Accepted, AssistantDurable, Operation, Stored};
use connect_durable::OperationState;
use connect_protocol::{
    ContextDelivery, ContextDeliveryDestination, ContextDeliveryLifecycle, ContextDeliveryPhase,
    ContextDeliveryProblem, ContextDeliveryPurpose, Error, Result,
};
use connect_session_runtime::assistant::{
    Admit, Assistants, Destination, EffectKind, Intent, Key, Lifecycle, Problem, Receipt,
    ReceiptPhase, ReceiptState, Request, Timing,
};
use connect_session_runtime::binding::{
    Binding, CredentialId, DeviceId, IdentityId, KeyId, PreparationId, ResourceId, Resources,
    Subject, SubjectKind,
};
use connect_session_runtime::TenantId;
use connect_store::{
    AssistantObservationOrigin, AssistantReceiptIndex, StoreChange, StoreChangeSignal,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// How long a start may take before its first effect.
const START_BUDGET_MS: u64 = 30_000;

/// A started (or replayed) assistant request.
pub enum Started {
    /// New in this process: run its provider IO.
    New(Box<Session>),
    /// Stored or live elsewhere in this process: no provider IO.
    Replay { delivery: String },
}

/// Plain values the provider adapter needs. No authority interval is held.
pub struct Session {
    pub delivery: String,
    pub context_json: String,
    pub endpoint: serde_json::Value,
    pub timing: Timing,
    pub credential: String,
    pub endpoint_id: String,
    pub connection_id: String,
    pub generation: u64,
    /// Cancelled when the binding index fences this session.
    pub fenced: CancellationToken,
    /// What this session's observation source binds to.
    pub observation: Arc<AssistantObservationOrigin>,
}
impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AssistantSession(redacted)")
    }
}

struct Signal(watch::Sender<u64>);
impl StoreChangeSignal for Signal {
    fn changed(&self, change: &StoreChange) {
        if matches!(change, StoreChange::PeerAuthority) {
            self.0.send_modify(|n| *n = n.wrapping_add(1));
        }
    }
}

pub struct AssistantHost {
    durable: Arc<dyn AssistantDurable>,
    store: Arc<connect_store::Store>,
    state: Mutex<Assistants>,
    /// Durable handles of open operations, by delivery.
    operations: Mutex<HashMap<String, Operation>>,
    fences: Mutex<HashMap<String, CancellationToken>>,
    _signal: Option<Arc<dyn StoreChangeSignal>>,
    rearm: tokio::sync::Notify,
    stop: CancellationToken,
}

fn now_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

fn invalid() -> Error {
    Error::storage()
}

fn tenant() -> TenantId {
    TenantId::new(port::TENANT).unwrap_or_else(|_| unreachable!("constant tenant"))
}

impl AssistantHost {
    pub(crate) fn new(
        durable: Arc<dyn AssistantDurable>,
        store: Arc<connect_store::Store>,
    ) -> Arc<Self> {
        let (tx, rx) = watch::channel(0u64);
        let signal: Arc<dyn StoreChangeSignal> = Arc::new(Signal(tx));
        let registered = store.register_store_changes(&signal).is_ok();
        let host = Arc::new(Self {
            durable,
            store,
            state: Mutex::new(Assistants::new()),
            operations: Mutex::new(HashMap::new()),
            fences: Mutex::new(HashMap::new()),
            _signal: registered.then_some(signal),
            rearm: tokio::sync::Notify::new(),
            stop: CancellationToken::new(),
        });
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            if registered {
                runtime.spawn(revocations(Arc::downgrade(&host), rx, host.stop.clone()));
            }
            runtime.spawn(deadlines(Arc::downgrade(&host), host.stop.clone()));
        }
        host
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, Assistants>> {
        self.state.lock().map_err(|_| invalid())
    }

    /// Accept one logical assistant session. `index` is the receipt row the
    /// Store recorded (or found) for it from the dropped context read.
    pub async fn start(
        &self,
        operation_id: &str,
        index: AssistantReceiptIndex,
        timing: Timing,
    ) -> Result<Started> {
        let now = now_ms();
        let source_until = u64::try_from(index.expires_at)
            .unwrap_or(0)
            .saturating_mul(1000);
        let request = Request {
            key: Key {
                tenant: port::TENANT.into(),
                owner: index.owner.clone(),
                operation: operation_id.into(),
            },
            credential: index.credential.clone(),
            endpoint: index.endpoint_id.clone(),
            destination: Destination {
                conversation: index.conversation_id.clone(),
                session: index.session_id.clone(),
                connection: index.connection_id.clone(),
                generation: index.generation,
            },
            timing,
            expires_at: now.saturating_add(START_BUDGET_MS).min(source_until),
        };
        let id = |v: &str| v.to_owned();
        let binding = Binding {
            tenant: tenant(),
            identity: IdentityId::new(id(&index.owner)).map_err(|_| invalid())?,
            // A bearer credential has no peer key or device: those subjects
            // are the credential itself.
            credential: CredentialId::new(id(&index.credential)).map_err(|_| invalid())?,
            key: KeyId::new(id(&index.credential)).map_err(|_| invalid())?,
            device: DeviceId::new(id(&index.credential)).map_err(|_| invalid())?,
            source_expires_at: source_until,
            resources: Resources::new([ResourceId::new(id(&index.owner)).map_err(|_| invalid())?])
                .map_err(|_| invalid())?,
            preparation: PreparationId::new(id(&index.delivery)).map_err(|_| invalid())?,
        };
        let admitted = self
            .state()?
            .admit(request.clone(), index.delivery.clone(), binding, now)
            .map_err(refusal)?;
        let intents = match admitted {
            Admit::Live { delivery } => return Ok(Started::Replay { delivery }),
            Admit::New(intents) => intents,
        };
        self.rearm.notify_one();
        let Some(Intent::Accept {
            key,
            command,
            canonical,
            destination,
            expires_at,
            ..
        }) = intents.into_iter().next()
        else {
            return Err(invalid());
        };
        let accepted = self
            .durable
            .accept(&key, command, &canonical, &destination, expires_at)
            .await;
        match accepted {
            Ok(Accepted::New(operation)) => {
                self.state()?.accepted(&index.delivery).map_err(refusal)?;
                self.operations
                    .lock()
                    .map_err(|_| invalid())?
                    .insert(index.delivery.clone(), operation);
                let fenced = CancellationToken::new();
                self.fences
                    .lock()
                    .map_err(|_| invalid())?
                    .insert(index.delivery.clone(), fenced.clone());
                Ok(Started::New(Box::new(Session {
                    delivery: index.delivery,
                    context_json: index.context_json,
                    endpoint: index.endpoint,
                    timing,
                    credential: index.credential,
                    endpoint_id: index.endpoint_id,
                    connection_id: index.connection_id,
                    generation: index.generation,
                    fenced,
                    observation: index.observation,
                })))
            }
            Ok(Accepted::Replay(stored)) => {
                let _ = self.state()?.abandon(&index.delivery);
                Ok(Started::Replay {
                    delivery: stored.receipt.map(|r| r.delivery).unwrap_or(index.delivery),
                })
            }
            Err(error) => {
                let _ = self.state()?.abandon(&index.delivery);
                Err(error.protocol())
            }
        }
    }

    /// Commit `kind` as Submitting. Returns once the provider IO may be sent.
    pub async fn begin(&self, delivery: &str, kind: EffectKind) -> Result<()> {
        let intents = {
            let mut state = self.state()?;
            match kind {
                EffectKind::Create => state.begin_create(delivery),
                EffectKind::Export => state.begin_export(delivery),
                EffectKind::End => state.begin_end(delivery),
                EffectKind::Update(_) => return Err(invalid()),
            }
            .map_err(refusal)?
        };
        self.begin_intents(delivery, kind, intents).await
    }

    async fn begin_intents(
        &self,
        delivery: &str,
        kind: EffectKind,
        intents: Vec<Intent>,
    ) -> Result<()> {
        let Some(Intent::BeginEffect { effect, .. }) = intents.into_iter().next() else {
            return Err(invalid());
        };
        let operation = self.take(delivery)?;
        let (operation, begun) = self.durable.begin_effect(operation, &effect).await;
        self.put(delivery, operation)?;
        match begun {
            Ok(()) => {
                self.state()?.committed(delivery, kind).map_err(refusal)?;
                Ok(())
            }
            Err(error) => {
                let refused = self.state()?.begin_refused(delivery, kind);
                if let Ok(intents) = refused {
                    self.apply(delivery, intents).await?;
                }
                Err(error.protocol())
            }
        }
    }

    fn take(&self, delivery: &str) -> Result<Operation> {
        self.operations
            .lock()
            .map_err(|_| invalid())?
            .remove(delivery)
            .ok_or_else(invalid)
    }

    fn put(&self, delivery: &str, operation: Operation) -> Result<()> {
        self.operations
            .lock()
            .map_err(|_| invalid())?
            .insert(delivery.to_owned(), operation);
        Ok(())
    }

    /// Forward a turn's intents in order. A Finish consumes the handle.
    async fn apply(&self, delivery: &str, intents: Vec<Intent>) -> Result<()> {
        for intent in intents {
            match intent {
                Intent::SettleEffect {
                    delivery: owner,
                    effect,
                    confirmed,
                    provider_ref,
                } => {
                    let key = self
                        .operations
                        .lock()
                        .map_err(|_| invalid())?
                        .get(&owner)
                        .and_then(|operation| operation.effect(&effect))
                        .ok_or_else(invalid)?;
                    self.durable
                        .settle_effect(key, confirmed, provider_ref.as_deref())
                        .await
                        .map_err(port::PortError::protocol)?
                }
                Intent::Finish { receipt, .. } => {
                    let handle = receipt.delivery.clone();
                    let operation = self.take(&handle)?;
                    self.durable
                        .finish(operation, &receipt)
                        .await
                        .map_err(port::PortError::protocol)?;
                    if receipt.phase != ReceiptPhase::Update {
                        self.retire(&handle)?;
                    }
                }
                Intent::Expire { delivery, .. } => {
                    let operation = self.take(&delivery)?;
                    self.durable
                        .expire(operation)
                        .await
                        .map_err(port::PortError::protocol)?;
                    self.retire(&delivery)?;
                }
                Intent::Accept { .. } | Intent::BeginEffect { .. } => return Err(invalid()),
            }
        }
        let _ = delivery;
        Ok(())
    }

    fn retire(&self, delivery: &str) -> Result<()> {
        self.state()?.remove(delivery);
        self.fences.lock().map_err(|_| invalid())?.remove(delivery);
        Ok(())
    }

    async fn turn(
        &self,
        delivery: &str,
        f: impl FnOnce(
            &mut Assistants,
        )
            -> std::result::Result<Vec<Intent>, connect_session_runtime::assistant::Refusal>,
    ) -> Result<()> {
        let intents = f(&mut *self.state()?).map_err(refusal)?;
        self.apply(delivery, intents).await
    }

    pub async fn created(&self, delivery: &str, reference: &str) -> Result<()> {
        self.turn(delivery, |s| s.created(delivery, reference))
            .await
    }
    pub async fn create_rejected(&self, delivery: &str) -> Result<()> {
        self.turn(delivery, |s| s.create_rejected(delivery)).await
    }
    pub async fn create_unknown(&self, delivery: &str) -> Result<()> {
        self.turn(delivery, |s| s.create_unknown(delivery)).await
    }
    pub async fn delivered(&self, delivery: &str) -> Result<()> {
        self.turn(delivery, |s| s.delivered(delivery)).await
    }
    pub async fn not_delivered(&self, delivery: &str, problem: Problem) -> Result<()> {
        self.turn(delivery, |s| s.not_delivered(delivery, problem))
            .await
    }
    pub async fn closed(&self, delivery: &str) -> Result<()> {
        self.turn(delivery, |s| s.closed(delivery)).await
    }
    pub async fn end_unknown(&self, delivery: &str) -> Result<()> {
        self.turn(delivery, |s| s.end_unknown(delivery)).await
    }
    /// Acknowledged as pending only; the outcome is the committed finish.
    pub async fn cancel(&self, delivery: &str) -> Result<()> {
        let (_, intents) = self.state()?.cancel(delivery).map_err(refusal)?;
        self.apply(delivery, intents).await
    }
    /// Finish whatever the session reached, if it has not finished yet
    /// (an adapter exit with no provider session to end).
    pub async fn abandon_live(&self, delivery: &str) -> Result<()> {
        let phase = self.state()?.phase(delivery);
        match phase {
            Some(connect_session_runtime::assistant::Phase::Ready) => self.cancel(delivery).await,
            Some(connect_session_runtime::assistant::Phase::Created)
            | Some(connect_session_runtime::assistant::Phase::Live) => {
                // A provider session exists but could not be ended: cleanup
                // stays uncertain.
                self.begin(delivery, EffectKind::End).await?;
                self.end_unknown(delivery).await
            }
            _ => Ok(()),
        }
    }

    /// Admit a context update (C2) of a live instance; `index` is the
    /// update's own receipt row.
    /// The contexts a live instance's observations may draw on, or `None`
    /// once it is not delivered, live and unfenced (runtime `memory`).
    pub fn memory(&self, delivery: &str) -> Option<Vec<String>> {
        self.state.lock().ok()?.memory(delivery)
    }

    pub async fn start_update(
        &self,
        instance: &str,
        operation_id: &str,
        index: AssistantReceiptIndex,
    ) -> Result<Started> {
        let key = Key {
            tenant: port::TENANT.into(),
            owner: index.owner.clone(),
            operation: operation_id.into(),
        };
        let admitted = self
            .state()?
            .admit_update(instance, key, index.delivery.clone())
            .map_err(refusal)?;
        let intents = match admitted {
            Admit::Live { delivery } => return Ok(Started::Replay { delivery }),
            Admit::New(intents) => intents,
        };
        let Some(Intent::Accept {
            key,
            command,
            canonical,
            destination,
            expires_at,
            ..
        }) = intents.into_iter().next()
        else {
            return Err(invalid());
        };
        let delivery = index.delivery.clone();
        match self
            .durable
            .accept(&key, command, &canonical, &destination, expires_at)
            .await
            .map_err(port::PortError::protocol)?
        {
            Accepted::New(operation) => {
                self.put(&delivery, operation)?;
                let intents = self.state()?.update_accepted(&delivery).map_err(refusal)?;
                if let Some(Intent::BeginEffect { kind, .. }) = intents.first() {
                    let kind = *kind;
                    self.begin_intents(&delivery, kind, intents).await?;
                } else {
                    self.apply(&delivery, intents).await?;
                    return Err(Error::forbidden());
                }
                Ok(Started::New(Box::new(Session {
                    delivery,
                    context_json: index.context_json,
                    endpoint: index.endpoint,
                    timing: Timing::AfterCreation,
                    credential: index.credential,
                    endpoint_id: index.endpoint_id,
                    connection_id: index.connection_id,
                    generation: index.generation,
                    fenced: CancellationToken::new(),
                    observation: index.observation,
                })))
            }
            Accepted::Replay(stored) => Ok(Started::Replay {
                delivery: stored.receipt.map(|r| r.delivery).unwrap_or(delivery),
            }),
        }
    }

    /// The update export's answer: applied, refused, or unknown (`None`).
    pub async fn update_answered(
        &self,
        delivery: &str,
        answer: std::result::Result<(), Problem>,
    ) -> Result<()> {
        self.turn(delivery, |s| s.update_answered(delivery, answer))
            .await
    }

    /// Fire due deadlines; the adapter stops IO of each timed-out session.
    pub async fn expire_due(&self) -> Result<Vec<String>> {
        let done = self.state()?.expire(now_ms());
        self.fence(&done.stopped)?;
        for intent in done.intents {
            if let Intent::Expire { delivery, .. } = &intent {
                let delivery = delivery.clone();
                self.apply(&delivery, vec![intent]).await?;
            }
        }
        Ok(done.timed_out)
    }

    fn fence(&self, deliveries: &[String]) -> Result<()> {
        let fences = self.fences.lock().map_err(|_| invalid())?;
        for delivery in deliveries {
            if let Some(token) = fences.get(delivery) {
                token.cancel();
            }
        }
        Ok(())
    }

    /// Apply a revocation of `credential` through the binding index.
    pub fn revoke_credential(&self, credential: &str) -> Result<Vec<String>> {
        let subject = Subject {
            tenant: tenant(),
            kind: SubjectKind::Credential(
                CredentialId::new(credential.to_owned()).map_err(|_| invalid())?,
            ),
        };
        let now = now_ms();
        let stopped = self
            .state()?
            .revoke(subject, now.saturating_add(3_600_000), now);
        self.fence(&stopped)?;
        Ok(stopped)
    }

    fn bound_credentials(&self) -> Vec<String> {
        let Ok(state) = self.state() else {
            return Vec::new();
        };
        let Ok(fences) = self.fences.lock() else {
            return Vec::new();
        };
        let mut credentials: Vec<String> = fences
            .keys()
            .filter_map(|d| state.request(d).map(|r| r.credential.clone()))
            .collect();
        credentials.sort();
        credentials.dedup();
        credentials
    }

    /// Overlay the durable receipt on an owner-path listing row.
    pub async fn overlay(&self, receipt: &mut ContextDelivery) -> Result<()> {
        if receipt.lifecycle.is_some() || receipt.provider != "vapi" {
            return Ok(());
        }
        let Some(mut result) = self.current(&receipt.id).await? else {
            return Ok(());
        };
        // An update's cleanup facts are its instance's, as they stand now:
        // the instance may have ended after the update finished.
        if let Some(parent) = result.parent.clone() {
            if let Some(instance) = self.current(&parent).await? {
                result.lifecycle.cleanup_admitted = instance.lifecycle.cleanup_admitted;
                result.lifecycle.cleanup_uncertain = instance.lifecycle.cleanup_uncertain;
                result.lifecycle.closed = instance.lifecycle.closed;
            }
        }
        apply_receipt(receipt, &result);
        Ok(())
    }

    /// The receipt of an owner-path delivery as it stands: live, finished,
    /// or derived from its effects when a restart closed it. `None` for a
    /// delivery that is not an owner-path receipt.
    async fn current(&self, delivery: &str) -> Result<Option<Receipt>> {
        let store = self.store.clone();
        let id = delivery.to_owned();
        let Some((owner, operation, reference)) =
            tokio::task::spawn_blocking(move || store.assistant_receipt_operation(&id))
                .await
                .map_err(|_| invalid())??
        else {
            return Ok(None);
        };
        let live = self.state()?.receipt(delivery);
        let stored = match live {
            Some(live) => Some(Stored {
                state: OperationState::Accepted,
                code: None,
                receipt: Some(live),
            }),
            None => {
                let key = Key {
                    tenant: port::TENANT.into(),
                    owner,
                    operation,
                };
                self.durable
                    .stored(&key)
                    .await
                    .map_err(port::PortError::protocol)?
            }
        };
        let finished = stored
            .as_ref()
            .and_then(|s| s.receipt.clone())
            .filter(|r| r.delivery == delivery);
        if let Some(r) = finished {
            return Ok(Some(r));
        }
        // No finished receipt: a restart closed it, or it never got past its
        // accept. Report what durable state proves. Committing or Unknown
        // means a creation was committed for sending. The provider reference
        // is bound to the receipt row only after the provider confirmed the
        // creation (boundary entry 8), so it proves the confirmation. What
        // came after it (export, end) was in flight and is not claimed.
        let state = stored.as_ref().map(|s| s.state);
        let sent = matches!(
            state,
            Some(OperationState::Unknown) | Some(OperationState::Committing)
        );
        let confirmed = sent && reference.is_some();
        Ok(Some(Receipt {
            delivery: delivery.to_owned(),
            state: match state {
                Some(OperationState::Unknown) | Some(OperationState::Committing) => {
                    ReceiptState::Uncertain
                }
                Some(OperationState::Accepted) => ReceiptState::Pending,
                _ => ReceiptState::Failed,
            },
            problem: matches!(state, Some(OperationState::Unknown)).then_some(Problem::Unknown),
            provider_ref: reference.filter(|_| confirmed),
            phase: ReceiptPhase::PostCreation,
            parent: None,
            destination: Destination {
                conversation: String::new(),
                session: String::new(),
                connection: String::new(),
                generation: 0,
            },
            lifecycle: Lifecycle {
                creation_admitted: sent,
                creation_confirmed: confirmed,
                ..Lifecycle::default()
            },
        }))
    }
}

impl Drop for AssistantHost {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn apply_receipt(target: &mut ContextDelivery, r: &Receipt) {
    target.state = r.state.as_str().to_owned();
    target.provider_ref = r.provider_ref.clone();
    target.problem = r.problem.map(|p| match p {
        Problem::Rejected => ContextDeliveryProblem::Rejected,
        Problem::Truncated => ContextDeliveryProblem::Truncated,
        Problem::Incomplete => ContextDeliveryProblem::Incomplete,
        Problem::Unknown => ContextDeliveryProblem::Unknown,
    });
    if r.destination.generation > 0 {
        target.destination = Some(ContextDeliveryDestination {
            connection_id: r.destination.connection.clone(),
            generation: r.destination.generation,
            purpose: ContextDeliveryPurpose::PublicSession,
        });
    }
    let l = r.lifecycle;
    target.lifecycle = Some(ContextDeliveryLifecycle {
        phase: match r.phase {
            ReceiptPhase::Initialization => ContextDeliveryPhase::Initialization,
            ReceiptPhase::PostCreation => ContextDeliveryPhase::PostCreation,
            ReceiptPhase::Update => ContextDeliveryPhase::Update,
        },
        parent_delivery_id: r.parent.clone(),
        creation_admitted: l.creation_admitted,
        creation_confirmed: l.creation_confirmed,
        export_admitted: l.export_admitted,
        delivery_confirmed: l.delivery_confirmed,
        cleanup_admitted: Some(l.cleanup_admitted),
        cleanup_uncertain: Some(l.cleanup_uncertain),
        closed: l.closed,
    });
}

fn refusal(r: connect_session_runtime::assistant::Refusal) -> Error {
    use connect_session_runtime::assistant::Refusal as R;
    match r {
        R::Conflict => Error::new(
            "conflict",
            "Logical assistant request is already bound to another destination",
        ),
        R::Forbidden => Error::forbidden(),
        R::Capacity => Error::new("capacity-exceeded", "Assistant update capacity exceeded"),
        R::Unknown | R::OutOfOrder | R::InvalidReference => Error::new(
            "provider-context-stopped",
            "Assistant provider context stopped",
        ),
    }
}

/// Turn credential-change hints into binding-index revocations.
async fn revocations(
    host: std::sync::Weak<AssistantHost>,
    mut hints: watch::Receiver<u64>,
    stop: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            changed = hints.changed() => if changed.is_err() { return },
        }
        let Some(host) = host.upgrade() else { return };
        for credential in host.bound_credentials() {
            let store = host.store.clone();
            let id = credential.clone();
            // Only a definite answer revokes; a busy or failed read keeps the
            // binding until the next hint.
            let current = tokio::task::spawn_blocking(move || match store.revalidate(&id) {
                Ok(actor) => actor.permits("context_view"),
                Err(e) => matches!(e.code.as_str(), "storage-unavailable" | "authority-busy"),
            })
            .await
            .unwrap_or(true);
            if !current {
                let _ = host.revoke_credential(&credential);
            }
        }
    }
}

/// One timer at the earliest deadline; re-armed when a session is admitted.
async fn deadlines(host: std::sync::Weak<AssistantHost>, stop: CancellationToken) {
    loop {
        let next = match host.upgrade() {
            Some(host) => host.state().ok().and_then(|s| s.next_deadline()),
            None => return,
        };
        let wait = next.map(|at| std::time::Duration::from_millis(at.saturating_sub(now_ms())));
        let rearmed = async {
            match host.upgrade() {
                Some(host) => host.rearm.notified().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = rearmed => continue,
            _ = async { match wait { Some(w) => tokio::time::sleep(w).await, None => std::future::pending().await } } => {}
        }
        let Some(host) = host.upgrade() else { return };
        let _ = host.expire_due().await;
    }
}
