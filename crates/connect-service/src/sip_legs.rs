//! The runtime path for SIP legs (SIP runtime plan, step 2), beside the old
//! Store-owned path in `initial_telephone` and behind one switch,
//! [`TelephonyPath`]. The old path stays the default until review; the switch
//! and the deletion of the old path come after it.
//!
//! [`SipLegHost`] owns each Session's live [`SipLegs`] and the Call-ID
//! index in memory only. Nothing here touches `connect-store`, and there is
//! no cache in front of SQLite: the durable results ([`Record`]) go to one
//! ordered writer through the narrow [`CallRecords`] trait, which the
//! normalized durable schema (v2, `parent_call_k` on call answers) binds to.
//!
//! Ordering rules:
//! - an INVITE is sent only after its effect committed as submitting
//!   ([`Record::EffectBegun`]); a refused or still unknown begin sends
//!   nothing, so an INVITE is never sent twice or unrecorded;
//! - signalling (INVITE, 200 OK, CANCEL, BYE) never waits behind any durable
//!   write other than its own begin;
//! - a peer's BYE is a confirmed absence in every phase: the leg ends and its
//!   records settle once, so a peer-terminated leg never fails shutdown.
//!
//! Authority and capacity are held in memory beside the legs: each leg binds
//! its endpoint (and route) credential in one runtime
//! [`BindingIndex`], so a revocation hangs up exactly the legs it touches
//! with [`EndCause::Revoked`], and each leg holds one
//! [`CapacityLedger`] reservation from placement until it ends.
use crate::session_runtime::DurableOutcome;
use connect_session_runtime::binding::{BindError, Binding, BindingIndex, Subject};
use connect_session_runtime::capacity::{CapacityLedger, Kind, Limits, Refused, Units};
use connect_session_runtime::telephony::{
    Begin, CallId, CallIndex, EndCause, InboundAdmit, LegError, LegPhase, LegSpec, LegView, Record,
    Report, SipLegs, TelephonyEffect,
};
use connect_session_runtime::{SessionKey, TenantId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;

/// Which path places and owns telephone legs. The one switch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum TelephonyPath {
    /// The Store-owned initial-telephone path.
    #[default]
    Legacy,
    /// Runtime SIP legs with durable results only.
    Runtime,
}

impl TelephonyPath {
    pub(crate) fn parse(value: Option<&str>) -> Self {
        match value {
            Some("runtime") => Self::Runtime,
            _ => Self::Legacy,
        }
    }
}

/// The durable store's narrow surface for telephone results. Runs on the
/// ordered writer's blocking thread and may wait for SQL. Each record maps
/// to one durable call: `begin_effect`, `settle_effect`, `call_answered`
/// (with the parent call) and `call_ended`.
pub(crate) trait CallRecords: Send + Sync + 'static {
    fn write(&self, session: &SessionKey, record: &Record) -> DurableOutcome;
}

/// The SIP adapter. Must enqueue and return; reports come back through the
/// host's report methods.
pub(crate) trait SipSignal: Send + Sync + 'static {
    fn signal(&self, session: &SessionKey, effect: TelephonyEffect);
    /// A leg ended ([`TelephonyEffect::Ended`]): settle the caller's
    /// operation and tell the Session now. Must enqueue and return.
    fn ended(&self, session: &SessionKey, effect: TelephonyEffect);
}

/// Which credential of a leg a binding stands for. Revoking either one ends
/// the leg.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Authority {
    /// The phone endpoint's credential.
    Endpoint,
    /// The SIP route credential that dials (outbound) or admits (inbound).
    Route,
}

/// What admitted a leg: its tenant and the bindings whose revocation or
/// lease expiry must end it.
#[derive(Clone, Debug)]
pub(crate) struct LegAuthority {
    pub(crate) tenant: TenantId,
    pub(crate) endpoint: Binding,
    pub(crate) route: Option<Binding>,
}

impl LegAuthority {
    fn bindings(&self) -> impl Iterator<Item = (Authority, &Binding)> {
        std::iter::once((Authority::Endpoint, &self.endpoint))
            .chain(self.route.iter().map(|b| (Authority::Route, b)))
    }
}

/// Why a leg was not placed or admitted. Nothing is held after a refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    Leg(LegError),
    /// A credential was revoked, expired, or is already bound.
    Authority(BindError),
    Capacity(Refused),
}

impl From<LegError> for Admission {
    fn from(error: LegError) -> Self {
        Self::Leg(error)
    }
}

/// A SIP leg's reservation: its terminal facts (effect settlement, call end,
/// the caller's result) must always be writable.
const LEG_RESERVE: u16 = 1;

const DURABLE_UNKNOWN_RETRIES: u32 = 3;
const DURABLE_RETRY_DELAY: Duration = Duration::from_millis(20);
/// Ended legs kept per Session so late reports are recognised.
const RETAINED_ENDED: usize = 32;

type Legs = Arc<Mutex<SipLegs>>;

pub(crate) struct SipLegHost {
    sessions: Mutex<HashMap<SessionKey, Legs>>,
    index: Mutex<CallIndex<SessionKey>>,
    bindings: Mutex<BindingIndex<(CallId, Authority)>>,
    capacity: Mutex<CapacityLedger<CallId>>,
    /// Each held leg's media liveness, read lock-free by its media policy.
    live: Mutex<HashMap<CallId, Arc<media::LegLive>>>,
    limits: Limits,
    store: UnboundedSender<(SessionKey, Record)>,
    signal: Arc<dyn SipSignal>,
    epoch: Instant,
    stop: CancellationToken,
    me: Weak<SipLegHost>,
}

impl SipLegHost {
    pub(crate) fn start(
        records: Arc<dyn CallRecords>,
        signal: Arc<dyn SipSignal>,
        capacity: usize,
        limits: Limits,
        stop: CancellationToken,
    ) -> Arc<Self> {
        let (store, rx) = unbounded_channel();
        let host = Arc::new_cyclic(|me| Self {
            sessions: Mutex::new(HashMap::new()),
            index: Mutex::new(CallIndex::new(capacity)),
            bindings: Mutex::new(BindingIndex::new()),
            capacity: Mutex::new(CapacityLedger::new()),
            live: Mutex::new(HashMap::new()),
            limits,
            store,
            signal,
            epoch: Instant::now(),
            stop: stop.clone(),
            me: me.clone(),
        });
        tokio::spawn(store_worker(Arc::downgrade(&host), rx, records, stop));
        host
    }

    /// Monotonic milliseconds since the host started: the leg deadline clock.
    pub(crate) fn now(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn wall() -> i64 {
        chrono::Utc::now().timestamp_millis()
    }

    fn legs(&self, session: &SessionKey) -> Legs {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        sessions
            .entry(session.clone())
            .or_insert_with(|| Arc::new(Mutex::new(SipLegs::new(RETAINED_ENDED))))
            .clone()
    }

    fn session_of(&self, call_id: &str) -> Option<SessionKey> {
        let index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        index.get(call_id).map(|(session, _)| session.clone())
    }

    /// One bounded owner turn on one Session's legs, then dispatch.
    fn turn<T>(
        &self,
        session: &SessionKey,
        call_id: &str,
        step: impl FnOnce(&mut SipLegs) -> (T, Vec<TelephonyEffect>),
    ) -> T {
        let legs = self.legs(session);
        let (value, effects, ended) = {
            let mut legs = legs.lock().unwrap_or_else(|e| e.into_inner());
            let (value, effects) = step(&mut legs);
            let phase = legs.get(call_id).map(|v| v.phase);
            // Media liveness flips in the turn that decides it.
            if let Some(live) = self.liveness(call_id) {
                match phase {
                    Some(LegPhase::Answered | LegPhase::Connected) => live.answered(),
                    Some(LegPhase::Ending(_) | LegPhase::Ended(_)) => live.end(),
                    _ => {}
                }
            }
            let ended = matches!(phase, Some(LegPhase::Ended(_)));
            (value, effects, ended)
        };
        if ended {
            self.index
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(call_id);
            self.unhold(call_id);
        }
        self.dispatch(session, effects);
        value
    }

    fn dispatch(&self, session: &SessionKey, effects: Vec<TelephonyEffect>) {
        for effect in effects {
            match effect {
                TelephonyEffect::Durable(record) => {
                    if let Record::CallAnswered { call_id, .. } = &record {
                        // Answered: the leg holds what a live call needs.
                        let _ = self.capacity().live(call_id);
                    }
                    let _ = self.store.send((session.clone(), record));
                }
                TelephonyEffect::Schedule { call_id, at } => self.schedule(session, call_id, at),
                ended @ TelephonyEffect::Ended { .. } => self.signal.ended(session, ended),
                signal => self.signal.signal(session, signal),
            }
        }
    }

    fn schedule(&self, session: &SessionKey, call_id: CallId, at: u64) {
        let wait = Duration::from_millis(at.saturating_sub(self.now()));
        let (me, session, stop) = (self.me.clone(), session.clone(), self.stop.clone());
        tokio::spawn(async move {
            tokio::select! { biased;
                _ = stop.cancelled() => {}
                _ = tokio::time::sleep(wait) => {
                    if let Some(host) = me.upgrade() {
                        let now = host.now();
                        host.turn(&session, call_id.as_str(), |legs| {
                            ((), legs.expire(call_id.as_str(), now))
                        });
                    }
                }
            }
        });
    }

    fn report(&self, call_id: &str, step: impl FnOnce(&mut SipLegs, i64) -> Report) -> Report {
        let Some(session) = self.session_of(call_id) else {
            return Report::Stale;
        };
        let at = Self::wall();
        self.turn(&session, call_id, |legs| match step(legs, at) {
            Report::Applied(effects) => (Report::Applied(Vec::new()), effects),
            other => (other, Vec::new()),
        })
    }

    fn index(&self, session: &SessionKey, spec: &LegSpec) -> Result<(), LegError> {
        self.index.lock().unwrap_or_else(|e| e.into_inner()).insert(
            spec.call_id.clone(),
            session.clone(),
            spec.connection.clone(),
        )
    }

    /// The leg's media liveness while it is held; its media policy keeps
    /// the handle, which reads dead once the leg ends.
    pub(crate) fn liveness(&self, call_id: &str) -> Option<Arc<media::LegLive>> {
        let live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        live.get(call_id).cloned()
    }

    fn capacity(&self) -> std::sync::MutexGuard<'_, CapacityLedger<CallId>> {
        self.capacity.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn binding_index(&self) -> std::sync::MutexGuard<'_, BindingIndex<(CallId, Authority)>> {
        self.bindings.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Index, reserve and bind a new leg, all or nothing. A Call-ID that is
    /// already indexed is refused before anything is held, so a refusal
    /// never releases another leg's index entry or reservation.
    fn hold(
        &self,
        session: &SessionKey,
        spec: &LegSpec,
        authority: &LegAuthority,
    ) -> Result<(), Admission> {
        if self.session_of(spec.call_id.as_str()).is_some() {
            return Err(LegError::Exists.into());
        }
        self.index(session, spec)?;
        let call_id = spec.call_id.clone();
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(call_id.clone(), Arc::default());
        // Each guard is dropped before any refusal path takes it again.
        let reserved = self.capacity().admit_within(
            call_id.clone(),
            authority.tenant.clone(),
            Kind::native(LEG_RESERVE),
            Units::default(),
            self.limits,
            None,
        );
        if let Err(refused) = reserved {
            self.forget(call_id.as_str());
            return Err(Admission::Capacity(refused));
        }
        let now = self.now();
        let mut deadline = None;
        for (kind, binding) in authority.bindings() {
            let bound = self
                .binding_index()
                .bind((call_id.clone(), kind), binding.clone(), now);
            match bound {
                Ok(moved) => deadline = moved.or(deadline),
                Err(error) => {
                    self.forget(call_id.as_str());
                    return Err(Admission::Authority(error));
                }
            }
        }
        if let Some(at) = deadline {
            self.arm_lease(at);
        }
        Ok(())
    }

    /// Release everything [`Self::hold`] took for a Call-ID.
    fn forget(&self, call_id: &str) {
        self.index
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(call_id);
        self.unhold(call_id);
    }

    /// The leg ended (or was never placed): drop its bindings and release
    /// its reservation. Repeating it changes nothing.
    fn unhold(&self, call_id: &str) {
        let Ok(id) = CallId::new(call_id) else { return };
        if let Some(live) = self
            .live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(call_id)
        {
            live.end();
        }
        {
            let mut bindings = self.binding_index();
            bindings.release(&(id.clone(), Authority::Endpoint));
            bindings.release(&(id.clone(), Authority::Route));
        }
        self.capacity().release(&id);
    }

    /// Wake the lease fence at the index's earliest source expiry.
    fn arm_lease(&self, at: u64) {
        let wait = Duration::from_millis(at.saturating_sub(self.now()));
        let (me, stop) = (self.me.clone(), self.stop.clone());
        tokio::spawn(async move {
            tokio::select! { biased;
                _ = stop.cancelled() => {}
                _ = tokio::time::sleep(wait) => {
                    if let Some(host) = me.upgrade() {
                        host.fence_expired();
                    }
                }
            }
        });
    }

    /// Hang up every leg whose credential lease has passed.
    fn fence_expired(&self) {
        let (fences, next) = self.binding_index().expire(self.now());
        for fence in fences {
            let _ = self.hang_up(fence.holder.0.as_str(), EndCause::Revoked);
        }
        if let Some(at) = next {
            self.arm_lease(at);
        }
    }

    /// A credential, key, device or identity was revoked. Every leg bound to
    /// it hangs up with [`EndCause::Revoked`]; work is proportional to those
    /// legs. Later placements bound to it are refused until `refuse_until`.
    /// Returns how many legs were told to end.
    pub(crate) fn revoke(&self, subject: Subject, refuse_until: u64) -> usize {
        let revocation = self
            .binding_index()
            .revoke(subject, refuse_until, self.now());
        let mut ended = 0;
        for fence in revocation.fences {
            let call_id = fence.holder.0;
            if self.hang_up(call_id.as_str(), EndCause::Revoked).is_ok() {
                ended += 1;
            }
        }
        ended
    }

    /// Bindings and reservations held, for checks that nothing outlives a leg.
    pub(crate) fn held(&self) -> (usize, usize) {
        (self.binding_index().len(), self.capacity().len())
    }

    /// Place an outbound leg (invitation, consultation or replacement).
    pub(crate) fn place(
        &self,
        session: &SessionKey,
        spec: LegSpec,
        authority: &LegAuthority,
    ) -> Result<(), Admission> {
        self.hold(session, &spec, authority)?;
        let call_id = spec.call_id.clone();
        let now = self.now();
        let placed = self.turn(session, call_id.as_str(), |legs| {
            match legs.place(spec, now) {
                Ok(effects) => (Ok(()), effects),
                Err(error) => (Err(error), Vec::new()),
            }
        });
        if placed.is_err() {
            self.forget(call_id.as_str());
        }
        Ok(placed?)
    }

    /// Admit an inbound INVITE; retransmits are absorbed by Call-ID.
    pub(crate) fn admit(
        &self,
        session: &SessionKey,
        spec: LegSpec,
        authority: &LegAuthority,
    ) -> Result<InboundAdmit, Admission> {
        if let Some(known) = self.session_of(spec.call_id.as_str()) {
            let legs = self.legs(&known);
            let legs = legs.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(view) = legs.get(spec.call_id.as_str()) {
                return Ok(InboundAdmit::Retransmit(view.spec.connection));
            }
        }
        self.hold(session, &spec, authority)?;
        let call_id = spec.call_id.clone();
        let admitted = self.turn(session, call_id.as_str(), |legs| {
            (legs.admit(spec), Vec::new())
        });
        if admitted.is_err() {
            self.forget(call_id.as_str());
        }
        Ok(admitted?)
    }

    pub(crate) fn accept(&self, call_id: &str) -> Result<(), LegError> {
        let session = self.session_of(call_id).ok_or(LegError::UnknownLeg)?;
        self.turn(&session, call_id, |legs| match legs.accept(call_id) {
            Ok(effects) => (Ok(()), effects),
            Err(error) => (Err(error), Vec::new()),
        })
    }

    pub(crate) fn hang_up(&self, call_id: &str, cause: EndCause) -> Result<(), LegError> {
        let session = self.session_of(call_id).ok_or(LegError::UnknownLeg)?;
        self.turn(&session, call_id, |legs| {
            match legs.hang_up(call_id, cause) {
                Ok(effects) => (Ok(()), effects),
                Err(error) => (Err(error), Vec::new()),
            }
        })
    }

    pub(crate) fn answered(&self, call_id: &str, codec: &str) -> Report {
        self.report(call_id, |legs, at| legs.answered(call_id, codec, at))
    }

    pub(crate) fn connected(&self, call_id: &str) -> Report {
        self.report(call_id, |legs, at| legs.connected(call_id, at))
    }

    pub(crate) fn rejected(&self, call_id: &str, status: u16) -> Report {
        self.report(call_id, |legs, at| legs.rejected(call_id, status, at))
    }

    pub(crate) fn remote_ended(&self, call_id: &str) -> Report {
        self.report(call_id, |legs, at| legs.remote_ended(call_id, at))
    }

    pub(crate) fn released(&self, call_id: &str, confirmed: bool) -> Report {
        self.report(call_id, |legs, at| legs.released(call_id, confirmed, at))
    }

    pub(crate) fn get(&self, session: &SessionKey, call_id: &str) -> Option<LegView> {
        let legs = self.legs(session);
        let legs = legs.lock().unwrap_or_else(|e| e.into_inner());
        legs.get(call_id)
    }

    /// Add the live Connection state of this host's connected legs to a
    /// conversation snapshot page (ruling 2026-12-12, option B): a switched
    /// leg's connection is owned here, in memory, and has no Store row. Only
    /// Sessions already on the page are projected, so the Store's own
    /// visibility decision for the reader stands.
    pub(crate) fn project_snapshot(&self, page: &mut connect_protocol::events::SnapshotPage) {
        use connect_protocol::events::{ConnectionState, SnapshotItem};
        let sessions: Vec<String> = page
            .items
            .iter()
            .filter_map(|item| match item {
                SnapshotItem::Session(session) => Some(session.id.clone()),
                _ => None,
            })
            .collect();
        if sessions.is_empty() {
            return;
        }
        let held: Vec<(SessionKey, Legs)> = {
            let map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            map.iter()
                .filter(|(key, _)| sessions.iter().any(|id| id == key.session.as_str()))
                .map(|(key, legs)| (key.clone(), legs.clone()))
                .collect()
        };
        for (key, legs) in held {
            let legs = legs.lock().unwrap_or_else(|e| e.into_inner());
            for spec in legs.connected_legs() {
                page.items.push(SnapshotItem::Connection(ConnectionState {
                    connection_id: spec.connection.to_string(),
                    session_id: key.session.to_string(),
                    participant_id: spec.participant.to_string(),
                    membership_epoch: 0,
                    endpoint_id: spec.endpoint.to_string(),
                    device_id: String::new(),
                    generation: 1,
                    revision: 0,
                    stream_revision: None,
                    state: "ready".into(),
                    replaces: None,
                }));
            }
        }
    }

    /// Live legs across every Session (shutdown and capacity checks).
    pub(crate) fn live(&self) -> usize {
        self.index.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// The store's answer to an effect begin, as a later turn.
    fn begun(&self, session: &SessionKey, call_id: &CallId, begin: Begin) {
        let at = Self::wall();
        self.turn(session, call_id.as_str(), |legs| {
            match legs.begun(call_id.as_str(), begin, at) {
                Report::Applied(effects) => ((), effects),
                _ => ((), Vec::new()),
            }
        });
    }
}

/// One ordered durable writer. Writes run on a blocking thread; an effect
/// begin's outcome is fed back as a later owner turn.
async fn store_worker(
    host: Weak<SipLegHost>,
    mut rx: UnboundedReceiver<(SessionKey, Record)>,
    records: Arc<dyn CallRecords>,
    stop: CancellationToken,
) {
    loop {
        let next =
            tokio::select! { biased; _ = stop.cancelled() => None, next = rx.recv() => next };
        let Some((session, record)) = next else {
            return;
        };
        let mut attempt = 0;
        let (session, record, outcome) = {
            let mut work = (session, record);
            loop {
                let carrier = records.clone();
                let Ok((session, record, outcome)) = tokio::task::spawn_blocking(move || {
                    let outcome = carrier.write(&work.0, &work.1);
                    (work.0, work.1, outcome)
                })
                .await
                else {
                    return;
                };
                if outcome != DurableOutcome::Unknown || attempt >= DURABLE_UNKNOWN_RETRIES {
                    break (session, record, outcome);
                }
                attempt += 1;
                work = (session, record);
                tokio::select! { biased;
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(DURABLE_RETRY_DELAY) => {}
                }
            }
        };
        match &record {
            Record::EffectBegun {
                idempotency_key, ..
            } => {
                let Some(host) = host.upgrade() else { return };
                // Only a committed begin sends. An unknown begin may have
                // committed: nothing is sent, the caller learns now that the
                // attempt failed, and restart recovery closes the row.
                let begin = match outcome {
                    DurableOutcome::Committed => Begin::Committed,
                    DurableOutcome::Refused => Begin::Refused,
                    DurableOutcome::Unknown => Begin::Unknown,
                };
                host.begun(&session, idempotency_key, begin);
            }
            _ if outcome != DurableOutcome::Committed => {
                tracing::warn!(target: "connect_service::sip_legs",
                    ?outcome, "Telephone result was not recorded");
            }
            _ => {}
        }
    }
}

#[path = "sip_legs/durable.rs"]
pub(crate) mod durable;

#[path = "sip_legs/media.rs"]
pub(crate) mod media;
pub(crate) mod signal;

#[cfg(test)]
#[path = "sip_legs/tests.rs"]
mod tests;
