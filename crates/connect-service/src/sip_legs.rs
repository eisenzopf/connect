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
use crate::session_runtime::DurableOutcome;
use connect_session_runtime::telephony::{
    CallId, CallIndex, EndCause, InboundAdmit, LegError, LegPhase, LegSpec, LegView, Record,
    Report, SipLegs, TelephonyEffect,
};
use connect_session_runtime::SessionKey;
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
}

const DURABLE_UNKNOWN_RETRIES: u32 = 3;
const DURABLE_RETRY_DELAY: Duration = Duration::from_millis(20);
/// Ended legs kept per Session so late reports are recognised.
const RETAINED_ENDED: usize = 32;

type Legs = Arc<Mutex<SipLegs>>;

pub(crate) struct SipLegHost {
    sessions: Mutex<HashMap<SessionKey, Legs>>,
    index: Mutex<CallIndex<SessionKey>>,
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
        stop: CancellationToken,
    ) -> Arc<Self> {
        let (store, rx) = unbounded_channel();
        let host = Arc::new_cyclic(|me| Self {
            sessions: Mutex::new(HashMap::new()),
            index: Mutex::new(CallIndex::new(capacity)),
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
            let ended = matches!(legs.get(call_id).map(|v| v.phase), Some(LegPhase::Ended(_)));
            (value, effects, ended)
        };
        if ended {
            self.index
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(call_id);
        }
        self.dispatch(session, effects);
        value
    }

    fn dispatch(&self, session: &SessionKey, effects: Vec<TelephonyEffect>) {
        for effect in effects {
            match effect {
                TelephonyEffect::Durable(record) => {
                    let _ = self.store.send((session.clone(), record));
                }
                TelephonyEffect::Schedule { call_id, at } => self.schedule(session, call_id, at),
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

    /// Place an outbound leg (invitation, consultation or replacement).
    pub(crate) fn place(&self, session: &SessionKey, spec: LegSpec) -> Result<(), LegError> {
        self.index(session, &spec)?;
        let call_id = spec.call_id.clone();
        let now = self.now();
        let placed = self.turn(session, call_id.as_str(), |legs| {
            match legs.place(spec, now) {
                Ok(effects) => (Ok(()), effects),
                Err(error) => (Err(error), Vec::new()),
            }
        });
        if placed.is_err() {
            self.index
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(call_id.as_str());
        }
        placed
    }

    /// Admit an inbound INVITE; retransmits are absorbed by Call-ID.
    pub(crate) fn admit(
        &self,
        session: &SessionKey,
        spec: LegSpec,
    ) -> Result<InboundAdmit, LegError> {
        if let Some(known) = self.session_of(spec.call_id.as_str()) {
            let legs = self.legs(&known);
            let legs = legs.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(view) = legs.get(spec.call_id.as_str()) {
                return Ok(InboundAdmit::Retransmit(view.spec.connection));
            }
        }
        self.index(session, &spec)?;
        let call_id = spec.call_id.clone();
        let admitted = self.turn(session, call_id.as_str(), |legs| {
            (legs.admit(spec), Vec::new())
        });
        if admitted.is_err() {
            self.index
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(call_id.as_str());
        }
        admitted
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

    /// Live legs across every Session (shutdown and capacity checks).
    pub(crate) fn live(&self) -> usize {
        self.index.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// The store's answer to an effect begin, as a later turn.
    fn begun(&self, session: &SessionKey, call_id: &CallId, committed: bool) {
        let at = Self::wall();
        self.turn(session, call_id.as_str(), |legs| {
            match legs.begun(call_id.as_str(), committed, at) {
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
                // committed: restart recovery closes it as unknown, and the
                // INVITE is never sent unrecorded.
                host.begun(
                    &session,
                    idempotency_key,
                    outcome == DurableOutcome::Committed,
                );
            }
            _ if outcome != DurableOutcome::Committed => {
                tracing::warn!(target: "connect_service::sip_legs",
                    ?outcome, "Telephone result was not recorded");
            }
            _ => {}
        }
    }
}

#[cfg(test)]
#[path = "sip_legs/tests.rs"]
mod tests;
