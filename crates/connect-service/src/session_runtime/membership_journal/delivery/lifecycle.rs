//! Per-Session wakeups from owner turns. Physical observations never
//! survive recovery. Committed appearances and activation receipts do.
use super::*;
use crate::canonical_runtime::Runtime as Server;
use connect_orchestration::typed::connection_selection::{
    step, Event, GuardValues, SessionEngagement, State,
};
use connect_protocol::events::{
    JournalData, SessionActiveConnection, SessionEnded, SessionJoinedParticipant,
    SessionParticipantJoined, SessionParticipantLeft, SessionSnapshot, SessionStarted,
};
use connect_session_runtime::{
    membership::{GraceTimer, PresenceState},
    ConnectionId,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::sync::Notify;

#[path = "lifecycle/departure.rs"]
mod departure;
use departure::Departure;
pub(crate) use departure::EndClaim;
#[path = "lifecycle/journal.rs"]
mod journal;
#[path = "lifecycle/receipt.rs"]
mod receipt;
#[path = "lifecycle/reconcile.rs"]
mod reconcile;
#[path = "lifecycle/telephone.rs"]
mod telephone;
pub(in crate::session_runtime::membership_journal) use receipt::Replay;

pub(in crate::session_runtime::membership_journal) const SUBJECT_LIFECYCLE: i64 = 8;
pub(crate) type Hint = Arc<Published>;

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub(crate) struct Published {
    pub members: Vec<Member>,
    pub data: JournalData,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    loss_deadline_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention: Option<connect_protocol::record_retention::Policy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    lineage: Vec<Lineage>,
    terminal: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Lineage {
    connection_id: String,
    participant_id: String,
    membership_epoch: u64,
    generation: u64,
    replaces: Option<String>,
    state: String,
}

#[derive(Clone)]
struct Flow {
    replaces: Option<String>,
    physical: u64,
    generation: u64,
    connection: SessionActiveConnection,
    epoch: u64,
    at: i64,
    expires: i64,
    capabilities: Value,
}

#[derive(Default)]
pub(super) struct Live {
    published_through: i64,
    flows: BTreeMap<String, Arc<Flow>>,
    joined: BTreeMap<String, u64>,
    departures: BTreeMap<String, (u64, Departure)>,
    ending: BTreeMap<String, Arc<Flow>>,
    end_receipts: BTreeMap<String, departure::EndReceipt>,
    started_event: Option<Hint>,
    ended_event: Option<Hint>,
    appearances: BTreeMap<String, Hint>,
    lineage: BTreeMap<String, Lineage>,
    // Translate physical predecessor references to public Connection IDs.
    public_connections: HashMap<String, String>,
    retention: Option<connect_protocol::record_retention::Policy>,
    // Only updated after confirmed commit.
    started: bool,
    grace: Option<(u64, i64)>,
    terminal: bool,
    generation: u64,
}

impl Live {
    pub(super) fn remember(&mut self, event: &Published) {
        let value = Arc::new(event.clone());
        match &event.data {
            JournalData::SessionStarted(_) => self.started_event = Some(value),
            JournalData::SessionEnded(_) => self.ended_event = Some(value),
            JournalData::SessionParticipantJoined(v) => {
                self.appearances
                    .insert(v.participant.participant_id.clone(), value);
            }
            JournalData::SessionParticipantLeft(v) => {
                self.appearances.insert(v.participant_id.clone(), value);
            }
            _ => {}
        }
    }
    fn get(&self, id: &str) -> Option<Hint> {
        match id {
            "started" => self.started_event.clone(),
            "ended" => self.ended_event.clone(),
            id => self
                .appearances
                .values()
                .find(|p| match &p.data {
                    JournalData::SessionParticipantJoined(v) => v.fact_id == id,
                    JournalData::SessionParticipantLeft(v) => v.fact_id == id,
                    _ => false,
                })
                .cloned(),
        }
    }
    pub(super) fn retire(&mut self) {
        self.terminal = true;
        self.grace = None;
        self.public_connections.clear();
        self.flows.clear();
        self.joined.clear();
        self.departures.clear();
        self.ending.clear();
        self.end_receipts.clear();
    }
}

#[derive(Default)]
struct Queue {
    sessions: BTreeMap<String, Live>,
    ready: BTreeSet<String>,
    deadlines: BTreeSet<(Instant, String)>,
    by_session: HashMap<String, Instant>,
}

impl Queue {
    fn unschedule(&mut self, sid: &str) {
        if let Some(at) = self.by_session.remove(sid) {
            self.deadlines.remove(&(at, sid.into()));
        }
    }
    fn dirty(&mut self, sid: &str) {
        self.unschedule(sid);
        self.ready.insert(sid.into());
    }
}

#[derive(Default)]
pub(crate) struct Events {
    announced: OnceLock<mpsc::Sender<Hint>>,
    queue: Mutex<Queue>,
    wake: Notify,
}

impl DeliveryIndex {
    pub(crate) fn record_connections(&self, sid: &str) -> Vec<Value> {
        let Some(events) = self.events.get() else {
            return Vec::new();
        };
        let queue = events.lock();
        let Some(live) = queue.sessions.get(sid) else {
            return Vec::new();
        };
        live.lineage
            .values()
            .map(|entry| {
                let mut row = serde_json::json!(entry);
                // The terminal roster is published just before its delivery hints.
                row["state"] = Value::String("retired".into());
                row
            })
            .collect()
    }
    pub(crate) fn retention(
        &self,
        sid: &str,
    ) -> Option<connect_protocol::record_retention::Policy> {
        self.events
            .get()?
            .lock()
            .sessions
            .get(sid)?
            .retention
            .clone()
    }
    pub(crate) fn prepare(&self) {
        self.events.get_or_init(Events::default);
    }
    pub(crate) fn rebind(&self, directory: &Arc<Directory>) -> Result<(), Refusal> {
        let mut index = self.index.lock().map_err(|_| Refusal::Unavailable)?;
        for session in index.sessions.values_mut() {
            if let Some(old) = &session.directory {
                if old.tenant == directory.tenant && old.conversation == directory.conversation {
                    if old.tenant_k != directory.tenant_k
                        || old.conversation_k != directory.conversation_k
                    {
                        return Err(Refusal::WrongScope);
                    }
                    session.directory = Some(directory.clone());
                }
            }
        }
        Ok(())
    }
    pub(crate) fn listen(&self, listener: mpsc::Sender<Hint>) -> Result<(), Refusal> {
        self.events
            .get()
            .ok_or(Refusal::Unavailable)?
            .announced
            .set(listener)
            .map_err(|_| Refusal::Conflict)
    }
    /// Called in the attachment's own turn, after YAML has matched the
    /// physical generation and admitted a public appearance.
    pub(crate) fn observed(
        &self,
        origin: &connect_store::NativeMediaOrigin,
        generation: u64,
        transport: &str,
        replaces: Option<String>,
        expires: i64,
        observation: connect_store::NativeConnectionFlowFact,
    ) {
        let Some(events) = self.events.get() else {
            return;
        };
        let mut q = events.lock();
        let sid = origin.session_id();
        let session = q.sessions.entry(sid.into()).or_default();
        if session.terminal {
            return;
        }
        let replaces =
            replaces.and_then(|previous| session.public_connections.get(&previous).cloned());
        session.public_connections.insert(
            observation.runtime_connection_id.clone(),
            origin.connection_id().into(),
        );
        let flow = Flow {
            replaces,
            physical: observation.generation,
            generation,
            epoch: origin.membership_epoch(),
            at: observation.observed_at_millis,
            connection: SessionActiveConnection {
                connid: origin.connection_id().into(),
                participant_id: origin.participant_id().into(),
                transport: transport.into(),
            },
            expires,
            capabilities: observation.negotiated_capabilities,
        };
        session.record_flow(observation.runtime_connection_id, Arc::new(flow));
        session.generation += 1;
        q.dirty(sid);
        events.wake.notify_one();
    }
    pub(crate) fn disconnected(&self, sid: &str, connection: &ConnectionId, generation: u64) {
        let Some(events) = self.events.get() else {
            return;
        };
        let mut q = events.lock();
        let Some(session) = q.sessions.get_mut(sid) else {
            return;
        };
        if session
            .flows
            .get(connection.as_str())
            .is_some_and(|f| f.generation == generation)
        {
            session.flows.remove(connection.as_str());
            session.generation += 1;
        }
        q.dirty(sid);
        events.wake.notify_one();
    }
    pub(crate) fn signal(&self, sid: &str) {
        if let Some(events) = self.events.get() {
            let mut queue = events.lock();
            if queue.sessions.contains_key(sid) {
                queue.dirty(sid);
                events.wake.notify_one();
            }
        }
    }

    pub(crate) async fn next_session(&self) -> Option<String> {
        let events = self.events.get()?;
        loop {
            let at = {
                let mut q = events.lock();
                if let Some(sid) = q.ready.pop_first() {
                    return Some(sid);
                }
                match q.deadlines.first().cloned() {
                    Some((at, sid)) if at <= Instant::now() => {
                        q.unschedule(&sid);
                        return Some(sid);
                    }
                    deadline => deadline.map(|d| d.0),
                }
            };
            if let Some(at) = at {
                tokio::select! {_=events.wake.notified()=>{},_=tokio::time::sleep_until(at)=>{}}
            } else {
                events.wake.notified().await;
            }
        }
    }
}

impl Events {
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(super) fn restore(&self, sid: &str, live: Live) {
        self.lock().sessions.insert(sid.into(), live);
    }
    fn announce(&self, event: Published) {
        if let Some(tx) = self.announced.get() {
            let _ = tx.try_send(Arc::new(event));
        }
    }
    pub(super) fn committed(&self, body: &Body, end: Option<Published>) {
        let sid = &body.request.session_id;
        {
            let mut q = self.lock();
            let live = q.sessions.entry(sid.clone()).or_default();
            if body.terminal {
                live.retire();
            }
            if let Some(event) = &end {
                live.remember(event);
            }
            q.dirty(sid);
        }
        self.wake.notify_one();
        if let Some(event) = end {
            self.announce(event);
        }
    }
    fn arm(&self, sid: &str, at: Instant) {
        let mut queue = self.lock();
        if queue.ready.contains(sid) {
            return;
        }
        queue.unschedule(sid);
        queue.deadlines.insert((at, sid.into()));
        queue.by_session.insert(sid.into(), at);
        self.wake.notify_one();
    }
}

impl Published {
    /// Explicit SessionEnd owns its own terminal receipt. Live notification
    /// and cold reads reconstruct the identical snapshot from that receipt.
    pub(super) fn end(
        directory: &Directory,
        decision: &Decision,
        session: SessionSnapshot,
        by: Option<String>,
        reason_code: u64,
        reason: String,
        occurred_ms: i64,
    ) -> Result<Self, Refusal> {
        let intent = decision.intent.as_ref().ok_or(Refusal::WrongState)?;
        let members = intent
            .audience
            .iter()
            .map(|id| directory.member(id.as_str()).cloned())
            .collect::<Result<Vec<_>, _>>()?;
        let by_membership_epoch = by
            .as_deref()
            .map(|id| directory.member(id).map(|m| m.epoch))
            .transpose()?;
        Ok(Self {
            members,
            terminal: true,
            loss_deadline_ms: None,
            retention: None,
            lineage: Vec::new(),
            data: JournalData::SessionEnded(SessionEnded {
                session,
                by_participant: by,
                by_membership_epoch,
                reason_code,
                reason,
                ended_at: occurred_ms / 1000,
            }),
        })
    }
}

impl DeliveryIndex {
    /// Record one fact as the Session's current one, as its commit does.
    #[cfg(test)]
    pub(in super::super) fn remember_for_test(&self, sid: &str, event: &Published) {
        let events = self.events.get().unwrap();
        let mut queue = events.lock();
        queue
            .sessions
            .entry(sid.into())
            .or_default()
            .remember(event);
    }
    pub(super) fn current_event(&self, event: &Published) -> bool {
        let Some(events) = self.events.get() else {
            return false;
        };
        let queue = events.lock();
        let (session, id) = match &event.data {
            JournalData::SessionStarted(v) => (&v.session, "started"),
            JournalData::SessionEnded(v) => (&v.session, "ended"),
            JournalData::SessionParticipantJoined(v) => (&v.session, v.fact_id.as_str()),
            JournalData::SessionParticipantLeft(v) => (&v.session, v.fact_id.as_str()),
            _ => return false,
        };
        let Some(live) = queue.sessions.get(&session.id) else {
            return false;
        };
        event.terminal == live.terminal
            && live.get(id).is_some_and(|stored| stored.data == event.data)
    }
}
