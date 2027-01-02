//! Per-Session wakeups from owner turns. Physical observations never
//! survive recovery. Committed appearances and activation receipts do.
use super::*;
use crate::canonical_runtime::Runtime as Server;
use connect_durable::WriteProgress;
use connect_orchestration::typed::connection_selection::{
    step, Event, GuardValues, SessionEngagement, State,
};
use connect_protocol::events::{
    JournalData, SessionActiveConnection, SessionEnded, SessionJoinedParticipant,
    SessionParticipantJoined, SessionParticipantLeft, SessionSnapshot, SessionStarted,
};
use connect_session_runtime::{
    membership::{GraceTimer, Interruption, PresenceState, SessionMember, SessionMembership},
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
#[path = "lifecycle/own_end.rs"]
mod own_end;
#[path = "lifecycle/receipt.rs"]
mod receipt;
#[path = "lifecycle/reconcile.rs"]
mod reconcile;
#[cfg(feature = "test-support")]
#[path = "lifecycle/stop_probe.rs"]
mod stop_probe;
#[path = "lifecycle/telephone.rs"]
mod telephone;
pub(in crate::session_runtime::membership_journal) use receipt::Replay;

pub(in crate::session_runtime::membership_journal) use connect_durable::session_journal::SUBJECT_LIFECYCLE;
pub(crate) type Hint = Arc<Published>;
/// The public reason of a Session that ended because its call could not be
/// given back after a private consultation.
const FAILED_CONSULTATION: &str = "consultation-end-failed";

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

fn origin_row(origin: &connect_store::NativeMediaOrigin, state: &str) -> Lineage {
    Lineage {
        connection_id: origin.connection_id().into(),
        participant_id: origin.participant_id().into(),
        membership_epoch: origin.membership_epoch(),
        generation: origin.generation(),
        replaces: None,
        state: state.into(),
    }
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
    #[cfg(feature = "test-support")]
    receipt_changed: Arc<Notify>,
    flows: BTreeMap<String, Arc<Flow>>,
    /// What each called phone may still do, by its runtime connection. The
    /// start asks it from memory. Never saved and never restored.
    telephone_rights: BTreeMap<String, Arc<dyn connect_store::RuntimeTelephoneRights>>,
    /// The start waits for a called phone's rights to be published again.
    rights_wait: Option<reconcile::RightsWait>,
    joined: BTreeMap<String, u64>,
    departures: BTreeMap<String, (u64, Departure)>,
    ending: BTreeMap<String, Arc<Flow>>,
    end_receipts: BTreeMap<String, departure::EndReceipt>,
    started_event: Option<Hint>,
    ended_event: Option<Hint>,
    appearances: BTreeMap<String, Hint>,
    lineage: BTreeMap<String, Lineage>,
    // Connections that carried a private consultation, or were attached and
    // never used in every negotiated direction, and are not in the journal
    // yet. They belong to the finished record only: they are no appearance,
    // no flow and no part of any snapshot or event.
    unlisted_connections: BTreeMap<String, Lineage>,
    // A Ready movement has its own durable lineage before the first new
    // public packet. Keep only its original live registration until flow
    // arrives or physical custody is lost. Never restore it after restart.
    awaiting_flow: BTreeMap<String, (ConnectionId, u64)>,
    // A committed Ready receipt can still be awaiting its in-memory fold
    // when a later movement projects. Keep only those overlapping cuts.
    cuts_during_receipt: Option<Vec<(String, String, u64)>>,
    /// A real event observed a physical cut ahead of its durable projection.
    deferred_topology: Option<u64>,
    // Translate physical predecessor references to public Connection IDs.
    public_connections: HashMap<String, String>,
    retention: Option<connect_protocol::record_retention::Policy>,
    // Only updated after confirmed commit.
    started: bool,
    grace: Option<(u64, i64)>,
    /// The server fenced this Session, and `own_end.rs` records its end.
    own_end: bool,
    terminal: bool,
    generation: u64,
    /// Attempts in a row the journal provably did not keep.
    refused: u32,
}

impl Live {
    /// Returns whether this Connection still has to be journaled. One that
    /// already has a lineage, such as an earlier public one, keeps it.
    fn keep_unlisted(&mut self, row: Lineage) -> bool {
        if self.terminal
            || self.lineage.contains_key(&row.connection_id)
            || self.unlisted_connections.contains_key(&row.connection_id)
        {
            return false;
        }
        self.unlisted_connections
            .insert(row.connection_id.clone(), row);
        true
    }

    fn kept(&mut self, seq: i64) {
        self.published_through = seq;
        self.refused = 0;
    }

    /// The movement itself proves the old connection retired. Preserve
    /// its lineage for history and never infer a Ready successor from it.
    fn retire_predecessor(&mut self, source: &str, participant: &str, epoch: u64) {
        if let Some(row) = self.lineage.get_mut(source) {
            if row.participant_id == participant
                && row.membership_epoch == epoch
                && row.state == "ready"
            {
                row.state = "retired".into();
                self.awaiting_flow.remove(source);
            }
        }
    }

    fn ready_successor(
        &mut self,
        source: &str,
        participant: &str,
        epoch: u64,
        target: replacement::Ready,
        registration: Option<(ConnectionId, u64)>,
    ) {
        let id = target.connection;
        if let Some((runtime, registered)) = registration {
            self.public_connections
                .insert(runtime.as_str().into(), id.clone());
            if !self.flows.get(runtime.as_str()).is_some_and(|flow| {
                flow.generation == registered
                    && flow.physical == target.generation
                    && flow.connection.connid == id
                    && flow.connection.participant_id == participant
                    && flow.epoch == epoch
            }) {
                self.awaiting_flow.insert(id.clone(), (runtime, registered));
            }
        }
        self.lineage.insert(
            id.clone(),
            Lineage {
                connection_id: id,
                participant_id: participant.into(),
                membership_epoch: epoch,
                generation: target.generation,
                replaces: Some(source.into()),
                state: "ready".into(),
            },
        );
    }

    pub(super) fn remember(&mut self, event: &Published) {
        // Also wake for internal lineage receipts that have no wire audience.
        // The reader takes the receipt fence before inspecting the publication.
        #[cfg(feature = "test-support")]
        self.receipt_changed.notify_waiters();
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
    pub(super) fn check_departed(&self) -> Result<(), Refusal> {
        if self.joined.is_empty() {
            Ok(())
        } else {
            Err(Refusal::Conflict)
        }
    }
    pub(super) fn retire(&mut self) {
        self.terminal = true;
        self.grace = None;
        self.public_connections.clear();
        self.awaiting_flow.clear();
        self.flows.clear();
        self.telephone_rights.clear();
        self.rights_wait = None;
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
    /// Observations the journal provably did not keep, oldest attempt first.
    /// Each waits for a commit newer than its own attempt.
    unsaved: BTreeSet<(u64, String)>,
}

/// A passing fault may be the last write of a quiet installation. Repeat
/// this often at once, then wait for the writer to commit again.
const PROMPT_REPEATS: u32 = 3;

impl Queue {
    /// The flow is still live, so another attempt observes it again. Neither
    /// media nor its owner has to act for that.
    fn refuse(&mut self, sid: &str, before: u64) {
        let Some(live) = self.sessions.get_mut(sid) else {
            return;
        };
        live.refused = live.refused.saturating_add(1);
        if live.refused <= PROMPT_REPEATS {
            self.dirty(sid);
        } else {
            self.unsaved.insert((before, sid.into()));
        }
    }

    fn resume_topology(&mut self, sid: &str, revision: u64, wake: &Notify) {
        let Some(live) = self.sessions.get_mut(sid) else {
            return;
        };
        if !live.terminal
            && live
                .deferred_topology
                .is_some_and(|needed| needed <= revision)
        {
            live.deferred_topology = None;
            self.dirty(sid);
            wake.notify_one();
        }
    }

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
    writes: OnceLock<Arc<WriteProgress>>,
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
        // The record may be cut before the journal has the newest rows.
        let unwritten = live
            .unlisted_connections
            .iter()
            .filter(|(id, _)| !live.lineage.contains_key(*id))
            .map(|(_, entry)| entry);
        live.lineage
            .values()
            .chain(unwritten)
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
        let mut replaces =
            replaces.and_then(|previous| session.public_connections.get(&previous).cloned());
        if let Some((runtime, registered)) = session.awaiting_flow.get(origin.connection_id()) {
            let Some(row) = session.lineage.get(origin.connection_id()) else {
                return;
            };
            if runtime.as_str() != observation.runtime_connection_id
                || *registered != generation
                || row.generation != observation.generation
                || row.participant_id != origin.participant_id()
                || row.membership_epoch != origin.membership_epoch()
                || (replaces.is_some() && replaces != row.replaces)
            {
                return;
            }
            replaces.clone_from(&row.replaces);
            session.awaiting_flow.remove(origin.connection_id());
        }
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
        // Lineage may already cover this flow. In that order there is no
        // later receipt to wake the observer of the combined condition.
        #[cfg(feature = "test-support")]
        session.receipt_changed.notify_waiters();
        q.dirty(sid);
        events.wake.notify_one();
    }
    /// A private consultation reached this Connection's audio. Its lineage is
    /// kept for the finished record, where only its own Participant sees it.
    /// It never opens an appearance or ends a reconnect deadline.
    pub(crate) fn consulted(&self, origin: &connect_store::NativeMediaOrigin) {
        self.keep_unlisted(origin.session_id(), origin_row(origin, "private"));
    }
    /// The same for a phone that was called for the private consultation.
    pub(crate) fn consulted_phone(&self, call: &connect_store::InitialTelephoneOrigin) {
        let source = call.source();
        self.keep_unlisted(
            &source.session_id,
            Lineage {
                connection_id: call.connection_id().into(),
                participant_id: source.target.participant_id.clone(),
                membership_epoch: source.target.membership_epoch,
                // A placed call keeps its first generation.
                generation: 1,
                replaces: None,
                state: "private".into(),
            },
        );
    }
    /// A public Connection was attached. The finished record names it even if
    /// it only ever listened. This alone writes nothing: the row travels with
    /// the Session's next lineage fact, and the first flow replaces it.
    pub(crate) fn attached(&self, origin: &connect_store::NativeMediaOrigin) {
        self.keep_unlisted(origin.session_id(), origin_row(origin, "attached"));
    }
    fn keep_unlisted(&self, sid: &str, row: Lineage) {
        let Some(events) = self.events.get() else {
            return;
        };
        let mut queue = events.lock();
        let Some(live) = queue.sessions.get_mut(sid) else {
            return;
        };
        let private = row.state == "private";
        if live.keep_unlisted(row) && private {
            queue.dirty(sid);
            events.wake.notify_one();
        }
    }
    pub(crate) fn disconnected(&self, sid: &str, connection: &ConnectionId, generation: u64) {
        let Some(events) = self.events.get() else {
            return;
        };
        let mut q = events.lock();
        let Some(session) = q.sessions.get_mut(sid) else {
            return;
        };
        if let Some(public) = session.public_connections.get(connection.as_str()) {
            if session
                .awaiting_flow
                .get(public)
                .is_some_and(|(runtime, registered)| {
                    runtime == connection && *registered == generation
                })
            {
                session.awaiting_flow.remove(public);
                session.generation += 1;
            }
        }
        if session
            .flows
            .get(connection.as_str())
            .is_some_and(|f| f.generation == generation)
        {
            session.flows.remove(connection.as_str());
            session.telephone_rights.remove(connection.as_str());
            session.generation += 1;
            #[cfg(feature = "test-support")]
            session.receipt_changed.notify_waiters();
        }
        q.dirty(sid);
        events.wake.notify_one();
    }
    /// The owner has applied a physical cut. Any earlier observation must
    /// finish before its settlement or be discarded by the existing commit
    /// guard. A fresh snapshot requires the new projected topology revision.
    pub(crate) fn invalidate_before_cut_receipt(&self, sid: &str) {
        if let Some(events) = self.events.get() {
            if let Some(live) = events.lock().sessions.get_mut(sid) {
                live.generation += 1;
            }
        }
    }

    pub(in crate::session_runtime::membership_journal) fn project_cut(
        &self,
        sid: &str,
        source: &str,
        participant: &str,
        epoch: u64,
        revision: u64,
        successor: Option<(replacement::Ready, Option<(ConnectionId, u64)>)>,
    ) {
        let Some(events) = self.events.get() else {
            return;
        };
        let mut queue = events.lock();
        let Some(live) = queue.sessions.get_mut(sid) else {
            return;
        };
        live.retire_predecessor(source, participant, epoch);
        if let Some(cuts) = &mut live.cuts_during_receipt {
            cuts.push((source.into(), participant.into(), epoch));
        }
        if let Some((target, registration)) = successor {
            live.ready_successor(source, participant, epoch, target, registration);
            // Invalidate a snapshot captured between topology projection and
            // this fold. Physical retirement may already have signalled.
            live.generation += 1;
            queue.dirty(sid);
            events.wake.notify_one();
        }
        queue.resume_topology(sid, revision, &events.wake);
    }

    /// The end of this Session belongs to one task now. False if it already
    /// did, or if the Session has ended.
    fn claim_own_end(&self, sid: &str) -> bool {
        self.events.get().is_some_and(|events| {
            let mut queue = events.lock();
            queue
                .sessions
                .get_mut(sid)
                .is_some_and(|live| !live.terminal && !std::mem::replace(&mut live.own_end, true))
        })
    }

    /// Invalidate every pre-fence snapshot at the commit guard. Physical
    /// disconnect still owns resource release and its exact registration.
    pub(crate) fn fence_observations(&self, sid: &str) {
        let Some(events) = self.events.get() else {
            return;
        };
        let mut queue = events.lock();
        let Some(live) = queue.sessions.get_mut(sid) else {
            return;
        };
        live.generation += 1;
        queue.dirty(sid);
        drop(queue);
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

    /// Look again at every Session of this conversation.
    pub(crate) fn signal_all(&self, directory: &Arc<Directory>) {
        let sessions: Vec<_> = match self.index.lock() {
            Ok(index) => index
                .sessions
                .iter()
                .filter(|(_, session)| {
                    session
                        .directory
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, directory))
                })
                .map(|(sid, _)| sid.clone())
                .collect(),
            Err(_) => return,
        };
        for sid in sessions {
            self.signal(&sid);
        }
    }

    pub(crate) async fn next_session(&self) -> Option<String> {
        let events = self.events.get()?;
        loop {
            let (at, parked) = {
                let mut q = events.lock();
                if let Some(sid) = q.ready.pop_first() {
                    return Some(sid);
                }
                let at = match q.deadlines.first().cloned() {
                    Some((at, sid)) if at <= Instant::now() => {
                        q.unschedule(&sid);
                        return Some(sid);
                    }
                    deadline => deadline.map(|d| d.0),
                };
                (at, q.unsaved.first().map(|(before, _)| *before))
            };
            let deadline = async {
                match at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            let saved = async {
                match parked.zip(events.writes.get()) {
                    Some((before, writes)) => writes.after(before).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = events.wake.notified() => {},
                _ = deadline => {},
                // One attempt for one commit. Its own success is the commit
                // that wakes the next, so a broken journal is never stormed.
                () = saved => {
                    let mut q = events.lock();
                    if let Some((_, sid)) = q.unsaved.pop_first() {
                        q.dirty(&sid);
                    }
                },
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
    // A later End addresses everyone whose epoch is still open, including
    // former participants. Reserve a departure for every invitation that
    // could become public and every already published, unpaired appearance.
    // The candidate is a preview only. Recovery and shrinking operations
    // must still be able to fold older, larger rosters.
    pub(in crate::session_runtime::membership_journal) fn reserve_end(
        &self,
        directory: &Directory,
        roster: &SessionMembership,
        proposed: &[SessionMember],
        view: &SessionSnapshot,
        observations: &[Published],
    ) -> Result<(), Refusal> {
        let mut audience = BTreeMap::new();
        let mut appearances = self
            .events
            .get()
            .and_then(|events| {
                events
                    .lock()
                    .sessions
                    .get(&view.id)
                    .map(|live| live.joined.clone())
            })
            .unwrap_or_default();
        for event in observations {
            if let JournalData::SessionParticipantLeft(left) = &event.data {
                if appearances.get(&left.participant_id) == Some(&left.membership_epoch) {
                    appearances.remove(&left.participant_id);
                }
            }
        }
        let staged = proposed
            .iter()
            .map(|grant| grant.participant.as_str())
            .collect::<BTreeSet<_>>();
        for (id, presence) in roster.presences() {
            // A validated invitation may replace an older appearance
            // of this participant. Count only the resulting grant.
            if staged.contains(id.as_str())
                || presence.state == PresenceState::Removed
                || presence.epoch <= roster.closed_epoch(id)
            {
                continue;
            }
            let member = directory.member(presence.identity.as_str())?;
            if member.participant != id.as_str() || member.epoch != presence.epoch {
                return Err(Refusal::StaleEpoch);
            }
            audience.insert(member.principal, member);
            if matches!(
                presence.state,
                PresenceState::Accepted | PresenceState::Invited
            ) {
                appearances.insert(member.participant.clone(), member.epoch);
            }
        }
        for grant in proposed {
            let member = directory.member(grant.identity.as_str())?;
            if member.participant != grant.participant.as_str() || member.epoch != grant.epoch {
                return Err(Refusal::StaleEpoch);
            }
            audience.insert(member.principal, member);
            appearances.insert(member.participant.clone(), member.epoch);
        }
        let shared = directory
            .history
            .get(&view.id)
            .into_iter()
            .flatten()
            .filter(|reader| !audience.contains_key(&reader.principal))
            .map(|reader| reader.principal)
            .collect::<BTreeSet<_>>();
        let deliveries = audience
            .len()
            .saturating_mul(appearances.len() + 1)
            .saturating_add(shared.len());
        end_attempt::capacity(appearances.len(), deliveries, true, 0)?;
        let Some((pid, _)) = appearances.iter().max_by_key(|(id, _)| id.len()) else {
            return Ok(());
        };

        // The two appends have different limits on the same departures.
        // The issue carries JSON strings. Settlement carries a whole fact
        // per Left, including its mutation ID and every addressed delivery.
        // Measure one wide representative with the real encoder. Allocating
        // or encoding the full Cartesian product on every join is unnecessary.
        let mut snapshot = view.clone();
        snapshot.revision = u64::MAX;
        snapshot.topology_revision = i64::MAX as u64;
        snapshot.updated_at = i64::MAX;
        let departure = Published {
            members: audience.into_values().cloned().collect(),
            data: JournalData::SessionParticipantLeft(SessionParticipantLeft {
                fact_id: format!("spf_{}", "f".repeat(32)),
                session: snapshot,
                participant_id: pid.clone(),
                membership_epoch: u64::MAX,
                left_at: i64::MAX,
                reason: Departure::Ended.reason().into(),
            }),
            terminal: false,
            loss_deadline_ms: None,
            retention: None,
            lineage: Vec::new(),
        };
        let row = departure.seal(
            [directory.tenant_k, directory.conversation_k, 1],
            1,
            i64::MAX,
        )?;
        let body = std::str::from_utf8(&row.body).map_err(|_| Refusal::InvalidRequest)?;
        let escaped = serde_json::to_vec(body)
            .map_err(|_| Refusal::InvalidRequest)?
            .len();
        let per_left = row.append_bytes().max(escaped.saturating_add(1));
        let shared_bytes = serde_json::to_string(&directory.history.get(&view.id))
            .map_err(|_| Refusal::InvalidRequest)?;
        let shared_bytes = serde_json::to_vec(&shared_bytes)
            .map_err(|_| Refusal::InvalidRequest)?
            .len();
        // Allow another addressed envelope for the parent and reserve room
        // for both the command and a paired Task. freeze and issue_bound
        // check the actual command, witnesses, effects and release legs.
        let metadata = 2 * connect_protocol::tasks::TASK_CONTEXT_BYTES;
        let bytes = per_left
            .saturating_mul(appearances.len() + 1)
            .saturating_add(shared_bytes)
            .saturating_add(shared.len().saturating_mul(32))
            .saturating_add(metadata);
        end_attempt::capacity(appearances.len(), deliveries, true, bytes)
    }

    // Installing a physical owner moves committed appearances into its
    // event queue. A standalone writer keeps them in the restored index.
    // Preparing and publishing End must always use the same location.
    fn with_appearances<T>(
        &self,
        sid: &str,
        use_live: impl FnOnce(&mut Live) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        if let Some(events) = self.events.get() {
            let mut queue = events.lock();
            return use_live(queue.sessions.get_mut(sid).ok_or(Refusal::WrongScope)?);
        }
        let mut index = self.index.lock().map_err(|_| Refusal::Unavailable)?;
        let session = index.sessions.get_mut(sid).ok_or(Refusal::WrongScope)?;
        use_live(&mut session.replay)
    }

    // Session End holds the directory receipt permit. A lifecycle writer
    // cannot change the committed appearances until this decision publishes.
    // Never infer a join from an invitation, accepted roster or physical flow.
    pub(in crate::session_runtime::membership_journal) fn end_departures(
        &self,
        admission: &Admission,
        views: &projection::Views,
        request: &Request,
        intent: &connect_session_runtime::membership::Intent,
    ) -> Result<Vec<Published>, Refusal> {
        let sid = request.session_id.as_str();
        let appearances = self.with_appearances(sid, |live| {
            Ok(live
                .joined
                .iter()
                .map(|(pid, epoch)| {
                    let cause = live
                        .departures
                        .get(pid)
                        .filter(|(recorded, _)| recorded == epoch)
                        .map_or(Departure::Ended, |(_, cause)| *cause);
                    (pid.clone(), *epoch, cause)
                })
                .collect::<Vec<_>>())
        })?;
        if appearances.is_empty() {
            return Ok(Vec::new());
        }
        // Avoid constructing a quadratic audience that cannot fit even
        // before charging shared readers, Task effects and encoded bytes.
        end_attempt::capacity(
            appearances.len(),
            (appearances.len() + 1).saturating_mul(intent.audience.len()),
            false,
            0,
        )?;
        let view = views.session(sid).ok_or(Refusal::Unavailable)?;
        let audience = intent
            .audience
            .iter()
            .map(|id| admission.directory.member(id.as_str()).cloned())
            .collect::<Result<Vec<_>, _>>()?;
        appearances
            .into_iter()
            .map(|(pid, epoch, cause)| {
                let mut data = reconcile::Snapshot::left(
                    &view,
                    &pid,
                    epoch,
                    admission.occurred_ms / 1000,
                    cause,
                );
                if let JournalData::SessionParticipantLeft(left) = &mut data {
                    // A retry of a proven release must reproduce the signed prefix.
                    let id = serde_json::to_vec(&(
                        "session.end/left/v1",
                        admission.directory.tenant_k,
                        sid,
                        admission.actor.identity.as_str(),
                        &request.operation_id,
                        &pid,
                        epoch,
                    ))
                    .map_err(|_| Refusal::InvalidRequest)?;
                    left.fact_id = format!("spf_{}", hex::encode(&Sha256::digest(id)[..16]));
                }
                Ok(Published {
                    data,
                    members: audience.clone(),
                    terminal: false,
                    loss_deadline_ms: None,
                    retention: None,
                    lineage: Vec::new(),
                })
            })
            .collect()
    }

    pub(in crate::session_runtime::membership_journal) fn publish_end_departures(
        &self,
        sid: &str,
        departures: Vec<Published>,
        seq: i64,
    ) -> Result<(), Refusal> {
        if departures.is_empty() {
            return Ok(());
        }
        self.with_appearances(sid, |live| {
            for event in &departures {
                event.fold(live)?;
            }
            live.check_departed()?;
            live.published_through = seq - 1;
            Ok(())
        })?;
        if let Some(events) = self.events.get() {
            for event in departures {
                events.announce(event);
            }
        }
        Ok(())
    }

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
        (event.terminal == live.terminal
            || matches!(&event.data, JournalData::SessionParticipantLeft(_)))
            && live.get(id).is_some_and(|stored| stored.data == event.data)
    }
}

#[cfg(feature = "test-support")]
impl crate::Service {
    /// Arm before an SDK read. Only a transient busy result may wait on this
    /// hint and reissue the same read under fresh authority and its original deadline.
    pub fn journal_change_for_test(&self) -> impl std::future::Future<Output = ()> + '_ {
        self.changed.notified()
    }

    /// A Conversation command may return before the Session owner joins its
    /// withdrawal. Wait for the newly installed provisioning generation,
    /// never for a refused operation.get to become readable.
    pub async fn session_withdrawal_projected_for_test(
        &self,
        conversation: &str,
        sid: &str,
        removed: &str,
        revision: u64,
    ) -> Option<()> {
        let runtime = self.canonical_runtime.get()?;
        let writer = runtime.session_owner.get()?.membership.get()?;
        loop {
            let changed = self.journal_change_for_test();
            let dir = writer.delivery.directory(sid)?;
            let view = writer.views.session(sid)?;
            if dir.propagation_failed.load(MemoryOrder::Acquire)
                || dir.conversation.as_str() != conversation
                || view.conversation_id != conversation
            {
                return None;
            }
            if view.topology_revision >= revision
                && dir
                    .provisioning
                    .as_ref()
                    .is_some_and(|p| p.current() && p.resolve(removed).is_err())
            {
                return Some(());
            }
            tokio::select! {
                _ = changed => {},
                _ = runtime.stop.cancelled() => return None,
            }
        }
    }

    /// Inspect one installed owner after the confirmed lineage covers every
    /// physical observation. Never consume the lifecycle worker's wake.
    pub async fn session_activation_for_test(
        &self,
        conversation: &str,
        sid: &str,
        minimum_flows: usize,
    ) -> Option<(
        SessionSnapshot,
        Vec<SessionActiveConnection>,
        Option<SessionStarted>,
    )> {
        let runtime = self.canonical_runtime.get()?;
        let writer = runtime.session_owner.get()?.membership.get()?;
        let events = writer.delivery.events.get()?;
        loop {
            let changed = {
                let directory = writer.delivery.directory(sid)?;
                let _published = directory.receipts.read().await;
                let view = writer.views.session(sid)?;
                if view.conversation_id != conversation
                    || directory.conversation.as_str() != conversation
                    || directory.propagation_failed.load(MemoryOrder::Acquire)
                {
                    return None;
                }
                let queue = events.lock();
                let live = queue.sessions.get(sid)?;
                let covered = live.flows.values().all(|flow| {
                    live.lineage
                        .get(&flow.connection.connid)
                        .is_some_and(|row| {
                            row.state == "ready"
                                && row.participant_id == flow.connection.participant_id
                                && row.membership_epoch == flow.epoch
                                && row.generation == flow.physical
                        })
                });
                if live.terminal || (covered && live.flows.len() >= minimum_flows) {
                    let mut flows = live
                        .flows
                        .values()
                        .map(|f| f.connection.clone())
                        .collect::<Vec<_>>();
                    flows.sort_by(|a, b| a.connid.cmp(&b.connid));
                    let started = match live.started_event.as_deref().map(|hint| &hint.data) {
                        Some(JournalData::SessionStarted(value)) if live.started => {
                            Some(value.clone())
                        }
                        None if !live.started => None,
                        _ => return None,
                    };
                    return Some((view, flows, started));
                }
                // Register while the predicate and publication share the same
                // lock. Release all owner guards before sleeping.
                live.receipt_changed.clone().notified_owned()
            };
            changed.await;
        }
    }
}
