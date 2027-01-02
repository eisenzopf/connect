//! One coalesced owner wake covers roster commits, connection observations
//! and the exact grace deadline. Never discover work by scanning SQLite.
use super::*;
use connect_durable::session_journal::{MAX_DELIVERIES, MAX_FACTS};
use connect_session_runtime::membership::{Phase as RosterPhase, INTERRUPTED};
use serde_json::json;

impl DeliveryIndex {
    pub(crate) fn deadline(&self, sid: &str) -> Option<i64> {
        self.events
            .get()?
            .lock()
            .sessions
            .get(sid)?
            .grace
            .map(|(_, wall)| wall)
    }
}

/// What fenced the Session, so that only the same end can finish it.
pub(super) enum Fenced {
    Grace(GraceTimer),
    Interrupted(Interruption),
    /// The server could not give a call back after a private consultation.
    Failed,
}

struct Accepted {
    epoch: u64,
    role: String,
    display_name: String,
}

impl Directory {
    /// Only the current directory can supply a name for a new appearance.
    /// A historical appearance keeps the label in its committed body.
    pub(super) fn joined_label(&self, member: &Member) -> Result<&str, Refusal> {
        let current = self.member(&member.participant)?;
        if !current.same_appearance(member) {
            return Err(Refusal::StaleEpoch);
        }
        Ok(self
            .display_names
            .get(&current.participant)
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(&current.identity))
    }
}

impl Accepted {
    fn from_member(directory: &Directory, member: &Member, role: &str) -> Result<Self, Refusal> {
        Ok(Self {
            epoch: member.epoch,
            role: role.into(),
            display_name: directory.joined_label(member)?.to_owned(),
        })
    }
}

pub(super) struct Snapshot {
    members: Vec<Member>,
    accepted: BTreeMap<String, Accepted>,
    actor: i64,
    timer: Option<GraceTimer>,
    flows: Vec<Arc<Flow>>,
    previous: BTreeMap<String, u64>,
    departures: BTreeMap<String, (u64, Departure)>,
    held: BTreeSet<String>,
    started: bool,
    generation: u64,
    /// The server ended this Session itself and every connection is gone.
    failed: bool,
    /// The rights of every called phone among `flows`.
    rights: Vec<Arc<dyn connect_store::RuntimeTelephoneRights>>,
    /// Every called phone among `flows` held its rights when the owner
    /// looked, in that same turn. A Session does not start beside a phone
    /// whose rights are withdrawn or unknown, whoever else has noticed.
    rights_stand: bool,
}

/// One wait for the next publication of a called phone's rights. It ends
/// with the Session's record of that phone.
pub(super) struct RightsWait(tokio::task::AbortHandle);
impl Drop for RightsWait {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn capabilities(flows: &[Arc<Flow>]) -> Value {
    let Some(first) = flows.first() else {
        return json!({});
    };
    if flows.iter().all(|f| f.capabilities == first.capabilities) {
        return first.capabilities.clone();
    }
    let mut common = first.capabilities.as_object().cloned().unwrap_or_default();
    common.retain(|k, v| {
        if let Some(values) = v.as_array_mut() {
            values.retain(|value| {
                flows.iter().all(|f| {
                    f.capabilities
                        .get(k)
                        .and_then(Value::as_array)
                        .is_some_and(|all| all.contains(value))
                })
            });
            true
        } else {
            flows.iter().all(|f| f.capabilities.get(k) == Some(v))
        }
    });
    common.insert(
        "connections".into(),
        json!(flows
            .iter()
            .map(|f| json!({
                "connid":f.connection.connid,"capabilities":f.capabilities
            }))
            .collect::<Vec<_>>()),
    );
    Value::Object(common)
}

/// The observation that completed this set names its own transition. Native
/// engines report flow; browsers and phones report a ready public connection.
fn start_event(flows: &[Arc<Flow>]) -> Event {
    let last = flows.iter().max_by_key(|flow| flow.at);
    match last.map(|flow| flow.connection.transport.as_str()) {
        Some("quic" | "webtransport") | None => Event::NativeFlowObserved,
        Some(_) => Event::PublicConnectionReady,
    }
}

impl Snapshot {
    fn cause(&self, pid: &str, epoch: u64) -> Option<Departure> {
        self.departures
            .get(pid)
            .filter(|(recorded, _)| *recorded == epoch)
            .map(|(_, cause)| *cause)
    }

    pub(super) fn left(
        view: &SessionSnapshot,
        pid: &str,
        epoch: u64,
        now: i64,
        cause: Departure,
    ) -> JournalData {
        JournalData::SessionParticipantLeft(SessionParticipantLeft {
            fact_id: format!("spf_{}", uuid::Uuid::new_v4().simple()),
            session: view.clone(),
            participant_id: pid.into(),
            membership_epoch: epoch,
            left_at: now,
            reason: cause.reason().into(),
        })
    }

    // A departure closes one public appearance. Its subject may already
    // have left the Session when the worker seals the fact. Keep that exact
    // Conversation member in the audience of their own departure only.
    // observe() has excluded revoked, removed and stale directory entries.
    fn departure_members(&self, pid: &str, epoch: u64) -> Vec<Member> {
        self.members
            .iter()
            .filter(|member| {
                if member.participant == pid {
                    member.epoch == epoch
                } else {
                    self.accepted
                        .get(&member.participant)
                        .is_some_and(|a| a.epoch == member.epoch)
                }
            })
            .cloned()
            .collect()
    }

    fn expired(&self, view: &SessionSnapshot, live: &Live, now: i64) -> Vec<Published> {
        let mut losses = Vec::new();
        for (pid, epoch) in &live.joined {
            let reason = live
                .departures
                .get(pid)
                .filter(|(recorded, _)| recorded == epoch)
                .map_or(Departure::Disconnected, |(_, cause)| *cause);
            losses.push(Published {
                members: self.departure_members(pid, *epoch),
                terminal: false,
                loss_deadline_ms: None,
                retention: None,
                lineage: Vec::new(),
                data: Self::left(view, pid, *epoch, now / 1000, reason),
            });
        }
        losses
    }

    pub(super) fn changes(
        &self,
        view: &SessionSnapshot,
        at: i64,
    ) -> Result<Vec<Published>, Refusal> {
        let members = self
            .members
            .iter()
            .filter(|m| {
                self.accepted
                    .get(&m.participant)
                    .is_some_and(|p| p.epoch == m.epoch)
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut out = Vec::new();
        let mut push = |data| {
            out.push(Published {
                members: match &data {
                    JournalData::SessionParticipantLeft(v) => {
                        self.departure_members(&v.participant_id, v.membership_epoch)
                    }
                    _ => members.clone(),
                },
                terminal: false,
                loss_deadline_ms: None,
                retention: None,
                lineage: Vec::new(),
                data,
            })
        };
        let now = at / 1000;
        let by_participant = self
            .flows
            .iter()
            .filter(|f| {
                self.accepted
                    .get(&f.connection.participant_id)
                    .is_some_and(|p| p.epoch == f.epoch)
            })
            .map(|f| (&f.connection.participant_id, f))
            .collect::<BTreeMap<_, _>>();
        for (id, epoch) in &self.previous {
            let cause = self.cause(id, *epoch);
            // An explicit roster command closes the old appearance even
            // if that PID re-entered before the coalesced worker ran.
            if cause.is_none_or(|c| c == Departure::Ended) && self.held.contains(id) {
                continue;
            }
            if cause.is_none()
                && (by_participant.get(id).is_some_and(|f| f.epoch == *epoch)
                    || (self.timer.is_some()
                        && self.accepted.get(id).is_some_and(|m| m.epoch == *epoch)))
            {
                continue;
            }
            push(Self::left(
                view,
                id,
                *epoch,
                now,
                cause.unwrap_or(Departure::Disconnected),
            ));
        }
        for m in &members {
            let Some(flow) = by_participant.get(&m.participant) else {
                continue;
            };
            if self.previous.get(&m.participant) == Some(&m.epoch)
                && self
                    .cause(&m.participant, m.epoch)
                    .is_none_or(|c| c == Departure::Ended && self.held.contains(&m.participant))
            {
                continue;
            }
            let participant = SessionJoinedParticipant {
                participant_id: m.participant.clone(),
                identity_id: m.identity.clone(),
                kind: m.kind.clone(),
                role: self.accepted[&m.participant].role.clone(),
                display_name: self.accepted[&m.participant].display_name.clone(),
                joined_at: flow.at / 1000,
            };
            push(JournalData::SessionParticipantJoined(
                SessionParticipantJoined {
                    fact_id: format!("spf_{}", uuid::Uuid::new_v4().simple()),
                    session: view.clone(),
                    membership_epoch: m.epoch,
                    participant,
                    via_connection: flow.connection.connid.clone(),
                },
            ));
        }
        let accepted_ready = !members.is_empty()
            && members
                .iter()
                .all(|m| by_participant.contains_key(&m.participant));
        let guards = GuardValues {
            event_custody_matches_fact_custody: !self.started
                && matches!(view.state.as_str(), "accepted" | "ready"),
            event_binding_matches_fact_binding: members.len() == self.accepted.len()
                && !self.flows.is_empty(),
            fact_all_accepted_ready: accepted_ready && self.rights_stand,
            ..Default::default()
        };
        if let Ok((_, row)) = step(
            State {
                session_engagement: SessionEngagement::Negotiating,
                ..Default::default()
            },
            start_event(&self.flows),
            &guards,
        ) {
            if row.effects != [connect_orchestration::Effect::JournalStartSessionIfAbsent] {
                return Err(Refusal::WrongState);
            }
            if self.flows.len() > 256 || members.len() > 256 {
                return Err(Refusal::Capacity);
            }
            let mut session = view.clone();
            session.revision = session.revision.saturating_add(1);
            session.updated_at = now;
            session.state = "active".into();
            push(JournalData::SessionStarted(SessionStarted {
                session,
                started_at: now,
                participants_present: members.iter().map(|m| m.participant.clone()).collect(),
                active_connections: self.flows.iter().map(|f| f.connection.clone()).collect(),
                negotiated_capabilities: capabilities(&self.flows),
            }));
        }
        Ok(out)
    }
}

impl Live {
    pub(super) fn lineage_changes(&self, flows: &[Arc<Flow>]) -> Vec<Lineage> {
        let mut rows = Vec::new();
        let mut present = BTreeSet::new();
        for f in flows {
            let id = &f.connection.connid;
            present.insert(id);
            let next = Lineage {
                connection_id: id.clone(),
                participant_id: f.connection.participant_id.clone(),
                membership_epoch: f.epoch,
                generation: f.physical,
                replaces: f.replaces.clone(),
                state: "ready".into(),
            };
            if self.lineage.get(id) != Some(&next) {
                rows.push(next);
            }
        }
        for (id, entry) in &self.lineage {
            if entry.state == "ready"
                && !present.contains(id)
                && !self.awaiting_flow.contains_key(id)
            {
                rows.push(Lineage {
                    state: "retired".into(),
                    ..entry.clone()
                });
            }
        }
        let unlisted: Vec<_> = self
            .unlisted_connections
            .iter()
            .filter(|(id, _)| !self.lineage.contains_key(*id) && !present.contains(id))
            .map(|(_, entry)| entry.clone())
            .collect();
        // A Connection that was only attached never causes a write.
        if !rows.is_empty() || unlisted.iter().any(|row| row.state == "private") {
            rows.extend(unlisted);
        }
        rows
    }
}

impl Writer {
    pub(super) fn observe(
        &self,
        events: &Events,
        directory: &Directory,
        slot: SlotRef,
        view: &SessionSnapshot,
        now: i64,
    ) -> Result<Option<Snapshot>, Refusal> {
        let sid = &view.id;
        let mut deferred = None;
        let mut snapshot = self.runtime.read_membership_with_session(slot, |m, s| {
            if m.phase() != RosterPhase::Accepted {
                return Ok(None);
            }
            if m.conversation() != &directory.conversation || m.revision() < view.topology_revision
            {
                return Err(Refusal::WrongScope);
            }
            if m.revision() > view.topology_revision {
                deferred = Some(m.revision());
                return Ok(None);
            }
            let mut accepted = BTreeMap::new();
            let mut members = Vec::new();
            let mut actor = None;
            for (id, p) in m.presences() {
                let Ok(member) = directory.member(p.identity.as_str()) else {
                    continue;
                };
                if member.participant != id.as_str() || member.epoch != p.epoch {
                    continue;
                }
                actor = Some(actor.map_or(member.principal, |old: i64| old.min(member.principal)));
                if p.state == PresenceState::Removed
                    || directory.active_member(&member.identity).is_err()
                {
                    continue;
                }
                if p.state == PresenceState::Accepted {
                    accepted.insert(
                        member.participant.clone(),
                        Accepted::from_member(directory, member, p.role.as_str())?,
                    );
                }
                members.push(member.clone());
            }
            members.sort_by(|a, b| a.participant.cmp(&b.participant));
            let mut state = Snapshot {
                held: BTreeSet::new(),
                members,
                actor: actor.unwrap_or_default(),
                accepted,
                timer: m.grace_timer().cloned(),
                flows: Vec::new(),
                previous: BTreeMap::new(),
                departures: BTreeMap::new(),
                started: false,
                generation: 0,
                failed: s.member_session_failing() && s.can_release(),
                rights: Vec::new(),
                rights_stand: true,
            };
            let mut queue = events.lock();
            let live = queue.sessions.get_mut(sid).ok_or(Refusal::Unavailable)?;
            // A disconnect can win before the Finish is folded. Check the
            // exact installed attachment under this same owner turn. Merely
            // waiting for the first packet is neither loss nor active flow.
            live.awaiting_flow.retain(|public, (runtime, registered)| {
                live.lineage.get(public).is_some_and(|row| {
                    s.attachment(runtime).is_some_and(|a| {
                        a.generation >= *registered
                            && a.membership_epoch == row.membership_epoch
                            && a.participant.as_str() == row.participant_id
                            && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                    })
                })
            });
            live.flows.retain(|runtime, f| {
                let (Ok(id), Ok(p)) = (
                    ConnectionId::new(runtime),
                    ParticipantId::new(&f.connection.participant_id),
                ) else {
                    return false;
                };
                f.expires > now / 1000
                    && state
                        .accepted
                        .get(p.as_str())
                        .is_some_and(|current| current.epoch == f.epoch)
                    && s.public_devices(&p) > 0
                    && s.attachment(&id).is_some_and(|a| {
                        a.generation == f.generation
                            && a.membership_epoch == f.epoch
                            && a.participant == p
                    })
            });
            live.telephone_rights
                .retain(|runtime, _| live.flows.contains_key(runtime));
            if live.telephone_rights.is_empty() || live.started {
                live.rights_wait = None;
            }
            state.rights = live.telephone_rights.values().cloned().collect();
            // Memory only: no storage, and no lock that a writer can hold.
            state.rights_stand = state.rights.iter().all(|rights| rights.current());
            state.flows.extend(live.flows.values().cloned());
            state
                .flows
                .sort_by(|a, b| a.connection.connid.cmp(&b.connection.connid));
            // A pending replacement can preserve an appearance, but cannot
            // manufacture a first flow or satisfy Session activation.
            for (pid, epoch) in &live.joined {
                if state.accepted.contains_key(pid)
                    && state
                        .members
                        .iter()
                        .any(|m| m.participant == *pid && m.epoch == *epoch)
                    && (live
                        .ending
                        .values()
                        .any(|f| f.connection.participant_id == *pid && f.epoch == *epoch)
                        || ParticipantId::new(pid).is_ok_and(|id| {
                            s.has_public_appearance(&id)
                                && !state.flows.iter().any(|f| {
                                    f.connection.participant_id == *pid && f.epoch == *epoch
                                })
                        }))
                {
                    state.held.insert(pid.clone());
                }
            }
            state.previous = live.joined.clone();
            state.departures = live.departures.clone();
            state.started = live.started;
            state.generation = live.generation;
            Ok(Some(state))
        })??;
        // The directory knows only who is in the conversation now.
        if let Some(snapshot) = snapshot.as_mut().filter(|s| s.actor == 0) {
            snapshot.actor = self.views.witness(sid)?;
        }
        if let Some(needed) = deferred {
            // Register, release the queue, then reread. Publication can
            // race either side of registration without losing a wake.
            {
                let mut q = events.lock();
                let live = q.sessions.get_mut(sid).ok_or(Refusal::Unavailable)?;
                live.deferred_topology = Some(needed);
            }
            let projected = self.views.session(sid).ok_or(Refusal::WrongScope)?;
            events
                .lock()
                .resume_topology(sid, projected.topology_revision, &events.wake);
        }
        Ok(snapshot)
    }

    /// A start that waits for a called phone's rights is asked again at their
    /// next publication, refusal or withdrawal: an event, never a timer. A
    /// phone whose call is given up leaves the record by itself.
    fn observe_again_when_rights_change(
        &self,
        events: &Events,
        sid: &str,
        rights: &[Arc<dyn connect_store::RuntimeTelephoneRights>],
    ) {
        let mut queue = events.lock();
        let Some(live) = queue.sessions.get_mut(sid) else {
            return;
        };
        if live
            .rights_wait
            .as_ref()
            .is_some_and(|wait| !wait.0.is_finished())
        {
            return;
        }
        // Listen first, then read: a publication in between is not missed.
        let changes: Vec<_> = rights.iter().filter_map(|r| r.changed()).collect();
        if rights.iter().all(|r| r.current()) {
            live.rights_wait = None;
            queue.dirty(sid);
            events.wake.notify_one();
            return;
        }
        if changes.is_empty() {
            return;
        }
        let delivery = self.delivery.clone();
        let subject = sid.to_owned();
        let mut changes = changes;
        let task = tokio::spawn(async move {
            std::future::poll_fn(|cx| {
                if changes.iter_mut().any(|c| c.as_mut().poll(cx).is_ready()) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
            delivery.signal(&subject);
        });
        live.rights_wait = Some(RightsWait(task.abort_handle()));
    }

    pub(crate) async fn reconcile_session(
        &self,
        server: &Arc<Server>,
        sid: &str,
    ) -> Result<(), Refusal> {
        self.reconcile_with(server, sid, None).await
    }

    /// Record the end of a Session that the server fenced itself.
    /// Every refusal may be asked again: what is in the way passes.
    pub(super) async fn record_fenced(
        &self,
        server: &Arc<Server>,
        sid: &str,
        held: &Fenced,
    ) -> Result<(), Refusal> {
        self.reconcile_with(server, sid, Some(held)).await
    }

    async fn reconcile_with(
        &self,
        server: &Arc<Server>,
        sid: &str,
        fenced: Option<&Fenced>,
    ) -> Result<(), Refusal> {
        let events = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        let directory = self.delivery.directory(sid).ok_or(Refusal::WrongScope)?;
        let _published = self.host.publication();
        let turn = directory.receipts.write();
        #[cfg(feature = "test-support")]
        let turn = super::stop_probe::observe_writer(turn, events, sid);
        let _turn = turn.await;
        if directory.propagation_failed.load(MemoryOrder::Acquire)
            || directory.withdrawing.load(MemoryOrder::Acquire) != 0
        {
            return Err(Refusal::Forbidden);
        }
        if !self
            .delivery
            .directory(sid)
            .is_some_and(|current| Arc::ptr_eq(&directory, &current))
        {
            return Err(Refusal::StaleEpoch);
        }
        let view = self.views.session(sid).ok_or(Refusal::WrongScope)?;
        if view.conversation_id != directory.conversation.as_str() {
            return Err(Refusal::WrongScope);
        }
        if events.lock().sessions.get(sid).is_some_and(|s| s.terminal) {
            server.terminal_session(&view.conversation_id, sid);
            return Ok(());
        }
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session: SessionId::new(sid).map_err(|_| Refusal::WrongScope)?,
        };
        let slot = self
            .runtime
            .resolve(&key)
            .map_err(|_| Refusal::Unavailable)?;
        let now = chrono::Utc::now().timestamp_millis();
        if fenced.is_none()
            && events
                .lock()
                .sessions
                .get(sid)
                .is_some_and(|live| live.own_end)
        {
            // Something changed for this Session, and its end may wait for it.
            server.ask_recording(&own_end::record_key(sid));
            return Ok(());
        }
        let Some(snapshot) = self.observe(events, &directory, slot, &view, now)? else {
            return if fenced.is_some() {
                Err(Refusal::Unavailable)
            } else {
                Ok(())
            };
        };
        // A membership change is committed and this directory does not know it
        // yet. The change may be why a device is gone, so nothing is saved from
        // here. The next directory wakes this Session when it is installed.
        if fenced.is_none() && !directory.provisioned() {
            return Ok(());
        }
        if let Some(held) = fenced {
            self.end_media(server, &view).await?;
            if !directory.provisioned() {
                return Err(Refusal::Unavailable);
            }
            return self
                .record_own_end(server, &directory, slot, held, view, &snapshot)
                .await;
        }
        let mut changes = snapshot.changes(&view, now)?;
        if !snapshot.started && !snapshot.rights_stand {
            self.observe_again_when_rights_change(events, sid, &snapshot.rights);
        }
        let timer = snapshot.timer.as_ref().map(|t| t.at);
        let previous = events
            .lock()
            .sessions
            .get(sid)
            .ok_or(Refusal::WrongScope)?
            .grace;
        let changed = previous.map(|g| g.0) != timer;
        let deadline = timer.map(|at| {
            if let Some((_, wall)) = previous.filter(|(old, _)| *old == at) {
                wall
            } else {
                now.saturating_add((at as i64).saturating_sub(tick(self.clock) as i64))
            }
        });
        let lineage = {
            let queue = events.lock();
            let live = queue.sessions.get(sid).ok_or(Refusal::WrongScope)?;
            live.lineage_changes(&snapshot.flows)
        };
        if changed && deadline.is_some() || !lineage.is_empty() {
            if let Some(last) = changes.last_mut() {
                last.loss_deadline_ms = deadline;
                last.lineage = lineage;
            } else {
                // Additional devices and a last loss without a public
                // appearance have no SDK transition to dispatch.
                changes.push(Published {
                    members: Vec::new(),
                    loss_deadline_ms: deadline,
                    terminal: false,
                    retention: None,
                    lineage,
                    data: JournalData::SessionControl(view.clone()),
                });
            }
        }
        let maximum = MAX_FACTS
            .min(MAX_DELIVERIES / snapshot.members.len().max(1))
            .max(1);
        for batch in changes.chunks(maximum) {
            let append = |events| {
                self.append_observations(
                    &directory,
                    slot,
                    snapshot.generation,
                    snapshot.actor,
                    now,
                    events,
                )
            };
            if let Err(error) = append(batch.to_vec()).await {
                // An old oversized room can report an exit and a fresh
                // appearance in one wake. The refused join must not hold
                // its already earned departures hostage.
                if error == Refusal::Capacity {
                    let count = batch
                        .iter()
                        .take_while(|event| {
                            matches!(event.data, JournalData::SessionParticipantLeft(_))
                        })
                        .count();
                    if count > 0 && count < batch.len() {
                        append(batch[..count].to_vec()).await?;
                    }
                }
                return Err(error);
            }
        }
        {
            let mut q = events.lock();
            let live = q.sessions.get_mut(sid).ok_or(Refusal::WrongScope)?;
            if live.generation != snapshot.generation {
                return Ok(());
            }
            live.grace = timer.zip(deadline);
        }
        if changed {
            let address = self.runtime.membership_address(slot, &directory.owner)?;
            self.host.publish(&self.views, &directory, address[2])?;
        }
        if snapshot.failed {
            let failed = Fenced::Failed;
            return self
                .record_own_end(server, &directory, slot, &failed, view, &snapshot)
                .await;
        }
        let Some(timer) = snapshot.timer.as_ref() else {
            return Ok(());
        };
        let at = self.clock + Duration::from_millis(timer.at);
        if at > Instant::now() {
            events.arm(sid, at);
            return Ok(());
        }
        self.expire(server, slot, timer, sid)
    }

    /// Fence a Session that nobody came back to. Its own task joins the media
    /// and records the end, so neither a slow cleanup nor a refused save can
    /// lose the end or delay another call.
    fn expire(
        &self,
        server: &Arc<Server>,
        slot: SlotRef,
        timer: &GraceTimer,
        sid: &str,
    ) -> Result<(), Refusal> {
        let owner = server.session_owner.get().ok_or(Refusal::Unavailable)?;
        let events = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        let join = owner
            .turn(slot, |s| {
                if let Some(at) = s.pending_offer_deadline() {
                    events.arm(sid, self.clock + Duration::from_millis(at));
                    return (Ok(None), Vec::new());
                }
                match s.expire_member_grace(timer, false) {
                    Ok(effects) => (Ok(Some(owner.joins.fence(slot))), effects),
                    Err(Refusal::WrongState) => (Ok(None), Vec::new()),
                    Err(error) => (Err(error), Vec::new()),
                }
            })
            .map_err(|_| Refusal::Unavailable)??;
        if let Some(join) = join {
            // A fenced offer is still owned by the adapter until release. Only
            // a successful engine join and the release receipt can end it.
            server.record_own_end(sid, Fenced::Grace(timer.clone()), join);
        }
        Ok(())
    }

    /// Cut everyone off now, because the server could not give the call of a
    /// private consultation back (ORCH-CONSULT/isolation-failed and
    /// hold-end-failed). The ordinary reconciler records the end once every
    /// connection is gone. A Session that already ends keeps its own receipt.
    pub(crate) async fn end_failed_session(
        &self,
        server: &Arc<Server>,
        sid: &str,
    ) -> Result<(), Refusal> {
        let owner = server.session_owner.get().ok_or(Refusal::Unavailable)?;
        let events = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        let view = self.views.session(sid).ok_or(Refusal::WrongScope)?;
        let key = SessionKey {
            tenant: server.session_namespace.clone(),
            session: SessionId::new(sid).map_err(|_| Refusal::WrongScope)?,
        };
        let slot = owner.resolve(&key).map_err(|_| Refusal::Unavailable)?;
        let join = owner
            .turn(slot, |s| match s.fail_member_session() {
                Ok(effects) => (Some(owner.joins.fence(slot)), effects),
                Err(_) => (None, Vec::new()),
            })
            .map_err(|_| Refusal::Unavailable)?;
        let Some(join) = join else { return Ok(()) };
        self.join_physical(server, &view, join).await?;
        events.lock().dirty(sid);
        events.wake.notify_one();
        Ok(())
    }

    /// A fenced offer is still owned by the adapter until release. Only
    /// a successful engine join and the final release receipt can end it.
    async fn join_physical(
        &self,
        server: &Arc<Server>,
        view: &SessionSnapshot,
        join: crate::session_runtime::terminal::Release,
    ) -> Result<(), Refusal> {
        let physical = async {
            let (ended, released) = tokio::join!(self.end_media(server, view), join.joined());
            ended?;
            released.map_err(|_| Refusal::Unavailable)
        };
        tokio::time::timeout(Duration::from_secs(30), physical)
            .await
            .map_err(|_| Refusal::Unavailable)?
    }

    /// End what the engine and the Session's hosts still hold.
    pub(super) async fn end_media(
        &self,
        server: &Arc<Server>,
        view: &SessionSnapshot,
    ) -> Result<(), Refusal> {
        let id = rvoip_core::ids::SessionId::from_string(view.id.clone());
        let engine = async {
            #[cfg(feature = "test-support")]
            server.media.switch_faults.clean_up().await;
            if server.core.session(&id).is_some() {
                server
                    .core
                    .end_session(id, rvoip_core::adapter::EndReason::Normal)
                    .await
                    .map_err(|_| Refusal::Unavailable)?;
            }
            Ok::<_, Refusal>(())
        };
        let (ended, hosts) = tokio::join!(
            engine,
            server.join_session_initializers(&view.conversation_id, &view.id),
        );
        ended?;
        hosts.map_err(|_| Refusal::Unavailable)
    }

    async fn record_own_end(
        &self,
        server: &Arc<Server>,
        directory: &Arc<Directory>,
        slot: SlotRef,
        fenced: &Fenced,
        mut view: SessionSnapshot,
        snapshot: &Snapshot,
    ) -> Result<(), Refusal> {
        let sid = view.id.clone();
        let events = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        // canonical-runtime.md fixes the code and reason of an expired grace.
        let (reason_code, reason) = match fenced {
            Fenced::Grace(_) => (408, "reconnect-grace-expired"),
            Fenced::Interrupted(_) => (0, INTERRUPTED),
            Fenced::Failed => (0, FAILED_CONSULTATION),
        };
        let original = OriginalId::new(reason).map_err(|_| Refusal::WrongScope)?;
        let now = chrono::Utc::now().timestamp_millis();
        let (generation, mut final_events) = {
            let q = events.lock();
            let live = q.sessions.get(&sid).ok_or(Refusal::WrongScope)?;
            (live.generation, snapshot.expired(&view, live, now))
        };
        view.updated_at = now / 1000;
        view.revision += 1;
        view.topology_revision += 1;
        view.state = "ended".into();
        view.ended_reason = Some(original.as_str().into());
        let retention = Some(
            server
                .media
                .store
                .runtime_record_retention()
                .map_err(|_| Refusal::Unavailable)?,
        );
        let terminal = Published {
            members: snapshot.members.clone(),
            terminal: true,
            loss_deadline_ms: None,
            retention,
            lineage: Vec::new(),
            data: JournalData::SessionEnded(SessionEnded {
                session: view,
                by_participant: None,
                by_membership_epoch: None,
                reason_code,
                reason: original.as_str().into(),
                ended_at: now / 1000,
            }),
        };
        final_events.push(terminal);
        let maximum = MAX_FACTS
            .min(MAX_DELIVERIES / snapshot.members.len().max(1))
            .max(1);
        #[cfg(feature = "test-support")]
        server
            .media
            .switch_faults
            .save_own_end()
            .map_err(|_| Refusal::Unavailable)?;
        for batch in final_events.chunks(maximum) {
            self.append_observations(
                directory,
                slot,
                generation,
                snapshot.actor,
                now,
                batch.to_vec(),
            )
            .await?;
        }
        let decision = self
            .runtime
            .turn(slot, tick(self.clock), |s| match fenced {
                Fenced::Grace(timer) => s.member_grace_joined(timer, &original),
                Fenced::Interrupted(held) => s.member_interruption_joined(held, &original),
                Fenced::Failed => s.member_failure_joined(&original),
            })
            .map_err(|_| Refusal::Unavailable)??;
        {
            let mut authority = directory.owner.lock().map_err(|_| Refusal::Unavailable)?;
            for release in &decision.releases {
                authority.release(release);
            }
        }
        if let Some(session) = self
            .delivery
            .index
            .lock()
            .map_err(|_| Refusal::Unavailable)?
            .sessions
            .get_mut(&sid)
        {
            session.close();
        }
        self.host.dispatch(slot, decision);
        server.terminal_session(directory.conversation.as_str(), &sid);
        if let Ok(mut audiences) = server.consultation_audiences.lock() {
            audiences.retain(|_, a| a.session != sid);
        }
        Ok(())
    }
}

#[cfg(test)]
fn example_appearance() -> (Snapshot, SessionSnapshot) {
    let member = Member {
        identity: "id1".into(),
        principal: 1,
        participant: "pid1".into(),
        epoch: 7,
        role: "participant".into(),
        kind: connect_protocol::provisioning::IdentityKind::Human,
    };
    let snapshot = Snapshot {
        members: vec![member],
        accepted: BTreeMap::from([(
            "pid1".into(),
            Accepted {
                epoch: 7,
                role: "host".into(),
                display_name: "First label".into(),
            },
        )]),
        actor: 1,
        timer: None,
        rights: Vec::new(),
        rights_stand: true,
        flows: vec![Arc::new(Flow {
            replaces: None,
            physical: 1,
            generation: 2,
            epoch: 7,
            at: 3000,
            expires: 6000,
            capabilities: json!({}),
            connection: SessionActiveConnection {
                connid: "device".into(),
                participant_id: "pid1".into(),
                transport: "quic".into(),
            },
        })],
        previous: BTreeMap::new(),
        departures: BTreeMap::new(),
        held: BTreeSet::new(),
        started: true,
        generation: 1,
        failed: false,
    };
    let view = SessionSnapshot {
        id: "session".into(),
        conversation_id: "room".into(),
        state: "active".into(),
        media: vec!["audio".into()],
        intent: None,
        capabilities_offer: None,
        codec_preferences: vec![],
        is_main: true,
        revision: 1,
        topology_revision: 1,
        created_at: 1,
        updated_at: 2,
        ended_reason: None,
    };
    (snapshot, view)
}

#[cfg(test)]
#[test]
fn start_counts_current_participant_epochs_not_the_number_of_ready_devices() {
    let (mut snapshot, mut view) = example_appearance();
    snapshot.started = false;
    view.state = "accepted".into();
    let mut other = snapshot.members[0].clone();
    other.identity = "id2".into();
    other.participant = "pid2".into();
    other.principal = 2;
    other.epoch = 8;
    snapshot.members.push(other);
    snapshot.accepted.insert(
        "pid2".into(),
        Accepted {
            epoch: 8,
            role: "participant".into(),
            display_name: "Second".into(),
        },
    );
    let mut second = (*snapshot.flows[0]).clone();
    second.physical = 2;
    second.connection.connid = "second-device".into();
    snapshot.flows.push(Arc::new(second));
    let starts = |s: &Snapshot| {
        s.changes(&view, 4000)
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.data {
                JournalData::SessionStarted(v) => Some(v),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert!(starts(&snapshot).is_empty());
    let mut peer = (*snapshot.flows[0]).clone();
    peer.physical = 3;
    peer.connection.connid = "peer-device".into();
    peer.connection.participant_id = "pid2".into();
    snapshot.flows.push(Arc::new(peer.clone()));
    assert!(
        starts(&snapshot).is_empty(),
        "old appearance cannot supply readiness"
    );
    peer.epoch = 8;
    snapshot.flows[2] = Arc::new(peer);
    snapshot.members[1].epoch = 9;
    assert!(
        starts(&snapshot).is_empty(),
        "a new admission never inherits earlier flow"
    );
    snapshot.members[1].epoch = 8;
    let rows = starts(&snapshot);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].participants_present.len(), 2);
    assert_eq!(rows[0].active_connections.len(), 3);
    snapshot.started = true;
    assert!(starts(&snapshot).is_empty());
}

#[cfg(test)]
#[test]
fn only_the_original_active_conversation_epoch_receives_its_own_departure() {
    let (mut snapshot, view) = example_appearance();
    snapshot.previous.insert("pid1".into(), 7);
    snapshot
        .departures
        .insert("pid1".into(), (7, Departure::Leave));
    snapshot.accepted.clear();
    let mut other = snapshot.members[0].clone();
    other.participant = "pid2".into();
    other.identity = "id2".into();
    other.principal = 2;
    snapshot.members.push(other);
    let mut live = Live::default();
    live.joined = snapshot.previous.clone();
    live.departures = snapshot.departures.clone();
    let check = |snapshot: &Snapshot, expected: &[i64]| {
        for rows in [
            snapshot.changes(&view, 5000).unwrap(),
            snapshot.expired(&view, &live, 5000),
        ] {
            assert_eq!(rows.len(), 1);
            let fact = rows[0].seal([1, 2, 3], 1, 5000).unwrap();
            let recipients = fact
                .deliveries
                .iter()
                .map(|d| {
                    assert_eq!(d.membership_epoch, Some(7));
                    d.recipient_k
                })
                .collect::<Vec<_>>();
            assert_eq!(recipients, expected);
        }
    };
    check(&snapshot, &[1]);
    snapshot.members[0].epoch += 1;
    check(&snapshot, &[]);
    snapshot.members.remove(0);
    check(&snapshot, &[]);
}

#[cfg(test)]
#[test]
fn joined_label_is_frozen_per_appearance_across_rename_and_replay() {
    let (mut snapshot, view) = example_appearance();
    Arc::get_mut(&mut snapshot.flows[0]).unwrap().epoch = 6;
    assert!(snapshot.changes(&view, 3000).unwrap().is_empty());
    Arc::get_mut(&mut snapshot.flows[0]).unwrap().epoch = 7;
    let joined = snapshot.changes(&view, 3000).unwrap();
    assert_eq!(joined.len(), 1);
    let original = serde_json::to_vec(&joined[0]).unwrap();
    snapshot.accepted.get_mut("pid1").unwrap().display_name = "New label".into();
    snapshot.previous.insert("pid1".into(), 7);
    assert!(snapshot.changes(&view, 4000).unwrap().is_empty());
    let recovered: Published = serde_json::from_slice(&original).unwrap();
    let payload = crate::canonical_session_lifecycle::participant_payload(&recovered.data).unwrap();
    assert_eq!(payload["participant"]["display_name"], "First label");
    assert_eq!(payload["participant"]["identity_id"], "id1");
    assert_eq!(payload["participant"]["role"], "host");
    snapshot.flows.clear();
    let departed = snapshot.changes(&view, 5000).unwrap();
    assert_eq!(departed.len(), 1);
    let left = crate::canonical_session_lifecycle::participant_payload(&departed[0].data).unwrap();
    assert_eq!(left["reason"], "disconnected");
}

#[cfg(test)]
#[tokio::test]
async fn a_last_detach_cannot_split_the_roster_timer_from_the_flow_snapshot() {
    use crate::session_runtime::membership_journal::tests::{
        accept, admission, first, req, room, slot, writer,
    };
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("detach.sqlite"));
    w.delivery.prepare();
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let slot = slot(&w);
    let runtime = &*w.runtime;
    let connection = ConnectionId::new("ready").unwrap();
    let pid = ParticipantId::new("pid1").unwrap();
    runtime
        .turn(slot, tick(w.clock), |s| {
            let generation = s.attach_member(connection.clone(), &pid).unwrap();
            assert!(s.member_public_flow(&connection, generation).unwrap());
        })
        .unwrap();
    let events = w.delivery.events.get().unwrap();
    events
        .lock()
        .sessions
        .get_mut("call")
        .unwrap()
        .joined
        .insert("pid1".into(), 1);
    let gate = std::sync::Barrier::new(2);
    let now = tick(w.clock);
    std::thread::scope(|scope| {
        runtime
            .read_membership_with_session(slot, |m, s| {
                assert!(m.grace_timer().is_none());
                scope.spawn(|| {
                    gate.wait();
                    runtime
                        .turn(slot, now, |s| {
                            let _ = s.detach_device(&connection);
                        })
                        .unwrap();
                });
                gate.wait();
                assert_eq!(s.public_devices(&pid), 1);
            })
            .unwrap();
    });
    // Even before the separate adapter notification, the owner sees
    // the zero-device count and the newly armed timer together.
    let view = w.views.session("call").unwrap();
    let observed = w.observe(events, &d, slot, &view, 5000).unwrap().unwrap();
    assert!(observed.flows.is_empty());
    assert!(observed.timer.is_some());
    assert!(observed.changes(&view, 5000).unwrap().is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn loss_waits_for_validated_grace_expiry_and_a_reconnect_keeps_the_appearance() {
    use crate::session_runtime::membership_journal::tests::{
        accept, admission, first, req, room, slot, writer,
    };
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("grace.sqlite"));
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let slot = slot(&w);
    w.runtime
        .turn(slot, tick(w.clock), |s| {
            s.confirm_member_start("room", "call", 1)?;
            s.recover_public_loss(None)
        })
        .unwrap()
        .unwrap();
    let (mut snapshot, view) = example_appearance();
    snapshot.previous.insert("pid1".into(), 7);
    let flow = snapshot.flows.pop().unwrap();
    snapshot.held.insert("pid1".into());
    assert!(snapshot.changes(&view, 4000).unwrap().is_empty());
    snapshot.held.clear();
    snapshot.timer = w
        .runtime
        .read_membership(slot, |m| m.grace_timer().cloned())
        .unwrap();
    assert!(snapshot.timer.is_some());
    assert!(snapshot.changes(&view, 5000).unwrap().is_empty());
    let mut live = Live::default();
    live.joined = snapshot.previous.clone();
    let losses = snapshot.expired(&view, &live, 6000);
    assert_eq!(losses.len(), 1);
    let JournalData::SessionParticipantLeft(left) = &losses[0].data else {
        panic!("loss")
    };
    assert_eq!((left.reason.as_str(), left.left_at), ("disconnected", 6));

    snapshot.timer = None;
    snapshot.flows.push(flow);
    assert!(snapshot.changes(&view, 6000).unwrap().is_empty());
    // A committed roster boundary remains visible even when a new flow
    // for the same PID and membership epoch coalesces into this wake.
    snapshot
        .departures
        .insert("pid1".into(), (6, Departure::Kicked));
    assert!(snapshot.changes(&view, 7000).unwrap().is_empty());
    snapshot
        .departures
        .insert("pid1".into(), (7, Departure::Transfer));
    let reopened = snapshot.changes(&view, 7000).unwrap();
    assert_eq!(reopened.len(), 2);
    assert!(
        matches!(&reopened[0].data, JournalData::SessionParticipantLeft(v) if v.reason == "transferred-out")
    );
    assert!(matches!(
        &reopened[1].data,
        JournalData::SessionParticipantJoined(_)
    ));
}

#[cfg(test)]
#[tokio::test]
async fn joined_label_comes_from_the_authorized_generation() {
    use crate::session_runtime::{durable_keys, durable_open};
    use connect_protocol::{
        provisioning::{IdentityKind, ProvisioningCommand, ProvisioningOutcome},
        Operation, Outcome,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let w = durable_open::TestStore::create(&path);
    let db = std::sync::Arc::new(durable_open::open(&path, false).unwrap());
    for id in w.store.unprovisioned_session_identities().unwrap() {
        durable_keys::provision(&w.store, &db, &id).await.unwrap();
    }
    w.store.bind_session_writer(&db).unwrap();
    let ProvisioningOutcome::Identity { identity_id, .. } = w
        .store
        .execute_provisioning(
            &w.key,
            ProvisioningCommand::Identity {
                operation_id: "named".into(),
                alias: "named".into(),
                kind: IdentityKind::Human,
                display_name: Some("Public label".into()),
            },
        )
        .unwrap()
    else {
        panic!("named participant")
    };
    let Outcome::Conversation(room) = w
        .store
        .execute(
            &w.key,
            &Operation::Create {
                request_id: "named-room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    identity_id.clone(),
                ]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let source = w.store.runtime_session_directory(&room.id).unwrap();
    let tenant =
        connect_session_runtime::TenantId::new(w.store.installation_id().unwrap()).unwrap();
    let d = Directory::test_provisioned(&tenant, &source).unwrap();
    for (id, expected) in [(&identity_id, "Public label"), (&w.owner, w.owner.as_str())] {
        let member = d.member(id).unwrap();
        let projected = Accepted::from_member(&d, member, &member.role).unwrap();
        assert_eq!(projected.display_name, expected);
        assert_eq!(projected.epoch, member.epoch);
    }
    drop(w);
    drop(db);
}

#[cfg(test)]
#[path = "reconcile/browser_start.rs"]
mod browser_start;

#[cfg(test)]
#[tokio::test]
async fn a_grace_fence_wakes_delivery_before_join_and_duplicate_fences_stay_quiet() {
    use crate::session_runtime::{
        membership_journal::tests::{accept, admission, first, req, room, slot, writer},
        SessionRuntime, ShadowCarriers,
    };
    let tmp = tempfile::tempdir().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let host = SessionRuntime::start(4, 32, Arc::new(ShadowCarriers::default()), stop.clone());
    let mut w = writer(&tmp.path().join("grace-wake.sqlite"));
    w.runtime = host.runtime.clone();
    w.clock = host.clock;
    w.delivery.prepare();
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let slot = slot(&w);
    assert!(host.membership.set(w).is_ok());
    let w = host.membership.get().unwrap();
    let events = w.delivery.events.get().unwrap();
    let connection = ConnectionId::new("ready").unwrap();
    host.turn(slot, |s| {
        let generation = s
            .attach_member(connection.clone(), &ParticipantId::new("pid1").unwrap())
            .unwrap();
        assert!(s.member_public_flow(&connection, generation).unwrap());
        ((), Vec::new())
    })
    .unwrap();
    events.lock().ready.clear();
    let generation = events.lock().sessions["call"].generation;
    host.turn(slot, |s| ((), s.fence_connection(&connection)))
        .unwrap();
    // No call to disconnected. The physical worker can still be joining.
    assert!(events.lock().ready.remove("call"));
    assert_eq!(events.lock().sessions["call"].generation, generation + 1);
    host.turn(slot, |s| ((), s.fence_connection(&connection)))
        .unwrap();
    assert!(events.lock().ready.is_empty());
    assert_eq!(events.lock().sessions["call"].generation, generation + 1);
    stop.cancel();
}
