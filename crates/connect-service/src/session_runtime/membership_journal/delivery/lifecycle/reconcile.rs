//! One coalesced owner wake covers roster commits, connection observations
//! and the exact grace deadline. Never discover work by scanning SQLite.
use super::*;
use connect_durable::session_journal::{MAX_DELIVERIES, MAX_FACTS};
use connect_session_runtime::membership::Phase as RosterPhase;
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

struct Snapshot {
    members: Vec<Member>,
    accepted: BTreeMap<String, String>,
    actor: i64,
    timer: Option<GraceTimer>,
    flows: Vec<Arc<Flow>>,
    previous: BTreeMap<String, u64>,
    held: BTreeSet<String>,
    started: bool,
    generation: u64,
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

impl Snapshot {
    fn changes(&self, view: &SessionSnapshot, at: i64) -> Result<Vec<Published>, Refusal> {
        let members = self
            .members
            .iter()
            .filter(|m| self.accepted.contains_key(&m.participant))
            .cloned()
            .collect::<Vec<_>>();
        let mut out = Vec::new();
        let mut push = |data| {
            out.push(Published {
                members: members.clone(),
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
            .map(|f| (&f.connection.participant_id, f))
            .collect::<BTreeMap<_, _>>();
        for (id, epoch) in &self.previous {
            if by_participant.get(id).is_some_and(|f| f.epoch == *epoch) || self.held.contains(id) {
                continue;
            }
            push(JournalData::SessionParticipantLeft(
                SessionParticipantLeft {
                    fact_id: format!("spf_{}", uuid::Uuid::new_v4().simple()),
                    session: view.clone(),
                    participant_id: id.clone(),
                    membership_epoch: *epoch,
                    left_at: now,
                    reason: "disconnected".into(),
                },
            ));
        }
        for m in &members {
            let Some(flow) = by_participant.get(&m.participant) else {
                continue;
            };
            if self.previous.get(&m.participant) == Some(&m.epoch) {
                continue;
            }
            let participant = SessionJoinedParticipant {
                participant_id: m.participant.clone(),
                identity_id: m.identity.clone(),
                kind: m.kind.clone(),
                role: self.accepted[&m.participant].clone(),
                display_name: m.identity.clone(),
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
            fact_all_accepted_ready: accepted_ready,
            ..Default::default()
        };
        if let Ok((_, row)) = step(
            State {
                session_engagement: SessionEngagement::Negotiating,
                ..Default::default()
            },
            Event::NativeFlowObserved,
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

impl Writer {
    fn observe(
        &self,
        events: &Events,
        directory: &Directory,
        slot: SlotRef,
        view: &SessionSnapshot,
        now: i64,
    ) -> Result<Option<Snapshot>, Refusal> {
        let sid = &view.id;
        let Some(mut state) = self.runtime.read_membership(slot, |m| {
            if m.phase() != RosterPhase::Accepted {
                return Ok(None);
            }
            if m.revision() != view.topology_revision || m.conversation() != &directory.conversation
            {
                return Err(Refusal::WrongScope);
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
                    accepted.insert(member.participant.clone(), p.role.as_str().into());
                }
                members.push(member.clone());
            }
            members.sort_by(|a, b| a.participant.cmp(&b.participant));
            Ok(Some(Snapshot {
                held: BTreeSet::new(),
                members,
                actor: actor.ok_or(Refusal::WrongScope)?,
                accepted,
                timer: m.grace_timer().cloned(),
                flows: Vec::new(),
                previous: BTreeMap::new(),
                started: false,
                generation: 0,
            }))
        })??
        else {
            return Ok(None);
        };
        self.runtime
            .read(slot, |s| {
                let mut queue = events.lock();
                let live = queue.sessions.get_mut(sid).ok_or(Refusal::Unavailable)?;
                live.flows.retain(|runtime, f| {
                    let (Ok(id), Ok(p)) = (
                        ConnectionId::new(runtime),
                        ParticipantId::new(&f.connection.participant_id),
                    ) else {
                        return false;
                    };
                    f.expires > now / 1000
                        && state.accepted.contains_key(p.as_str())
                        && s.public_devices(&p) > 0
                        && s.attachment(&id).is_some_and(|a| {
                            a.generation == f.generation
                                && a.membership_epoch == f.epoch
                                && a.participant == p
                        })
                });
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
                        && ParticipantId::new(pid).is_ok_and(|id| s.has_public_appearance(&id))
                    {
                        state.held.insert(pid.clone());
                    }
                }
                state.previous = live.joined.clone();
                state.started = live.started;
                state.generation = live.generation;
                Ok::<_, Refusal>(())
            })
            .map_err(|_| Refusal::Unavailable)??;
        Ok(Some(state))
    }

    pub(crate) async fn reconcile_session(
        &self,
        server: &Arc<Server>,
        sid: &str,
    ) -> Result<(), Refusal> {
        let events = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        let directory = self.delivery.directory(sid).ok_or(Refusal::WrongScope)?;
        let _published = self.host.publication();
        let _turn = directory.receipts.write().await;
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
        let Some(snapshot) = self.observe(events, &directory, slot, &view, now)? else {
            return Ok(());
        };
        let mut changes = snapshot.changes(&view, now)?;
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
            let mut rows = Vec::new();
            let mut present = BTreeSet::new();
            for f in &snapshot.flows {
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
                if live.lineage.get(id) != Some(&next) {
                    rows.push(next);
                }
            }
            for (id, entry) in &live.lineage {
                if entry.state == "ready" && !present.contains(id) {
                    rows.push(Lineage {
                        state: "retired".into(),
                        ..entry.clone()
                    });
                }
            }
            rows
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
            self.append_observations(
                &directory,
                slot,
                snapshot.generation,
                snapshot.actor,
                now,
                batch.to_vec(),
            )
            .await?;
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
        let Some(timer) = snapshot.timer.as_ref() else {
            return Ok(());
        };
        let at = self.clock + Duration::from_millis(timer.at);
        if at > Instant::now() {
            events.arm(sid, at);
            return Ok(());
        }
        self.expire(server, &directory, slot, timer, view, &snapshot)
            .await
    }

    async fn expire(
        &self,
        server: &Arc<Server>,
        directory: &Arc<Directory>,
        slot: SlotRef,
        timer: &GraceTimer,
        mut view: SessionSnapshot,
        snapshot: &Snapshot,
    ) -> Result<(), Refusal> {
        let sid = view.id.clone();
        let owner = server.session_owner.get().ok_or(Refusal::Unavailable)?;
        let events = self.delivery.events.get().ok_or(Refusal::Unavailable)?;
        let join = owner
            .turn(slot, |s| {
                if let Some(at) = s.pending_offer_deadline() {
                    events.arm(&sid, self.clock + Duration::from_millis(at));
                    return (Ok(None), Vec::new());
                }
                match s.expire_member_grace(timer, false) {
                    Ok(effects) => (Ok(Some(owner.joins.fence(slot))), effects),
                    Err(Refusal::WrongState) => (Ok(None), Vec::new()),
                    Err(error) => (Err(error), Vec::new()),
                }
            })
            .map_err(|_| Refusal::Unavailable)??;
        let Some(join) = join else { return Ok(()) };
        // A fenced offer is still owned by the adapter until release. Only
        // a successful engine join and the final release receipt can end it.
        let id = rvoip_core::ids::SessionId::from_string(sid.clone());
        let cleanup = async {
            if server.core.session(&id).is_some() {
                server
                    .core
                    .end_session(id, rvoip_core::adapter::EndReason::Normal)
                    .await
                    .map_err(|_| Refusal::Unavailable)?;
            }
            Ok::<_, Refusal>(())
        };
        let physical = async {
            tokio::try_join!(cleanup, async {
                join.joined().await.map_err(|_| Refusal::Unavailable)
            })?;
            Ok::<_, Refusal>(())
        };
        tokio::time::timeout(Duration::from_secs(30), physical)
            .await
            .map_err(|_| Refusal::Unavailable)??;
        let original =
            OriginalId::new("reconnect-grace-expired").map_err(|_| Refusal::WrongScope)?;
        let now = chrono::Utc::now().timestamp_millis();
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
                reason_code: 0,
                reason: original.as_str().into(),
                ended_at: now / 1000,
            }),
        };
        self.append_observations(
            directory,
            slot,
            snapshot.generation,
            snapshot.actor,
            now,
            vec![terminal],
        )
        .await?;
        let decision = self
            .runtime
            .turn(slot, tick(self.clock), |s| {
                s.member_grace_joined(timer, &original)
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
