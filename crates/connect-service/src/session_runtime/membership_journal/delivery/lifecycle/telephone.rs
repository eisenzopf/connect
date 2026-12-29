//! Exact SIP observations enter the same roster as signed native peers.
//! No restored SIP leg or uncommitted private candidate supplies a flow.
use super::*;
use crate::session_runtime::{Attachment, SessionRuntime};
use connect_protocol::{Error, Result as ApiResult};
use connect_store::{RuntimeSessionMedia, RuntimeSessionStatus, RuntimeTelephoneFlow};

impl RuntimeSessionMedia for SessionRuntime {
    fn conversation_can_issue(&self, cid: &str) -> bool {
        self.membership.get().is_some_and(|writer| {
            (!writer.catalog.has_closes || writer.host.close_history_ready())
                && writer
                    .host
                    .closes
                    .try_read()
                    .is_ok_and(|records| !records.contains_key(cid))
        })
    }

    fn conversation_close(
        &self,
        cid: &str,
    ) -> ApiResult<Option<connect_store::RuntimeConversationClose>> {
        let writer = self.membership.get().ok_or_else(journal::unpublished)?;
        if writer.catalog.has_closes && !writer.host.close_history_ready() {
            return Err(journal::unpublished());
        }
        writer.host.closure(cid)
    }
    fn snapshot_ready(&self, conversation: &str) -> bool {
        self.membership
            .get()
            .is_some_and(|writer| writer.host.snapshot_ready(conversation))
    }
    fn journal(
        &self,
        subject: i64,
        seq: i64,
        body: &[u8],
        actor: &connect_store::Actor,
        participant: &str,
        epoch: u64,
    ) -> ApiResult<Option<(String, JournalData, Option<String>)>> {
        let writer = self.membership.get().ok_or_else(journal::unpublished)?;
        journal::decode(writer, subject, seq, body, actor, participant, epoch)
    }

    fn event(
        &self,
        sid: &str,
        id: &str,
    ) -> Option<(JournalData, Vec<connect_protocol::membership::MemberView>)> {
        let delivery = &self.membership.get()?.delivery;
        let directory = delivery.directory(sid)?;
        let event = delivery.events.get()?.lock().sessions.get(sid)?.get(id)?;
        let members = event
            .members
            .iter()
            .map(|m| connect_protocol::membership::MemberView {
                identity_id: m.identity.clone(),
                participant_id: m.participant.clone(),
                membership_epoch: m.epoch,
                conversation_id: directory.conversation.as_str().into(),
                active: true,
                kind: m.kind.clone(),
                role: m.role.clone(),
                removal_reason: None,
            })
            .collect();
        Some((event.data.clone(), members))
    }
    fn connected(&self, sid: &str, flow: RuntimeTelephoneFlow) -> ApiResult<()> {
        let writer = self.membership.get().ok_or_else(Error::storage)?;
        let delivery = &writer.delivery;
        let events = delivery.events.get().ok_or_else(Error::storage)?;
        let directory = delivery.directory(sid).ok_or_else(Error::forbidden)?;
        if self
            .conversation_close(directory.conversation.as_str())?
            .is_some()
        {
            return Err(Error::forbidden());
        }
        let session = SessionId::new(sid).map_err(|_| Error::forbidden())?;
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session,
        };
        let slot = self.resolve(&key).map_err(|_| Error::forbidden())?;
        let participant =
            ParticipantId::new(&flow.connection.participant_id).map_err(|_| Error::forbidden())?;
        let member = directory
            .active_member(participant.as_str())
            .map_err(|_| Error::forbidden())?;
        let (revision, role) = writer
            .runtime
            .read_membership(slot, |m| {
                let p = m.presence(&participant)?;
                (m.conversation() == &directory.conversation
                    && p.identity.as_str() == member.identity_id
                    && p.epoch == member.membership_epoch
                    && p.epoch == flow.membership_epoch
                    && p.state == PresenceState::Accepted)
                    .then(|| (m.revision(), p.role.as_str().to_owned()))
            })
            .map_err(|_| Error::forbidden())?
            .ok_or_else(Error::forbidden)?;
        if flow.generation == 0 || flow.expires <= chrono::Utc::now().timestamp() {
            return Err(Error::forbidden());
        }
        let id = ConnectionId::new(&flow.runtime_connection_id).map_err(|_| Error::forbidden())?;
        let (attached, generation) = self
            .project_attachment(Attachment {
                key,
                connection: id.clone(),
                participant: participant.clone(),
                membership_epoch: flow.membership_epoch,
                public: &flow.connection.connid,
                conversation: directory.conversation.as_str(),
                topology_revision: revision,
                identity: &member.identity_id,
                role: &role,
            })
            .map_err(|_| Error::forbidden())?;
        if attached != slot {
            return Err(Error::forbidden());
        }
        // Whoever may ask for something beside this phone is checked against
        // the same facts as beside a device. Without them it is refused.
        let known = writer
            .views
            .initiator(&directory, sid)
            .is_some_and(|initiator| {
                self.project_origin(
                    &id,
                    slot,
                    directory.conversation.as_str(),
                    directory.conversation_k,
                    &initiator,
                    flow.membership_epoch,
                )
            });
        if !known {
            tracing::warn!(target: "connect_service::session_runtime",
                "Session authorization projection of a telephone unavailable");
        }
        self.turn(slot, |s| {
            let apply = || -> ApiResult<()> {
                s.member_public_flow(&id, generation)
                    .map_err(|_| Error::forbidden())?;
                let mut queue = events.lock();
                let live = queue.sessions.get_mut(sid).ok_or_else(Error::forbidden)?;
                if live.terminal {
                    return Err(Error::forbidden());
                }
                match flow.rights {
                    Some(rights) => live
                        .telephone_rights
                        .insert(flow.runtime_connection_id.clone(), rights),
                    None => live.telephone_rights.remove(&flow.runtime_connection_id),
                };
                live.record_flow(
                    flow.runtime_connection_id,
                    Arc::new(Flow {
                        physical: flow.generation,
                        replaces: flow.replaces,
                        generation,
                        connection: flow.connection,
                        epoch: flow.membership_epoch,
                        at: flow.observed_ms,
                        expires: flow.expires,
                        capabilities: flow.capabilities,
                    }),
                );
                live.generation += 1;
                queue.dirty(sid);
                events.wake.notify_one();
                Ok(())
            };
            (apply(), Vec::new())
        })
        .map_err(|_| Error::forbidden())?
    }

    fn retired(&self, sid: &str, runtime: &str, physical: u64) {
        let Some(writer) = self.membership.get() else {
            return;
        };
        let delivery = &writer.delivery;
        let Some(events) = delivery.events.get() else {
            return;
        };
        let Some(directory) = delivery.directory(sid) else {
            return;
        };
        let (Ok(session), Ok(connection)) = (SessionId::new(sid), ConnectionId::new(runtime))
        else {
            return;
        };
        let Ok(slot) = self.resolve(&SessionKey {
            tenant: directory.tenant.clone(),
            session,
        }) else {
            return;
        };
        let generation = events
            .lock()
            .sessions
            .get(sid)
            .and_then(|s| s.flows.get(runtime))
            .filter(|f| f.physical == physical && f.connection.transport == "sip-interop")
            .map(|f| f.generation);
        if let Some(generation) = generation {
            if self
                .project_disconnect(slot, &connection, generation)
                .is_ok()
            {
                delivery.disconnected(sid, &connection, generation);
            }
        }
    }
    fn wake(&self, sid: &str) {
        if let Some(writer) = self.membership.get() {
            writer.delivery.signal(sid);
        }
    }
    fn joined(&self, sid: &str, pid: &str, epoch: u64) -> bool {
        self.membership
            .get()
            .and_then(|w| w.delivery.events.get())
            .is_some_and(|e| {
                e.lock()
                    .sessions
                    .get(sid)
                    .is_some_and(|live| live.joined.get(pid) == Some(&epoch))
            })
    }
    fn connected_in_public(&self, sid: &str) -> Vec<(String, u64)> {
        let people = || {
            let directory = self.membership.get()?.delivery.directory(sid)?;
            let slot = self
                .resolve(&SessionKey {
                    tenant: directory.tenant.clone(),
                    session: SessionId::new(sid).ok()?,
                })
                .ok()?;
            self.read(slot, |s| {
                s.connected_in_public()
                    .filter_map(|(person, epoch)| Some((person.as_str().to_owned(), epoch?)))
                    .collect()
            })
            .ok()
        };
        people().unwrap_or_default()
    }
    fn status(&self, sid: &str) -> Option<RuntimeSessionStatus> {
        let delivery = &self.membership.get()?.delivery;
        let directory = delivery.directory(sid)?;
        let q = delivery.events.get()?.lock();
        let s = q.sessions.get(sid)?;
        Some(RuntimeSessionStatus {
            conversation: directory.conversation.as_str().into(),
            connected: !s.flows.is_empty(),
            terminal: s.terminal,
            deadline: s.grace.map(|(_, v)| v),
        })
    }
    fn subjects(&self, after: &str, limit: usize) -> Vec<String> {
        let Some(events) = self.membership.get().and_then(|w| w.delivery.events.get()) else {
            return Vec::new();
        };
        let q = events.lock();
        q.sessions
            .range((
                std::ops::Bound::Excluded(after.to_owned()),
                std::ops::Bound::Unbounded,
            ))
            .filter_map(|(sid, live)| (!live.terminal).then_some(sid.clone()))
            .take(limit)
            .collect()
    }
}
