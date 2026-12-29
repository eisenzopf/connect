//! RT-10. Withdraw access in the Session turn. Join the exact physical
//! incarnation outside the shard and outside all Store authority guards.
//! A terminal journal commit alone permits releasing the fenced slot.
use super::super::{terminal::Release, RuntimeError, SessionKey, SessionRuntime, SlotRef};
use crate::canonical_runtime::Runtime;
use connect_durable as d;
use connect_protocol::{Error, Result};
use connect_session_runtime::membership::{EndFrom, EndTurn, TerminalFence};
use connect_store::RuntimeSessionEnd;
use rvoip_core::{adapter::EndReason, ids::SessionId, SessionState};
use std::sync::Arc;

fn stale() -> Error {
    Error::new(
        "conflict",
        "Session teardown no longer matches its original",
    )
}

pub(in crate::session_runtime) struct Fence {
    owner: Arc<SessionRuntime>,
    slot: SlotRef,
    token: TerminalFence,
}

impl SessionRuntime {
    pub(in crate::session_runtime) fn fence_for_record(
        self: &Arc<Self>,
        slot: SlotRef,
        conversation: &str,
        revision: u64,
        turn: &EndTurn,
    ) -> Result<(Fence, Release)> {
        self.turn(slot, |s| {
            let Ok(mut effects) = s.project_topology(conversation, revision) else {
                return (Err(stale()), Vec::new());
            };
            let Ok((token, more)) = turn.fence(s) else {
                return (Err(stale()), effects);
            };
            effects.extend(more);
            let release = self.joins.fence(slot);
            (
                Ok((
                    Fence {
                        owner: self.clone(),
                        slot,
                        token,
                    },
                    release,
                )),
                effects,
            )
        })
        .map_err(|_| stale())?
    }
}

impl Fence {
    fn verified(&self) -> bool {
        self.owner
            .read(self.slot, |s| s.awaiting_terminal_commit())
            .unwrap_or(false)
    }

    pub(in crate::session_runtime) fn commit(self) -> Result<()> {
        self.owner
            .turn(self.slot, |s| (self.token.committed(s), Vec::new()))
            .map_err(|_| stale())?
            .map_err(|_| stale())
    }
}

pub(super) struct Joined {
    fence: Fence,
    issued: super::holds::Issued,
    original: d::OpKey,
}

impl Joined {
    pub(super) fn committed(
        self,
        signal: &d::ControlSignal,
        record: &d::OperationRecord,
        mut proof: d::ControlPublication,
    ) -> Result<()> {
        if self.original != record.op
            || record.command != d::Command::SessionEnd
            || record.state != d::OperationState::Succeeded
        {
            return Err(stale());
        }
        proof.consume(signal, record).map_err(|_| stale())?;
        self.fence.commit()?;
        self.issued.release(record.op)
    }
}

impl Runtime {
    fn end_key(&self, sid: &str) -> Result<SessionKey> {
        Ok(SessionKey {
            tenant: self.session_namespace.clone(),
            session: connect_session_runtime::SessionId::new(sid).map_err(|_| stale())?,
        })
    }

    pub(crate) fn session_fenced(&self, sid: &str) -> Result<bool> {
        let key = self.end_key(sid)?;
        if self.end_holds.blocks(&key.session)? {
            return Ok(true);
        }
        let Some(owner) = self.session_owner.get() else {
            return Ok(false);
        };
        match owner.resolve(&key) {
            Ok(slot) => owner
                .read(slot, |s| s.fenced_for_end())
                .map_err(|_| stale()),
            Err(RuntimeError::UnknownSession) => Ok(false),
            Err(_) => Err(Error::storage()),
        }
    }

    pub(crate) fn require_open_session_turn(&self, sid: &str) -> Result<()> {
        if self.stop.is_cancelled() || self.session_fenced(sid)? {
            return Err(stale());
        }
        Ok(())
    }

    fn end_from(grant: &RuntimeSessionEnd) -> Result<EndFrom> {
        let view = grant.session();
        Ok(match view.state.as_str() {
            "invited" => EndFrom::Inviting,
            "accepted" | "ready" => EndFrom::Negotiating,
            "active" if grant.reconnecting() => EndFrom::Grace,
            "active" => EndFrom::Active,
            _ => return Err(stale()),
        })
    }

    pub(super) fn end_turn(&self, grant: &RuntimeSessionEnd) -> Result<EndTurn> {
        let view = grant.session();
        self.model
            .session_end(
                Self::end_from(grant)?,
                grant.current(),
                grant.request().expected_revision,
                view.topology_revision,
            )
            .map_err(|_| stale())
    }

    /// Called only by the original job after the committed DeviceSignal.
    /// Dropping this future cannot manufacture a successful publication.
    pub(super) async fn join_session_end(
        &self,
        grant: RuntimeSessionEnd,
        handle: &d::Accepted,
        signal: &d::ControlSignal,
        issued: super::holds::Issued,
    ) -> Result<Joined> {
        if !signal.permits_session_end(handle) || self.stop.is_cancelled() {
            return Err(stale());
        }
        grant.verify_original(handle).map_err(|_| stale())?;
        let view = grant.session();
        let conversation = view.conversation_id.clone();
        let sid = SessionId::from_string(view.id.clone());
        let owner = self.session_owner.get().ok_or_else(Error::storage)?;
        let correlated = issued.matches(&owner.end_holds, &view.id, handle.op());
        let turn = if grant.routed_shutdown() {
            // verify_original and permits_session_end above bind the durable
            // attempt. The issued hold binds this owner and exact Session.
            if !grant.current() || grant.request().expected_revision != Some(view.topology_revision)
            {
                return Err(stale());
            }
            self.model
                .routed_shutdown(Self::end_from(&grant)?, correlated)
                .map_err(|_| stale())?
        } else {
            if !correlated {
                return Err(stale());
            }
            self.end_turn(&grant)?
        };
        let key = self.end_key(&view.id)?;
        let core = self.core.session(&sid);
        let vacant = match &core {
            Some(session) => {
                let s = session
                    .try_read()
                    .map_err(|_| Error::new("authority-busy", "Session is busy"))?;
                if s.id != sid
                    || s.conversation_id.as_str() != conversation
                    || !matches!(s.state, SessionState::Initiating | SessionState::Active)
                {
                    return Err(stale());
                }
                s.connections.is_empty()
            }
            None => true,
        };
        let slot = match owner.resolve(&key) {
            Ok(slot) if core.is_some() => slot,
            Err(RuntimeError::UnknownSession) if vacant && grant.vacant()? => {
                // Even a checked empty Session must prevent an attachment
                // before its terminal facts reach the client journal.
                // This exact issued hold is the only right to open a
                // vacant slot while regular commands remain fenced.
                owner.runtime.open(key.clone()).map_err(|_| stale())?
            }
            _ => return Err(stale()),
        };
        let (fence, release) =
            owner.fence_for_record(slot, &conversation, view.topology_revision, &turn)?;
        drop(grant);
        let end = async {
            if core.is_some() {
                self.core
                    .end_session(sid.clone(), EndReason::Normal)
                    .await
                    .map_err(|_| Error::storage())?;
            }
            Ok::<_, Error>(())
        };
        // Poll Core first so its route fence precedes the worker signals.
        let (ended, released) = tokio::join!(biased;end,release.joined());
        ended?;
        released.map_err(|_| stale())?;
        let same = match (core, self.core.session(&sid)) {
            (None, None) => true,
            (Some(first), Some(now)) if Arc::ptr_eq(&first, &now) => {
                let s = now.try_read().map_err(|_| stale())?;
                s.id == sid
                    && s.conversation_id.as_str() == conversation
                    && s.state == SessionState::Ended
                    && s.ended_at.is_some()
            }
            _ => false,
        };
        let correlated = owner.resolve(&key) == Ok(slot) && signal.permits_session_end(handle);
        turn.joined(correlated, same && fence.verified())
            .map_err(|_| stale())?;
        Ok(Joined {
            fence,
            issued,
            original: handle.op(),
        })
    }
}
