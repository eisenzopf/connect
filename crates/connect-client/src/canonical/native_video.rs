//! Private provenance for a manual replacement media owner. Only the existing
//! signature-verifying readers may feed this state; callers cannot install a
//! notice, selected allocation, callback or activation epoch from JSON.
use super::*;
use crate::sdk::{
    native_negotiation::Pending as Negotiating,
    video_feedback::epochs::{Notice, Role},
    NativeNegotiation,
};
use std::{collections::BTreeMap, sync::Mutex};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Shared {
    pub(super) readiness: super::native_readiness::Shared,
    state: Mutex<Option<State>>,
    published: arc_swap::ArcSwapOption<publication::Published>,
    // Only terminal Session/Connection retirement takes this physical owner fence.
    lifetime: parking_lot::RwLock<()>,
    root: std::sync::OnceLock<CommandScope>,
    retirement: Notify,
    retired: std::sync::atomic::AtomicBool,
    pub changed: Notify,
}
struct State {
    request: String,
    scope: CommandScope,
    negotiating: Negotiating,
    // Kept as the complete verified frame: an equal id with altered fields is
    // never interchangeable with the actual callback on this physical peer.
    callback: Option<Value>,
    answer: Option<Value>,
    selected: Option<NativeNegotiation>,
    notices: BTreeMap<(u16, bool), Notice>,
    active: BTreeMap<(u16, bool), Notice>,
    suspended: bool,
    controls: controls::Controls,
    codecs: Option<codecs::Owner>,
    ended: bool,
    version: u64,
}
fn protocol<T>(value: crate::sdk::Result<T>) -> Result<T> {
    value.map_err(|_| ClientError::Protocol)
}
impl Shared {
    /// Registered before the original replacement media command is submitted. This
    /// can happen once on a physical peer and only with an explicit profile.
    pub fn begin(&self, request: String, scope: CommandScope, payload: Value) -> Result<()> {
        let mut guard = self.state.lock().map_err(|_| ClientError::Protocol)?;
        if payload["capabilities"]["video_feedback"] != "rtcp-pli-epoch/1" {
            return if guard.is_none() {
                Ok(())
            } else {
                Err(ClientError::Protocol)
            };
        }
        if guard.is_some() || self_scope(&scope).iter().any(|v| v.is_none()) {
            return Err(ClientError::Protocol);
        }
        self.root
            .set(scope.clone())
            .map_err(|_| ClientError::Protocol)?;
        *guard = Some(State {
            request,
            negotiating: Negotiating::replacement(payload, scope.clone()),
            scope,
            callback: None,
            answer: None,
            selected: None,
            notices: BTreeMap::new(),
            active: BTreeMap::new(),
            suspended: false,
            controls: controls::Controls::default(),
            codecs: None,
            ended: false,
            version: 0,
        });
        self.publish(guard.as_ref().expect("new physical owner"));
        Ok(())
    }
    pub(super) fn movement_observation(
        &self,
        kind: &str,
        payload: &Value,
        scope: &CommandScope,
    ) -> Option<(String, CommandScope)> {
        let owner = self.root.get()?;
        if self.is_retired()
            || owner.conversation_id != scope.conversation_id
            || owner.session_id != scope.session_id
            || scope.connection_id.is_none()
        {
            return None;
        }
        let operation = match kind {
            "operation.get" => payload["operation_id"].as_str()?,
            "connection.replace" | "session.handoff" => scope.operation_id.as_deref()?,
            _ => return None,
        };
        Some((operation.to_owned(), scope.clone()))
    }
    pub(super) fn observe_movement(
        &self,
        batch: &ReplyBatch,
        operation: &str,
        scope: &CommandScope,
    ) -> Result<()> {
        let Some(owner) = self.root.get() else {
            return Ok(());
        };
        if !matches!(
            batch.frames.last().map(Envelope::payload),
            Some(Payload::Ack(_))
        ) || !batch.frames.iter().any(|frame| {
            matches!(frame.payload(),Payload::OperationUpdated(u)
                if matches!(u.state,rvoip_uctp::v2::OperationState::Completed)
                && matches!(u.command_type.as_deref(),Some("connection.replace"|"session.handoff")))
        }) {
            return Ok(());
        }
        let status = super::calls::operation_reply(batch, operation)?;
        let retired = protocol(crate::sdk::movements::confirmed_retirements(&status, scope))?;
        if retired
            .iter()
            .any(|id| Some(id.as_str()) == owner.connection_id.as_deref())
        {
            self.retire();
        }
        Ok(())
    }
    /// Invoked immediately after signature verification, before generic inbox
    /// delivery. Consumed epoch notices never crowd out command replies/Data.
    pub fn verified(&self, frame: &Envelope) -> Result<bool> {
        let kind = frame.kind();
        if !matches!(
            kind,
            "stream.epoch"
                | "operation.updated"
                | "connection.offer"
                | "connection.answer"
                | "connection.end"
                | "session.ended"
        ) {
            // Terminal auth frames go directly to the physical peer owner.
            return Ok(false);
        }
        if matches!(kind, "connection.end" | "session.ended")
            && self.root.get().is_some_and(|root| {
                frame.scope(Scope::Conversation) == root.conversation_id.as_deref()
                    && frame.scope(Scope::Session) == root.session_id.as_deref()
                    && (kind == "session.ended"
                        || frame.scope(Scope::Connection) == root.connection_id.as_deref())
            })
        {
            self.retire();
        }
        if matches!(
            kind,
            "connection.offer" | "connection.answer" | "connection.end" | "session.ended"
        ) {
            self.readiness.verified(frame)?;
        }
        let mut guard = self.state.lock().map_err(|_| ClientError::Protocol)?;
        let Some(s) = guard.as_mut() else {
            return Ok(false);
        };
        if frame.kind() == "stream.epoch" {
            let n = protocol(Notice::read(frame))?;
            let root = &n.key;
            if s.ended
                || s.scope.conversation_id.as_deref() != Some(root.conversation_id.as_str())
                || s.scope.session_id.as_deref() != Some(root.session_id.as_str())
                || s.scope.connection_id.as_deref() != Some(root.connection_id.as_str())
            {
                return Ok(true);
            }
            if codecs::notice(s, &n)? {
                return Ok(true);
            }
            let selected = match &s.selected {
                Some(v) => v,
                None => protocol(s.negotiating.selected())?,
            };
            if !n.matches(selected) {
                tracing::debug!(target: "connect_client::canonical::native_video",
                    handle=n.handle, stream_generation=n.allocation.stream_generation,
                    connection_generation=n.allocation.connection_generation,
                    allocation_matches=selected.video_feedback.get(&n.key.stream_id)==Some(&n.allocation),
                    stream_matches=selected.streams.iter().any(|stream|n.matches_stream(stream)),
                    "Verified video notice does not match sealed allocation");
                return Ok(true);
            }
            tracing::debug!(target: "connect_client::canonical::native_video",
                handle=n.handle, publisher=n.role==Role::Publisher, revision=n.history.revision,
                "Verified video notice matches sealed allocation");
            let key = (n.handle, n.role == Role::Publisher);
            if s.notices
                .get(&key)
                .is_some_and(|old| old.history.revision >= n.history.revision)
            {
                return Ok(true);
            }
            if s.notices.len() >= 64 && !s.notices.contains_key(&key) {
                return Err(ClientError::Protocol);
            }
            s.notices.insert(key, n.clone());
            if s.selected.is_some() && !s.suspended && s.controls.admits(&n) {
                s.active.insert(key, n);
            }
            self.publish(s);
            return Ok(true);
        }
        let own_root = frame.scope(Scope::Conversation) == s.scope.conversation_id.as_deref()
            && frame.scope(Scope::Session) == s.scope.session_id.as_deref();
        if own_root
            && (frame.kind() == "session.ended"
                || (frame.kind() == "connection.end"
                    && frame.scope(Scope::Connection) == s.scope.connection_id.as_deref()))
        {
            s.ended = true;
            s.active.clear();
            s.version = s.version.wrapping_add(1);
            self.publish(s);
            return Ok(false);
        }
        if !s.ended
            && own_root
            && frame.scope(Scope::Connection) == s.scope.connection_id.as_deref()
            && frame.kind() == "operation.updated"
        {
            codecs::observe(s, frame)?;
            controls::observe(s, frame)?;
            self.publish(s);
            return Ok(false);
        }
        if !s.ended
            && own_root
            && frame.scope(Scope::Connection) == s.scope.connection_id.as_deref()
            && frame.kind() == "connection.offer"
            && s.selected.is_some()
        {
            codecs::offer(s, frame)?;
            return Ok(false);
        }
        if s.ended
            || !own_root
            || frame.scope(Scope::Connection) != s.scope.connection_id.as_deref()
            || frame.scope(Scope::Operation) != s.scope.operation_id.as_deref()
        {
            return Ok(false);
        }
        if frame.kind() == "connection.answer" && s.selected.is_none() {
            protocol(s.negotiating.answer(frame, &s.request))?;
        } else if frame.kind() == "connection.offer" && s.selected.is_none() {
            if s.callback.is_some() {
                return Err(ClientError::Protocol);
            }
            let answer = protocol(s.negotiating.confirmation(frame))?;
            s.answer = Some(serde_json::to_value(answer).map_err(|_| ClientError::Protocol)?);
            s.callback = Some(frame.original().clone());
        }
        Ok(false)
    }
    /// Before signing the original parameter answer, require the exact callback
    /// observed on this physical reader and the independently validated answer.
    pub fn check_confirmation(
        &self,
        frame: &Envelope,
        answer: &payloads::ConnectionAnswer,
        root: &CommandScope,
    ) -> Result<bool> {
        let guard = self.state.lock().map_err(|_| ClientError::Protocol)?;
        let Some(s) = guard.as_ref() else {
            return Ok(false);
        };
        if codecs::check_confirmation(s, frame, answer, root)? {
            return Ok(true);
        }
        if root.connection_id != s.scope.connection_id || root.operation_id != s.scope.operation_id
        {
            return Ok(false);
        }
        if s.ended
            || s.selected.is_some()
            || self_scope(root) != self_scope(&s.scope)
            || s.callback.as_ref() != Some(frame.original())
            || s.answer.as_ref()
                != Some(&serde_json::to_value(answer).map_err(|_| ClientError::Protocol)?)
        {
            return Err(ClientError::Protocol);
        }
        Ok(true)
    }
    /// A successful signed write seals resources, never media readiness. The
    /// server still gates every packet and the original replacement commit.
    pub fn confirmed(&self) -> Result<()> {
        let mut guard = self.state.lock().map_err(|_| ClientError::Protocol)?;
        let s = guard.as_mut().ok_or(ClientError::Protocol)?;
        if s.selected.is_some() && codecs::written(s)? {
            self.publish(s);
            return Ok(());
        }
        if s.ended || s.selected.is_some() || s.callback.is_none() {
            return Err(ClientError::Protocol);
        }
        s.selected = Some(protocol(s.negotiating.selected())?.clone());
        s.codecs = Some(codecs::Owner::new(s)?);
        if !s.suspended {
            s.active = s.notices.clone();
        }
        self.publish(s);
        Ok(())
    }
    // A new local control invalidates already captured hints before any await.
    // Mutations are not retried here. Resume cannot resurrect a retained epoch;
    // only a strictly newer signed notice may establish subsequent history.
    pub fn outgoing(&self, frame: &Value) -> Result<()> {
        self.readiness.outgoing(frame)?;
        let mut guard = self.state.lock().map_err(|_| ClientError::Protocol)?;
        let Some(s) = guard.as_mut() else {
            return Ok(());
        };
        if frame["cid"].as_str() != s.scope.conversation_id.as_deref()
            || frame["sid"].as_str() != s.scope.session_id.as_deref()
            || frame["connid"].as_str() != s.scope.connection_id.as_deref()
        {
            return Ok(());
        }
        match frame["type"].as_str() {
            Some("connection.end") => {
                s.ended = true;
                s.active.clear();
                s.version = s.version.wrapping_add(1);
            }
            Some("connection.update") => {
                s.version = s.version.wrapping_add(1);
                if connect_protocol::native_gates::is_gate(&frame["payload"]) {
                    controls::outgoing(s, frame)?;
                } else if frame["payload"]["action"] == "codec-renegotiate" {
                    codecs::outgoing(s, frame)?;
                }
            }
            Some("stream.unsubscribe") => {
                s.version = s.version.wrapping_add(1);
                let ids = frame["payload"]["strm_ids"]
                    .as_array()
                    .ok_or(ClientError::Protocol)?;
                codecs::unselect(s, ids);
                s.active.retain(|(_, publisher), n| {
                    *publisher
                        || !ids
                            .iter()
                            .any(|id| id.as_str() == Some(n.key.stream_id.as_str()))
                });
            }
            Some("stream.subscribe") => {
                s.version = s.version.wrapping_add(1);
            }
            _ => return Ok(()),
        }
        self.publish(s);
        Ok(())
    }
}
fn self_scope(scope: &CommandScope) -> [Option<&str>; 4] {
    [
        scope.conversation_id.as_deref(),
        scope.session_id.as_deref(),
        scope.connection_id.as_deref(),
        scope.operation_id.as_deref(),
    ]
}

#[cfg(test)]
pub(crate) mod tests;

mod codecs;
mod controls;
pub(super) mod io;
mod publication;
pub use io::{NativeVideoDatagram, NativeVideoDatagrams};
