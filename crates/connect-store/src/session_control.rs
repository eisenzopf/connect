//! Store consumers of confirmed Session views. The service owns execution.
use crate::{Actor, Store};
use connect_protocol::{membership::ContentKind, session_control::*, Error, Result};
use rusqlite::Connection;
use serde_json::Value;

fn conflict() -> Error {
    Error::new("conflict", "Session intent or topology revision conflicts")
}
pub(crate) mod ending;
fn owner(c: &Connection, cid: &str, sid: &str) -> Result<String> {
    crate::audience::source_owner(c, cid, ContentKind::Session, sid)?.ok_or_else(Error::forbidden)
}
pub(crate) fn manager(c: &Connection, actor: &Actor, r: &Request) -> Result<()> {
    require_manager(actor, &owner(c, &r.conversation_id, &r.session_id)?)
}
fn require_manager(actor: &Actor, owner: &str) -> Result<()> {
    if owner == actor.identity_id || actor.permits("session.manage") || actor.permits("admin") {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}
fn codecs<'a>(value: &'a Value, kind: &str) -> Vec<&'a str> {
    value
        .get(kind)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}
fn supported_codec(kind: &str, codec: &str) -> bool {
    match kind {
        "audio" => matches!(codec, "opus" | "g.711-mu" | "g.711-a"),
        "video" | "screen" => codec == "vp8",
        "data" => codec == "reliable-ordered",
        _ => false,
    }
}
pub(crate) fn supports(offer: &Value, answer: &Value, kinds: &[String]) -> bool {
    kinds.iter().any(|kind| {
        codecs(answer, kind)
            .iter()
            .any(|codec| supported_codec(kind, codec) && codecs(offer, kind).contains(codec))
    })
}
pub(crate) fn view(c: &Connection, cid: &str, sid: &str) -> Result<SessionView> {
    Ok(projection(c, cid, sid)?.session)
}

pub(crate) mod projected;
pub(crate) use projected::{projection, SessionProjection};

impl Store {
    pub fn session_view(&self, credential: &str, cid: &str, sid: &str) -> Result<SessionView> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let actor = crate::identity::actor_from_connection(tx, credential)?;
            actor.require("session_get")?;
            crate::audience::require(tx, &actor, cid, ContentKind::Session, sid)?;
            view(tx, cid, sid)
        })
    }
}

#[cfg(test)]
#[path = "session_control_tests.rs"]
mod tests;
