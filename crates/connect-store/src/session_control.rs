//! Store consumers of confirmed Session views. The service owns execution.
use crate::{Actor, Store};
use connect_protocol::{membership::ContentKind, session_control::*, Error, Result};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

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

pub(crate) fn emit_transition(
    c: &Connection,
    owner: &str,
    operation: &str,
    conversation: &str,
    session_id: &str,
    action: &str,
    session: &SessionView,
    store: &Store,
) -> Result<()> {
    emit_transition_inner(
        c,
        owner,
        Some(operation),
        conversation,
        session_id,
        action,
        session,
        store,
    )
}
#[allow(clippy::too_many_arguments)]
fn emit_transition_inner(
    c: &Connection,
    owner: &str,
    operation: Option<&str>,
    conversation: &str,
    session_id: &str,
    action: &str,
    session: &SessionView,
    store: &Store,
) -> Result<()> {
    let recipients =
        crate::audience::source_members(c, conversation, ContentKind::Session, session_id)?;
    if !crate::conversations::capacity(c, recipients.len() as u64, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Session journal capacity exceeded",
        ));
    }
    let data =
        json!({"source_kind":"session","source_id":session_id,"session":session,"action":action});
    // Evaluate the owner's original epoch in this transaction before recording
    // the immutable facts. Only the owner's own row can disclose its operation.
    let mut owner_operation = None;
    if let Some(operation) = operation.filter(|_| recipients.iter().any(|id| id == owner)) {
        let original: bool = c.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM operations WHERE owner_id=?1 AND operation_id=?2 AND ledger_version=1)
             OR EXISTS(SELECT 1 FROM operations o
                JOIN operation_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
                JOIN participants p ON p.participant_id=m.participant_id AND p.membership_epoch=m.membership_epoch
                    AND p.identity_id=m.identity_id AND p.active=1
                WHERE o.owner_id=?1 AND o.operation_id=?2)",
            params![owner,operation], |row| row.get(0),
        ).map_err(|_| Error::storage())?;
        if original {
            owner_operation = Some((owner, operation));
        }
    }
    crate::events::session_journal::SessionJournal {
        conversation,
        kind: "session_control",
        revision: session.revision,
        data,
        source: json!({"kind":"connect-session-control","correlation_id":session_id}),
        record: None,
    }
    .append(
        c,
        recipients.iter().map(|id| (id.as_str(), None)),
        owner_operation,
    )
}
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
