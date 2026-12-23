//! The installation owns outbound SIP intent and starts each physical action
//! at most once. Claims survive a crash. Preparation and the final wire gate
//! are local to the claimant and can never authorize another installation.
use crate::{Actor, Store};
use connect_protocol::{Error, Result, Session, SipLeg};
use rusqlite::Connection;
use std::sync::Arc;
mod commands;
mod dispatch;
#[cfg(feature = "test-support")]
mod fixture;
pub(crate) mod journal;
mod termination;
mod worker;
pub(crate) use commands::{members, original, owner, saved, stage};
pub(crate) fn source_revision(c: &Connection, cid: &str, id: &str) -> Result<i64> {
    let index = required(c)?;
    let state = index.read()?;
    Ok(state
        .legs
        .get(id)
        .filter(|r| r.scope.cid == cid)
        .ok_or_else(Error::forbidden)?
        .revision)
}
pub use termination::SipConnectionEnd;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SipLegAction {
    Start,
    End,
}

#[derive(Clone, Debug)]
pub struct SipLegJob {
    pub leg: SipLeg,
    pub credential_id: String,
    pub actor_id: String,
    pub action: SipLegAction,
    /// Exact claimed end generation, distinct from the dialer's authority.
    pub end_intent_id: Option<String>,
}

fn err<T>(_: T) -> Error {
    Error::storage()
}
fn unavailable() -> Error {
    Error::new(
        "authority-unavailable",
        "SIP requires the mounted telephone journal",
    )
}
fn conflict() -> Error {
    Error::new("conflict", "SIP leg generation changed")
}
fn required(c: &Connection) -> Result<Arc<journal::Index>> {
    Ok(crate::voice::journal::installed(c)
        .ok_or_else(unavailable)?
        .sip
        .clone())
}
pub(crate) fn status(c: &Connection, conversation_id: &str, id: &str) -> Result<SipLeg> {
    let row = required(c)?.row(id)?;
    if row.leg.conversation_id != conversation_id {
        return Err(Error::forbidden());
    }
    Ok(SipLeg {
        custody: row.custody(),
        ..row.leg
    })
}
fn require_dial_authority(actor: &Actor, session: &Session) -> Result<()> {
    if actor.identity_id != session.initiator_id
        || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
    {
        return Err(Error::forbidden());
    }
    if session.media != ["audio"] {
        return Err(Error::new(
            "unsupported-media-profile",
            "SIP origination supports audio-only Sessions",
        ));
    }
    Ok(())
}

fn permitted_dial<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Err(error) if error.code == "unsupported-media-profile" => Ok(None),
        other => crate::media_end::permitted(other),
    }
}

fn valid_destination(value: &str) -> bool {
    (5..=256).contains(&value.len())
        && value.starts_with("sip:")
        && value.bytes().all(|byte| byte.is_ascii_graphic())
        && !value.contains(['<', '>', '\\', '"'])
}

#[cfg(test)]
pub(crate) fn evidence(
    c: &Connection,
    id: &str,
) -> Result<(
    (String, String),
    Vec<(String, u64)>,
    Option<(String, String)>,
)> {
    let row = required(c)?.row(id)?;
    Ok((
        (row.scope.actor, row.credential),
        row.audience
            .into_iter()
            .map(|a| (a.participant, a.epoch))
            .collect(),
        row.end.map(|intent| (intent.credential, intent.request)),
    ))
}

#[cfg(test)]
mod tests;
