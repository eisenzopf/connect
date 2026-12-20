//! Existing mutation implementations; network dispatch remains outside SQLite.
use super::invalid;
use crate::{Actor, Store};
use connect_protocol::{Operation, Outcome, Result};
use rusqlite::Connection;
pub(super) fn apply(
    c: &Connection,
    actor: &Actor,
    operation: &Operation,
    resources: &[String],
    store: &Store,
    create_id: Option<&str>,
) -> Result<Outcome> {
    let request_id = operation
        .request_id()
        .ok_or_else(|| invalid("Logical request ID is required"))?;
    match operation {
        Operation::ConnectionPrepare { request } => {
            crate::connection_control::apply(c, actor, request, store)
        }
        Operation::SessionControl { .. } | Operation::SessionDecision { .. } => {
            Err(invalid("Session commands require the installation runtime"))
        }
        Operation::ContactPairingStart {
            peer_identity_id,
            expires_at,
            ..
        } => crate::contacts::start(c, actor, peer_identity_id, *expires_at),
        Operation::ContactPairingComplete {
            pairing_id,
            challenge,
            ..
        } => crate::contacts::complete(c, actor, pairing_id, challenge),
        Operation::ContactPairingRevoke { pairing_id, .. } => {
            crate::contacts::revoke(c, actor, pairing_id)
        }
        Operation::SipDial { .. }
        | Operation::SipEnd { .. }
        | Operation::CallStart { .. }
        | Operation::CallEnd { .. } => Err(connect_protocol::Error::storage()),
        Operation::SessionInvite { .. }
        | Operation::SessionAccept { .. }
        | Operation::SessionReject { .. }
        | Operation::SessionCancel { .. }
        | Operation::SessionEnd { .. } => Err(connect_protocol::Error::new(
            "unsupported-feature",
            "Session commands require the runtime command host",
        )),
        Operation::AvailabilitySet {
            state,
            preferred_route,
            expires_at,
            ..
        } => crate::availability::set(c, actor, state, preferred_route.as_deref(), *expires_at)
            .map(Outcome::Availability),
        // These commit through their journal owners. Nothing here may write
        // the retired conversation, membership or message tables.
        Operation::Create { .. }
        | Operation::Membership { .. }
        | Operation::Send { .. }
        | Operation::MessageReceipt { .. }
        | Operation::ReceiptPreferencesSet { .. } => Err(connect_protocol::Error::storage()),
        Operation::Close { .. } => Err(connect_protocol::Error::new(
            "unavailable",
            "Use the installed Conversation owner",
        )),
        _ => Err(invalid("Unsupported mutation")),
    }
}
