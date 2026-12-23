//! Historical private candidates stay private. Only the exact predecessor
//! named by a new selection, or the current primary's presence, can cross an
//! additional floor. Check every floor, including simultaneous restrictions.
use super::*;
use crate::runtime_membership::topology::{self, attempts::control};
use crate::transitions::private_execution::floor;
use connect_protocol::transitions::TransitionRequest;
use serde_json::Value;

pub(super) fn blocks(
    c: &Connection,
    runtime: &str,
    origin: &NativeMediaOrigin,
    request: &TransitionRequest,
    parent: Option<&str>,
    handoff: &str,
    plan: &Value,
    published_presence: bool,
) -> Result<bool> {
    let id = origin.connection_id();
    for claim in floor::restrictions(c, id)? {
        if Some(claim.record.as_str()) == parent {
            continue;
        }
        if claim.candidate {
            // The handoff's own issuer speaks in public by an earlier handoff
            // that ended this very invitation. It is spent, whatever followed.
            if request.connection_id.as_deref() == Some(id)
                && occupancy::admitted_from(c, runtime, &request.session_id, &claim.record, id)?
            {
                continue;
            }
            if let Some(parent) = parent.filter(|_| request.connection_id.as_deref() == Some(id)) {
                if predecessor(c, runtime, parent, &request.session_id, &claim.record, id)? {
                    continue;
                }
            }
        } else if published_presence
            && plan["handoff"]["incoming"] == origin.runtime_connection_id()
        {
            let Some(next) = control::parent(c, &claim.record)? else {
                return Ok(true);
            };
            if next.progress.command == "session.consult"
                && next.progress.session == request.session_id
                && next.admission.connection.as_deref() == Some(id)
            {
                if let (Some(retained), Some(selection)) = (
                    plan["handoff"]["retained"].as_str(),
                    floor::selection(c, &claim.record, runtime, false)?,
                ) {
                    if same_primary(
                        &selection,
                        handoff,
                        retained,
                        id,
                        origin.runtime_connection_id(),
                        origin.generation(),
                        origin.participant_id(),
                        origin.membership_epoch(),
                    ) {
                        continue;
                    }
                }
            }
        }
        return Ok(true);
    }
    Ok(false)
}

fn predecessor(
    c: &Connection,
    runtime: &str,
    parent: &str,
    session: &str,
    candidate: &str,
    id: &str,
) -> Result<bool> {
    let Some(selection) = floor::selection(c, parent, runtime, true)? else {
        return Ok(false);
    };
    let Some(previous) = selection["predecessor_handoff_record"].as_str() else {
        return Ok(false);
    };
    let Some(original) = control::parent(c, previous)? else {
        return Ok(false);
    };
    if original.progress.session != session || original.progress.command != "session.handoff" {
        return Ok(false);
    }
    let intent: Value =
        serde_json::from_str(&original.admission.intent).map_err(|_| Error::storage())?;
    Ok(
        intent["payload_extensions"]["consultation_record_id"] == candidate
            && topology::settled(c, previous)?.is_some_and(|d| d.admitted_first(session, id)),
    )
}

fn same_primary(
    selection: &Value,
    handoff: &str,
    retained: &str,
    connection: &str,
    runtime: &str,
    generation: u64,
    participant: &str,
    epoch: u64,
) -> bool {
    selection["predecessor_handoff_record"] == handoff
        && selection["remote"]["runtime_connection_id"] == retained
        && selection["private"].as_array().is_some_and(|slots| {
            slots.iter().any(|s| {
                s["connection_id"] == connection
                    && s["runtime_connection_id"] == runtime
                    && s["generation"] == generation
                    && s["participant_id"] == participant
                    && s["membership_epoch"] == epoch
            })
        })
}

#[test]
fn successor_presence_requires_the_same_pair_and_exact_primary_incarnation() {
    let original = serde_json::json!({
        "predecessor_handoff_record":"prior",
        "remote":{"runtime_connection_id":"retained"},
        "private":[{"connection_id":"new","runtime_connection_id":"port","generation":4,
            "participant_id":"alice","membership_epoch":8}]
    });
    let matches = |selected: &Value| {
        same_primary(selected, "prior", "retained", "new", "port", 4, "alice", 8)
    };
    assert!(matches(&original));
    for field in [
        "/predecessor_handoff_record",
        "/remote/runtime_connection_id",
        "/private/0/connection_id",
        "/private/0/runtime_connection_id",
        "/private/0/generation",
        "/private/0/participant_id",
        "/private/0/membership_epoch",
    ] {
        let mut other = original.clone();
        *other.pointer_mut(field).unwrap() = Value::Null;
        assert!(!matches(&other), "{field}");
    }
    let mut split = original.clone();
    split["private"]
        .as_array_mut()
        .unwrap()
        .push(original["private"][0].clone());
    split["private"][0]["generation"] = serde_json::json!(3);
    split["private"][1]["membership_epoch"] = serde_json::json!(7);
    assert!(!matches(&split));
}
