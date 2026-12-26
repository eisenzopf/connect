//! The private reservation keeps the signed offer key and its random Core
//! port. Neither a dropped route nor a process restart confirms physical End.
use super::*;
use connect_durable::OpKey;
use serde_json::Value;

pub(super) struct Issued {
    op: OpKey,
    port: String,
}

/// Called with the one-use Ready receipt, after checking its original,
/// controller marker and signed muted outcome. Never retain the live lease.
pub(crate) fn bind(
    owner: &InstallationOwnership,
    parent: &str,
    origin: &crate::NativeMediaOrigin,
    op: OpKey,
) -> Result<()> {
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let mut state = index.0.write().map_err(err)?;
    let (control, runtime, leg) = state.links.binding(parent).ok_or_else(Error::forbidden)?;
    if !owner.current()
        || runtime != owner.runtime_epoch()
        || control.restore
        || control.id != parent
        || control.session != origin.session_id()
        || leg.offer.is_none()
        || leg.sip_policy.is_some()
        || leg.connection != origin.connection_id()
        || leg.participant != origin.participant_id()
        || leg.epoch != origin.membership_epoch()
        || origin.generation() != 1
        || origin.runtime_connection_id().is_empty()
        || state.native_candidates.contains_key(parent)
        || state.shut_off.contains(parent)
    {
        return Err(Error::forbidden());
    }
    state.native_candidates.insert(
        parent.into(),
        Issued {
            op,
            port: origin.runtime_connection_id().into(),
        },
    );
    Ok(())
}

/// An applied return ends the consultant's private leg. Withdraw only that
/// original. Its adapter then closes the route and records the release that
/// completion waits for. Returns the port that has to disappear. A telephone
/// leg has no signed offer here: its own host ends that call.
pub(crate) fn withdraw(owner: &InstallationOwnership, parent: &str) -> Result<Option<String>> {
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    let (session, connection, port) = {
        let mut state = index.0.write().map_err(err)?;
        if state.links.binding(parent).is_some() {
            state.shut_off.insert(parent.into());
        }
        let Some(issued) = state.native_candidates.get(parent) else {
            return Ok(state.sip.port(parent));
        };
        let (control, _, leg) = state.links.binding(parent).ok_or_else(Error::forbidden)?;
        (
            control.session.clone(),
            leg.connection.clone(),
            issued.port.clone(),
        )
    };
    owner
        .session_offers
        .withdraw_private(&session, &connection, &port, parent)?;
    Ok(Some(port))
}

/// Whether this process has shut off the private device of `parent`.
pub(crate) fn shut_off(owner: &InstallationOwnership, parent: &str) -> Result<bool> {
    let Some(index) = owner.private_executions.get() else {
        return Ok(false);
    };
    Ok(index.0.read().map_err(err)?.shut_off.contains(parent))
}

fn matches_port(port: &Value, expected: &str, leg: &links::Candidate) -> bool {
    leg.offer.is_some()
        && leg.sip_policy.is_none()
        && port.get("source_kind").is_none()
        && port["connection_id"] == leg.connection
        && port["runtime_connection_id"] == expected
        && port["generation"] == 1
        && port["participant_id"] == leg.participant
        && port["membership_epoch"] == leg.epoch
        && port["endpoint_id"] == leg.endpoint
        && port["device_id"] == leg.device
}

/// Some(false) means the exact Session original is still awaiting its signed
/// release. A different connection or command can never settle that wait.
pub(crate) fn released(
    owner: &InstallationOwnership,
    parent: &str,
    runtime: &str,
    port: &Value,
) -> Result<Option<bool>> {
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    let op = {
        let state = index.0.read().map_err(err)?;
        let Some(issued) = state.native_candidates.get(parent) else {
            return Ok(None);
        };
        let (control, epoch, leg) = state.links.binding(parent).ok_or_else(Error::forbidden)?;
        if !owner.current()
            || epoch != runtime
            || epoch != owner.runtime_epoch()
            || control.id != parent
            || control.restore
            || !matches_port(port, &issued.port, leg)
        {
            return Err(Error::forbidden());
        }
        issued.op
    };
    let writer = owner
        .session_writer
        .get()
        .and_then(|w| w.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let id = port["connection_id"]
        .as_str()
        .ok_or_else(Error::forbidden)?;
    let confirmed = writer.device_offer_released(id, op).map_err(err)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some(confirmed))
}

#[test]
fn a_return_cannot_retire_another_private_incarnation() {
    let leg = links::Candidate {
        connection: "candidate".into(),
        tenant: None,
        credential: "operator".into(),
        primary: "host".into(),
        endpoint: "desk".into(),
        revision: 1,
        device: "device".into(),
        participant: "consultant".into(),
        epoch: 4,
        audience: "[]".into(),
        offer: Some("{}".into()),
        sip_policy: None,
    };
    let port = serde_json::json!({"connection_id":"candidate","runtime_connection_id":"original",
        "participant_id":"consultant","membership_epoch":4,"generation":1,
        "endpoint_id":"desk","device_id":"device"});
    assert!(matches_port(&port, "original", &leg));
    for key in [
        "connection_id",
        "runtime_connection_id",
        "generation",
        "participant_id",
        "membership_epoch",
        "endpoint_id",
        "device_id",
        "source_kind",
    ] {
        let mut other = port.clone();
        other[key] = Value::from("other");
        assert!(!matches_port(&other, "original", &leg), "{key}");
    }
}
