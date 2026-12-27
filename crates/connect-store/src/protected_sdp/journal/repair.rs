//! Explicit restart of an existing WebRTC attachment. The authenticated
//! journal and live writer consume the same v3 steps. Only a newly committed
//! Start can yield a lease, and recovery never invokes the selected effect.
use super::{conflict, Receipt, State};
use connect_orchestration::{
    typed::connection_selection::{
        step, ConnectionTransport as Transport, Event, GuardValues, State as Chart,
    },
    Effect,
};
use connect_protocol::{webrtc_ice_restart::MAX_ICE_GENERATION, Error, Result};

pub(super) enum Authority<'a> {
    Live(&'a dyn Fn() -> bool),
    // Only used while folding an authenticated original and attempt.
    Recorded,
}

fn binding(state: &State, receipt: &Receipt) -> bool {
    let b = &state.binding;
    let original = &receipt.source.binding;
    b.connection == original.connection
        && b.parent == original.parent
        && b.session == original.session
        && b.conversation == original.conversation
        && b.generation == original.generation
        && b.revision == original.revision
        && b.expected == original.expected
        && !receipt.source.core_connection.is_empty()
}

pub(super) fn begin(
    state: &State,
    receipt: &Receipt,
    now: i64,
    authority: Authority<'_>,
) -> Result<Transport> {
    let valid = match authority {
        Authority::Live(current) => current(),
        Authority::Recorded => receipt.original > 0 && receipt.source.epoch > 0,
    };
    let guards = GuardValues {
        event_binding_matches_fact_binding: binding(state, receipt),
        fact_current_authority: valid
            && now >= receipt.source.created
            && now < receipt.source.expires,
        ..Default::default()
    };
    let (next, selected) = step(
        Chart {
            connection_transport: state.transport,
            ..Default::default()
        },
        Event::ConnectionUpdateIceRestart,
        &guards,
    )
    .map_err(|_| Error::forbidden())?;
    if next.connection_transport != Transport::Repairing
        || !matches!(selected.effects, [Effect::AdapterRepairOriginalConnection])
    {
        return Err(Error::storage());
    }
    Ok(next.connection_transport)
}

/// A signed Committed is produced only from the original engine observation.
/// The answer alone or a previous counter cannot select native.repaired.
pub(super) fn observed(state: &State, receipt: &Receipt, generation: u64) -> Result<Transport> {
    let b = &state.binding;
    let guards = GuardValues {
        event_custody_matches_fact_custody: b.record == receipt.source.binding.record
            && b.operation == receipt.source.binding.operation
            && b.runtime.as_ref() == Some(&receipt.source.runtime)
            && b.attempt.is_some()
            && b.effect.is_some()
            && state.attempt_seq.is_some_and(|seq| seq > receipt.original),
        event_binding_matches_fact_binding: binding(state, receipt),
        event_applied_witness: b.local.is_some()
            && b.answer.is_some()
            && b.expected.checked_add(1) == Some(generation)
            && generation <= MAX_ICE_GENERATION,
        ..Default::default()
    };
    let (next, selected) = step(
        Chart {
            connection_transport: state.transport,
            ..Default::default()
        },
        Event::NativeRepaired,
        &guards,
    )
    .map_err(|_| conflict())?;
    if next.connection_transport != Transport::Negotiated || !selected.effects.is_empty() {
        return Err(Error::storage());
    }
    Ok(next.connection_transport)
}

#[cfg(test)]
#[test]
#[allow(clippy::unwrap_used)]
fn restart_and_repaired_require_current_binding_and_original_witness() {
    use crate::protected_sdp::{tests::committed_ice, Vault};
    let (dir, ids, id) = committed_ice();
    let path = dir.path().join("state.sqlite3");
    let store = crate::Store::open(&path, connect_protocol::Limits::default()).unwrap();
    let c =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let activation = Vault::begin_activation(&store, &ids, &c).unwrap();
    let receipt = activation.vault.ice.by_record(&id).unwrap();
    let completed = receipt.lock().unwrap().clone();
    assert_eq!(completed.transport, Transport::Negotiated);
    assert!(observed(&completed, &receipt, 1).is_err());

    // Probe the two selectors against the authenticated admission and the
    // original, already committed outcome. None of these folds issues IO.
    let mut before = completed.clone();
    before.transport = Transport::Usable;
    before.binding = receipt.source.binding.clone();
    before.attempt_seq = None;
    let at = receipt.source.created;
    let live = || true;
    assert!(begin(&before, &receipt, at, Authority::Live(&|| false)).is_err());
    assert!(begin(
        &before,
        &receipt,
        receipt.source.expires,
        Authority::Recorded
    )
    .is_err());
    let issued = begin(&before, &receipt, at, Authority::Live(&live)).unwrap();
    assert_eq!(issued, Transport::Repairing);
    assert_eq!(
        begin(&before, &receipt, at, Authority::Recorded).unwrap(),
        issued
    );
    before.binding.connection.push_str("-crossed");
    assert!(begin(&before, &receipt, at, Authority::Recorded).is_err());

    let mut ready = completed;
    ready.transport = issued;
    assert!(begin(&ready, &receipt, at, Authority::Live(&live)).is_err());
    assert_eq!(
        observed(&ready, &receipt, 1).unwrap(),
        Transport::Negotiated
    );
    assert!(observed(&ready, &receipt, 2).is_err());
    let mut crossed = ready.clone();
    crossed.binding.generation += 1;
    assert!(observed(&crossed, &receipt, 1).is_err());
    let mut stale = ready.clone();
    stale.binding.runtime = None;
    assert!(observed(&stale, &receipt, 1).is_err());
    ready.binding.answer = None;
    assert!(observed(&ready, &receipt, 1).is_err());
}
