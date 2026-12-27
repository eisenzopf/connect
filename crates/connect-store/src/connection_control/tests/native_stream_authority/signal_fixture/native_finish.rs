//! Exercise the real installed Store writer with a controlled engine observation.
//! Each measured call owns at most one append. Keep this connection's SQL
//! independent of parallel installations and never retain statement values.
use super::*;
use crate::append_budget::{trace, Cost, COUNTS};
use crate::{NativeOfferObservation, NativeOfferRuntimeObservation};
use connect_protocol::{native_streams::CodecBinding, transitions::OperationAction};
use native_wire::offer_statements::{runtime_ready, RuntimeReady};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn native_cost_never_counts_a_write_bearing_cte_as_a_read() {
    COUNTS.set(Cost::default());
    trace("WITH /*completed replacements only*/ RECURSIVE ancestry(id) AS (SELECT 'connection-native') DELETE FROM native_replacements");
    trace("WITH d AS (SELECT 1) UPDATE connections SET revision=2");
    let cost = COUNTS.take();
    assert_eq!((cost.reads, cost.other), (0, 2));
}

// SELECTs each installed native step may issue (OPS-001). These are today's
// measured counts, a ratchet: a new read fails here, and each read removed
// from the installed path lowers its bound (independent review, ALIGN-011).
fn read_bound(label: &str) -> u64 {
    match label {
        "prepare" => 26,
        "admit" => 16,
        "begin" => 9,
        "wrong purpose" => 10,
        "lost generation at commit" | "ready" => 11,
        "restored preparation" | "restored handoff" | "no negotiated transport" | "retire" => 2,
        "late retirement" | "replay" | "no redispatch" => 1,
        "withdrawn handoff" | "withdrawn preparation" | "crossed retirement" | "revoked" => 0,
        other => panic!("native step {other} has no read bound"),
    }
}

fn measure<T>(store: &Store, label: &str, append: bool, apply: impl FnOnce() -> T) -> T {
    let n = u64::from(append);
    let (value, cost) =
        crate::append_budget::measure_cost(store, &format!("native {label}"), (n, n), apply);
    assert!(
        cost.reads <= read_bound(label),
        "native {label}: {} reads exceed the bound {}",
        cost.reads,
        read_bound(label)
    );
    value
}

struct LostReady<'a>(&'a RuntimeReady, AtomicUsize);
impl NativeOfferRuntimeObservation for LostReady<'_> {
    fn observe(&self) -> Result<NativeOfferObservation> {
        let mut ready = self.0 .0.clone();
        if self.1.fetch_add(1, Ordering::SeqCst) != 0 {
            ready.generation += 1;
        }
        Ok(NativeOfferObservation::Ready(ready))
    }
    fn bindings(&self) -> Result<Vec<CodecBinding>> {
        self.0.bindings()
    }
}
struct Retired(String, u64);
impl NativeOfferRuntimeObservation for Retired {
    fn observe(&self) -> Result<NativeOfferObservation> {
        Ok(NativeOfferObservation::Retired {
            runtime_connection_id: self.0.clone(),
            generation: self.1,
        })
    }
}

#[test]
fn installed_handoff_receipt_requires_current_named_permission_on_replay() {
    let Room { f, mut request, .. } = open_room(RoomKind::Handoff, EndpointTransport::Quic);
    let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
        panic!()
    };
    offer.offer["handoff_preparation"] = json!({"profile":"connect-handoff-preparation-v1"});
    let operation_id = offer.operation_id.clone();
    let preparation_id = PrepareRequest::new(offer.clone(), f.endpoints[0].clone()).preparation_id;
    let store = &f.store;
    let key = &f.keys[0];
    store
        .bind_session_writer(f.signal_writer.as_ref().unwrap())
        .unwrap();
    let (lease, _origin) =
        native_wire::offer_statements::complete_offer(&f, 0, &request, &mut |_| {});
    let read = || {
        store.execute_operation_action(
            key,
            OperationAction::Get {
                operation_id: operation_id.clone(),
            },
        )
    };
    let preparation = || {
        store.execute_operation_action(
            key,
            OperationAction::Get {
                operation_id: preparation_id.clone(),
            },
        )
    };
    let prepared = preparation().unwrap();
    let done = read().unwrap();
    assert_eq!(done.record_id, lease.record_id());
    assert_eq!(
        done.result.as_ref().unwrap()["handoff_preparation"]["prepared_muted"],
        true
    );
    let actor = store.revalidate(key).unwrap();
    let admin = store.revalidate(&f.admin).unwrap();
    let mut restricted = actor.scope.operations.clone();
    restricted.retain(|p| p != "session.handoff");
    assert!(restricted.iter().any(|p| p == "connection.offer"));
    store
        .set_credential_operations_for_test(&admin, &actor.identity_id, key, &restricted)
        .unwrap();
    assert!(
        matches!(measure(store, "withdrawn handoff", false, read), Err(e) if e.code == "forbidden")
    );
    assert!(
        matches!(measure(store, "withdrawn preparation", false, preparation), Err(e) if e.code == "forbidden")
    );
    store
        .set_credential_operations_for_test(
            &admin,
            &actor.identity_id,
            key,
            &actor.scope.operations,
        )
        .unwrap();
    assert_eq!(
        measure(store, "restored preparation", false, preparation).unwrap(),
        prepared
    );
    let replay = measure(store, "restored handoff", false, read).unwrap();
    assert_eq!(replay, done);
}
