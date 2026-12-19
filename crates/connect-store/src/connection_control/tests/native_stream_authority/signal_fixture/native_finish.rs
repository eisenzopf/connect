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
fn installed_webrtc_finish_bounds_each_append_and_rolls_back_crossed_ready() {
    let Room { f, mut request, .. } = open_room(
        RoomKind::Signal { telephone: false },
        EndpointTransport::Webrtc,
    );
    let PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
        panic!()
    };
    wire.offer["substrate"] = json!("websocket+webrtc");
    wire.offer["substrate_setup"] = json!({"kind":"websocket+webrtc","sdp":"v=0\r\no=- 111 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 0\r\nc=IN IP4 0.0.0.0\r\na=ice-ufrag:testU\r\na=ice-pwd:testControlledIcePassword123456789\r\na=fingerprint:sha-256 SAME-IDENTITY-111\r\na=setup:actpass\r\na=mid:0\r\na=sendrecv\r\na=rtcp-mux\r\na=rtpmap:0 PCMU/8000\r\n"});
    let wire = wire.clone();
    let store = &f.store;
    store
        .bind_session_writer(f.signal_writer.as_ref().unwrap())
        .unwrap();
    let key = &f.keys[0];
    let proof = f.admit(&request);
    let refused = measure(store, "no negotiated transport", false, || {
        store.prepare_native_offer_with_peer(key, &proof, None)
    });
    assert!(matches!(refused, Err(e) if e.code == "unsupported-media-profile"));
    let endpoint = store
        .select_native_endpoint_with_peer(key, &proof, EndpointTransport::Webrtc)
        .unwrap();
    let prepared = measure(store, "prepare", true, || {
        store.prepare_connection_with_peer(key, wire, endpoint, &proof)
    })
    .unwrap();
    assert_eq!(prepared.command_type, "connection.prepare");
    let admitted = measure(store, "admit", true, || {
        store.accept_native_offer_with_peer(key, &proof)
    })
    .unwrap();
    let (lease, started) = measure(store, "begin", true, || {
        store.begin_native_offer_with_peer(key, &proof)
    })
    .unwrap()
    .unwrap();
    assert_eq!(admitted.record_id, started.record_id);
    assert_eq!(started.state, OperationState::Preparing);
    let origin = store
        .native_media_origin_with_peer(key, &proof, &lease)
        .unwrap();
    drop(proof);
    let writer = store
        .resume_native_offer_activation_authority(
            key,
            &origin,
            &lease,
            &AuthorityWait::new(Duration::from_secs(2)),
        )
        .unwrap();
    let read = store
        .native_media_read_with_peer(&origin, None, &writer)
        .unwrap();
    let ready = runtime_ready(&lease, read.target());
    let wrong = RuntimeReady(
        crate::NativeReadyObservation {
            handoff_preparation: true,
            ..ready.0.clone()
        },
        ready.1.clone(),
    );
    let complete = |observation: &dyn NativeOfferRuntimeObservation| {
        store.complete_native_offer_with_peer(key, &lease, &writer, observation)
    };
    let refused = measure(store, "wrong purpose", false, || complete(&wrong));
    assert!(matches!(refused, Err(e) if e.code == "forbidden"));
    let lost = LostReady(&ready, AtomicUsize::new(0));
    let aborted = measure(store, "lost generation at commit", true, || complete(&lost));
    assert!(matches!(aborted, Err(e) if e.code == "forbidden"));
    assert_eq!(lost.1.load(Ordering::SeqCst), 2);
    let done = measure(store, "ready", true, || complete(&ready)).unwrap();
    assert_eq!(done.record_id, started.record_id);
    assert_eq!(done.revision, started.revision + 1);
    assert_eq!(done.effects.len(), 1);
    assert_eq!(done.effects[0].id, lease.effect_id());
    assert_eq!(done.state, OperationState::Completed);
    drop(read);
    drop(writer);
    let retired = Retired(lease.runtime_connection_id().into(), lease.generation());
    let crossed = Retired(retired.0.clone(), retired.1 + 1);
    let refused = measure(store, "crossed retirement", false, || {
        store.settle_native_offer_cleanup(&lease, &crossed)
    });
    assert!(matches!(refused, Err(e) if e.code == "forbidden"));
    measure(store, "retire", true, || {
        store.settle_native_offer_cleanup(&lease, &retired)
    })
    .unwrap();
    measure(store, "late retirement", false, || {
        store.settle_native_offer_cleanup(&lease, &retired)
    })
    .unwrap();
    let proof = f.admit(&request);
    let replay = measure(store, "replay", false, || {
        store.accept_native_offer_with_peer(key, &proof)
    })
    .unwrap();
    assert_eq!(replay.state, OperationState::Completed);
    assert_eq!(replay.record_id, done.record_id);
    assert_eq!(replay.effects, done.effects);
    assert!(measure(store, "no redispatch", false, || store
        .begin_native_offer_with_peer(key, &proof))
    .unwrap()
    .is_none());
    drop(proof);
    store
        .revoke(&store.revalidate(&f.admin).unwrap(), key)
        .unwrap();
    assert!(measure(store, "revoked", false, || admit(&f, &request)).is_err());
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
