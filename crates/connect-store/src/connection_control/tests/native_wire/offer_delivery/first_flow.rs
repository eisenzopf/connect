//! Real offer dispatch, grants and durable publication. The Core observation
//! is supplied here. Signed measurements require the server transport cases.
use super::*;
use crate::{NativeConnectionFlowFact as Fact, NativeConnectionFlowObservation};
use std::sync::atomic::{AtomicBool, Ordering};
mod journal;

struct Observation<F>(F);

impl<F: Fn() -> Fact + Send + Sync> NativeConnectionFlowObservation for Observation<F> {
    fn observe(&self) -> crate::Result<Fact> {
        Ok((self.0)())
    }
}

fn observed(lease: &crate::SessionOfferLease) -> Fact {
    Fact {
        runtime_connection_id: lease.origin().runtime_connection_id().into(),
        generation: lease.origin().generation(),
        stream_revision: 5,
        credential_revision: 1,
        observed_at_millis: chrono::Utc::now().timestamp_millis(),
        streams: vec!["audio".into()],
        negotiated_capabilities: serde_json::json!({"audio_codecs":[{"name":"g.711-mu"}]}),
    }
}

#[test]
fn ordinary_signed_offer_accepts_one_immutable_flow_and_keeps_the_committed_delivery() {
    use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
    let _exclusive = exclusive_unit_test();
    let pilot = PilotRun::start();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = rt.block_on(original(&f));
    let origin = lease.origin();
    let before = cursor(&f, &f.keys[1]);
    let mut fact = observed(&lease);
    let pending = f.store.try_native_media_read(origin, None).unwrap();
    assert!(f
        .store
        .record_native_connection_flow(origin, &pending, &Observation(|| fact.clone()))
        .is_err());
    drop(pending);
    rt.block_on(collision::confirm(
        &f, &db, audience, handle, effect, &lease,
    ));
    assert_eq!(f.count("connections"), 0);
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let first = f
        .store
        .record_native_connection_flow(origin, &read, &Observation(|| fact.clone()))
        .unwrap();
    assert!(first == fact);
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let check = thread_snapshot();
    fact.observed_at_millis -= 1;
    assert!(
        first
            == f.store
                .record_native_connection_flow(origin, &read, &Observation(|| fact.clone()))
                .unwrap()
    );
    let cost = thread_snapshot().since(check);
    assert_eq!(cost.statements, 0, "{cost:?}");
    assert_eq!(f.count("native_connection_flow_facts"), 0);
    assert_eq!(f.count("connections"), 0);
    let delivery = events(&f, &f.keys[1], &before);
    assert_eq!(delivery.len(), 1);
    assert_eq!(delivery[0].kind, "connection_ready");
    lease.retire();
    assert!(!read.current());
    assert!(f
        .store
        .record_native_connection_flow(origin, &read, &Observation(|| fact.clone()))
        .is_err());
    drop(read);
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn stale_or_changed_flow_cannot_poison_a_new_observation() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    collision::confirm(&f, &db, audience, handle, effect, &lease).await;
    let origin = lease.origin();
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let fact = observed(&lease);
    let record = |obs: &dyn NativeConnectionFlowObservation| {
        f.store.record_native_connection_flow(origin, &read, obs)
    };
    for change in [
        |v: &mut Fact| v.generation += 1,
        |v: &mut Fact| v.stream_revision -= 1,
        |v: &mut Fact| v.stream_revision += 1,
        |v: &mut Fact| v.runtime_connection_id.push('x'),
        |v: &mut Fact| v.streams.push("audio".into()),
    ] {
        let mut wrong = fact.clone();
        change(&mut wrong);
        assert!(record(&Observation(|| wrong.clone())).is_err());
    }
    let seen = AtomicBool::new(false);
    assert!(record(&Observation(|| {
        let mut next = fact.clone();
        if !seen.swap(true, Ordering::Relaxed) {
            next.observed_at_millis -= 1;
        }
        next
    }))
    .is_err());
    assert!(record(&Observation(|| fact.clone())).unwrap() == fact);
    drop(read);
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn even_a_second_matching_observation_cannot_commit_after_retirement() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    collision::confirm(&f, &db, audience, handle, effect, &lease).await;
    let origin = lease.origin();
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let fact = observed(&lease);
    let seen = AtomicBool::new(false);
    let outcome = f.store.record_native_connection_flow(
        origin,
        &read,
        &Observation(|| {
            if seen.swap(true, Ordering::Relaxed) {
                lease.retire();
            }
            fact.clone()
        }),
    );
    assert!(outcome.is_err());
    assert!(!read.current());
    drop(read);
    Arc::try_unwrap(db).ok().unwrap().close();
}
