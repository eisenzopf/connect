//! The production ordered lane and the in-process journal fixture. Only the
//! physical termination result is supplied by the test.
use super::*;
use crate::session_runtime::replace::telephone::{Physical, Registration};

async fn registered() -> (Rig, Registration, CancellationToken) {
    let r = rig();
    let original = o("phone-1");
    r.replacer
        .submit(r.slot, &grant(), submit("phone-1", 60_000))
        .unwrap();
    prepared(&r, "phone-1").await;
    let (candidate, generation) = r
        .media
        .effects
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Effect::Prepare {
                original: id,
                candidate,
                generation,
                ..
            } if *id == original => Some((candidate.clone(), *generation)),
            _ => None,
        })
        .unwrap();
    let (stamp, stop) = {
        let mut live = r.carriers.lock();
        let entry = live.get_mut(&original).unwrap();
        entry.telephone = Some(Box::default());
        let stamp = Registration {
            slot: r.slot,
            original,
            accepted: entry.accepted.clone().unwrap(),
            candidate,
            generation,
        };
        let stop = entry.start_telephone(&stamp).unwrap();
        assert!(entry.start_telephone(&stamp).is_none());
        (stamp, stop)
    };
    (r, stamp, stop)
}

#[tokio::test]
async fn settlement_before_cleanup_keeps_the_ticket_and_capacity_through_writer_failure() {
    let (r, stamp, stop) = registered().await;
    let owner = r.replacer.owner();
    let tenant = capacity_tenant(KEYS.tenant).unwrap();
    let pending = || owner.settlement_pending(r.slot, &stamp.original);
    r.sink.failing_finishes.store(100, Ordering::Release);
    assert_eq!(
        r.replacer.cancel(r.slot, &stamp.original),
        ReplaceStatus::CancelRequested
    );
    eventually("settlement parked", || stop.is_cancelled()).await;
    assert!(pending());
    assert_ne!(r.carriers.held(&tenant), Units::default());
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 0);
    assert_eq!(
        r.carriers.finish(&stamp.original, Finish::Cancelled),
        DurableOutcome::Deferred
    );
    assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
    assert!(!r.carriers.telephone_done(&stamp, Physical::Uncertain));
    eventually("writer failed twice", || {
        r.sink.finish_calls.load(Ordering::Acquire) >= 2
    })
    .await;
    assert!(pending());
    assert_eq!(r.sink.writes().finishes, 0);
    assert_ne!(r.carriers.held(&tenant), Units::default());
    assert!(finished(&r, "phone-1").is_none());
    r.sink.failing_finishes.store(0, Ordering::Release);
    eventually("writer recovered", || {
        finished(&r, "phone-1").is_some() && !pending()
    })
    .await;
    let record = finished(&r, "phone-1").unwrap();
    assert_eq!(record.accepted, stamp.accepted);
    assert_eq!(record.state, DurableState::Cancelled);
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    assert_eq!(r.carriers.held(&tenant), Units::default());
    r.stop.cancel();
}

#[tokio::test]
async fn stale_cleanup_cannot_resolve_the_call_or_release_its_ticket() {
    let (r, stamp, stop) = registered().await;
    let owner = r.replacer.owner();
    let other = owner
        .open(SessionKey {
            tenant: TenantId::new("tnt").unwrap(),
            session: SessionId::new("other").unwrap(),
        })
        .unwrap();
    let mut other_record = stamp.accepted.clone();
    other_record.accepted_revision += 1;
    r.carriers
        .lock()
        .get(&stamp.original)
        .unwrap()
        .request_discard(other, &stamp.candidate);
    r.carriers
        .lock()
        .get(&stamp.original)
        .unwrap()
        .request_discard(stamp.slot, &c("foreign"));
    assert!(!stop.is_cancelled());
    r.replacer.cancel(r.slot, &stamp.original);
    eventually("settlement parked", || stop.is_cancelled()).await;
    for wrong in [
        Registration {
            slot: other,
            ..stamp.clone()
        },
        Registration {
            candidate: c("foreign"),
            ..stamp.clone()
        },
        Registration {
            original: o("phone-2"),
            ..stamp.clone()
        },
        Registration {
            generation: stamp.generation + 1,
            ..stamp.clone()
        },
        Registration {
            accepted: other_record,
            ..stamp.clone()
        },
    ] {
        assert!(!r.carriers.telephone_done(&wrong, Physical::Gone));
        assert!(owner.settlement_pending(r.slot, &stamp.original));
        assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 0);
    }
    assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
    assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
    eventually("uncertain persisted", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Unknown
    );
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn cleanup_before_settlement_waits_for_the_owner_decision() {
    let (r, stamp, stop) = registered().await;
    assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
    assert!(!r.carriers.telephone_done(&stamp, Physical::Uncertain));
    assert_eq!(
        r.carriers.finish(&stamp.original, Finish::Cancelled),
        DurableOutcome::Deferred
    );
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 0);
    assert!(!stop.is_cancelled());
    r.replacer.cancel(r.slot, &stamp.original);
    eventually("cancel persisted", || finished(&r, "phone-1").is_some()).await;
    assert!(stop.is_cancelled());
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Cancelled
    );
    assert_eq!(r.sink.writes().finishes, 1);
    assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
    r.stop.cancel();
}
