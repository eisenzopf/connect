//! A refreshed credential epoch changes the admitted peer, never the original batch.
use super::*;

#[test]
fn session_codec_child_uses_the_observed_current_credential_epoch_and_never_the_original_one() {
    let pair = signal_fixture::CodecPair::new();
    let f = &pair.f;
    let mut request = pair.request.clone();
    let original = pair.leases[0].origin();
    let old = pair.first("before-refresh");
    let first = f.store.read_runtime_codec(&old).unwrap();
    assert_eq!(first.credential_metadata().actor.credential_id, f.keys[0]);
    drop(first);
    let next = bind_successor(f, &mut request);
    let (proof, plan) = admission(f, &request, original);
    let renewed = plan.targets()[0].next().clone();
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "codec-refresh")
        .unwrap();
    f.store
        .try_begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    let applied = attempt
        .applied(BTreeMap::from([(original.offer_record_id().into(), 2)]))
        .unwrap();
    f.store
        .try_record_native_credential_refresh_applied(&applied)
        .unwrap();
    drop(proof);
    assert!(f.store.read_runtime_codec(&old).is_err());
    let target = pair.first("rotated-codec-policy");
    assert!(Arc::ptr_eq(target.origin(), &renewed));
    assert!(!Arc::ptr_eq(target.origin(), original));
    let read = f.store.read_runtime_codec(&target).unwrap();
    assert_eq!(read.credential_metadata().actor.credential_id, next);
    let (prepared, mut slot) = f.store.prepare_runtime_codec(&target, &read).unwrap();
    assert_eq!(prepared.intent().operation_id, target.operation());
    drop(read);
    let read = f.store.read_runtime_codec(&target).unwrap();
    assert_eq!(read.credential_metadata().actor.credential_id, next);
    prepared.check_runtime_codec(&f.store, &read).unwrap();
    assert!(f.store.prepare_runtime_codec(&target, &read).is_err());
    slot.no_effect();
    drop(slot);
    assert!(f.store.read_runtime_codec(&old).is_err());
}
