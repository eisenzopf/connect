//! Somebody else's completed move takes one step on this connection too. The
//! Session follows it whatever this connection is doing at that moment.
use super::*;
use crate::NativeMediaOrigin;

fn revision(origin: &NativeMediaOrigin) -> u64 {
    origin.retained_stream_revision_for_test().unwrap()
}

#[test]
fn a_step_during_an_open_control_applies_when_that_control_ends() {
    let pair = signal_fixture::CodecPair::new();
    let f = &pair.f;
    let origin = pair.leases[0].origin();
    let start = revision(origin);
    let target = pair.first("open-during-the-move");
    let read = f.store.read_runtime_codec(&target).unwrap();
    let (_, mut slot) = f.store.prepare_runtime_codec(&target, &read).unwrap();
    drop(read);

    // Two moves of others complete before the control has an answer.
    for before in [start, start + 1] {
        origin
            .observe_other_move(before, before + 1, Vec::new())
            .unwrap();
    }
    assert_eq!(
        revision(origin),
        start,
        "the open control keeps its revision"
    );
    slot.no_effect();
    drop(slot);
    assert_eq!(revision(origin), start + 2);

    // Nothing is open now, so the next step applies at once and only once.
    let next = start + 2;
    origin
        .observe_other_move(next, next + 1, Vec::new())
        .unwrap();
    assert_eq!(revision(origin), next + 1);
    assert!(origin
        .observe_other_move(next, next + 1, Vec::new())
        .is_err());
    assert!(origin
        .observe_other_move(next + 1, next + 3, Vec::new())
        .is_err());
    assert_eq!(revision(origin), next + 1);
}

/// The one receiver a cut carried over follows it as surely as everybody
/// else: an open control of their own cannot make the step disappear.
#[test]
fn the_step_of_a_carried_receiver_waits_for_their_own_open_control() {
    let pair = signal_fixture::CodecPair::new();
    let f = &pair.f;
    let origin = pair.leases[0].origin();
    let start = revision(origin);
    let target = pair.first("open-at-the-cut");
    let read = f.store.read_runtime_codec(&target).unwrap();
    let (_, mut slot) = f.store.prepare_runtime_codec(&target, &read).unwrap();
    drop(read);

    origin
        .observe_replacement_receiver(start, start, &[])
        .unwrap();
    origin
        .observe_replacement_receiver(start, start + 1, &[])
        .unwrap();
    // The next cut continues the step that waits, and a wrong one does not.
    assert!(origin
        .observe_replacement_receiver(start, start + 1, &[])
        .is_err());
    origin
        .observe_replacement_receiver(start + 1, start + 2, &[])
        .unwrap();
    assert_eq!(revision(origin), start, "the open control keeps it");
    slot.no_effect();
    drop(slot);
    assert_eq!(revision(origin), start + 2);
}

#[test]
fn an_unseen_step_and_a_long_queue_still_end_at_the_published_revision() {
    let pair = signal_fixture::CodecPair::new();
    let f = &pair.f;
    let origin = pair.leases[0].origin();
    let start = revision(origin);
    let target = pair.first("open-during-many-moves");
    let read = f.store.read_runtime_codec(&target).unwrap();
    let (_, mut slot) = f.store.prepare_runtime_codec(&target, &read).unwrap();
    drop(read);
    origin.describe_streams_for_test();
    assert!(origin.streams_described_for_test());
    // The first step never arrives, and more arrive than are kept apart.
    let last = start + 80;
    for before in start + 1..last {
        origin
            .observe_other_move(before, before + 1, Vec::new())
            .unwrap();
    }
    slot.no_effect();
    drop(slot);
    assert_eq!(revision(origin), last);
    assert!(
        !origin.streams_described_for_test(),
        "an unseen step may have changed any stream"
    );
}

#[test]
fn a_step_during_an_ice_exchange_applies_when_it_ends_and_holds_back_a_renewal() {
    let pair = signal_fixture::CodecPair::new();
    let f = &pair.f;
    let origin = pair.leases[0].origin();
    let start = revision(origin);
    let ice = origin.session_lifetime_for_test();
    ice.reserve_ice("ice", start, i64::MAX).unwrap();
    origin
        .observe_other_move(start, start + 1, Vec::new())
        .unwrap();
    assert_eq!(revision(origin), start);

    // A renewal now would carry the old revision into the new signer.
    let mut request = pair.request.clone();
    bind_successor(f, &mut request);
    assert!(f
        .store
        .admit_native_credential_refresh(
            &request,
            std::slice::from_ref(origin),
            &AuthorityWait::new(Duration::from_millis(100)),
        )
        .is_err());

    ice.release_ice("somebody-else");
    assert_eq!(revision(origin), start);
    ice.release_ice("ice");
    assert_eq!(revision(origin), start + 1);
    let (_, plan) = admission(f, &request, origin);
    assert_eq!(revision(plan.targets()[0].next()), start + 1);
}

/// What a renewal of the first device has reached when the step arrives.
struct Renewal {
    pair: signal_fixture::CodecPair,
    attempt: crate::NativeCredentialRefreshAttempt,
    original: Arc<NativeMediaOrigin>,
    renewed: Arc<NativeMediaOrigin>,
    start: u64,
    _custody: (
        crate::PeerAuthorityGuard,
        crate::NativeCredentialRefreshPlan,
    ),
}

impl Renewal {
    /// Core may already have the new signer. Nothing is recorded yet.
    fn begun() -> Self {
        let pair = signal_fixture::CodecPair::new();
        let f = &pair.f;
        let mut request = pair.request.clone();
        let original = pair.leases[0].origin().clone();
        let start = revision(&original);
        original.describe_streams_for_test();
        bind_successor(f, &mut request);
        let (proof, plan) = admission(f, &request, &original);
        let renewed = plan.targets()[0].next().clone();
        let attempt = f
            .store
            .prepare_native_credential_refresh(&plan, &proof, "refresh-beside-a-move")
            .unwrap();
        f.store
            .try_begin_native_credential_refresh(&attempt, &plan, &proof)
            .unwrap();
        Self {
            pair,
            attempt,
            original,
            renewed,
            start,
            _custody: (proof, plan),
        }
    }

    fn finish(self) -> (signal_fixture::CodecPair, Arc<NativeMediaOrigin>) {
        let applied = self
            .attempt
            .applied(BTreeMap::from([(
                self.original.offer_record_id().into(),
                2,
            )]))
            .unwrap();
        self.pair
            .f
            .store
            .try_record_native_credential_refresh_applied(&applied)
            .unwrap();
        (self.pair, self.renewed)
    }

    fn step(&self, before: u64) {
        self.original
            .observe_other_move(before, before + 1, Vec::new())
            .unwrap();
    }
}

#[test]
fn a_step_seen_through_the_replaced_signer_reaches_the_renewed_one() {
    let renewal = Renewal::begun();
    let (original, start) = (renewal.original.clone(), renewal.start);
    let (_pair, renewed) = renewal.finish();
    // The caller looked the connection up before the renewal took effect.
    original
        .observe_other_move(start, start + 1, Vec::new())
        .unwrap();
    assert_eq!(revision(&renewed), start + 1);
    assert_eq!(revision(&original), start, "the old signer is history");
}

/// The cut carried the receiver over, and their login was renewed before the
/// move was recorded.
#[test]
fn the_step_of_a_carried_receiver_reaches_the_renewed_signer() {
    let renewal = Renewal::begun();
    let (original, start) = (renewal.original.clone(), renewal.start);
    let (_pair, renewed) = renewal.finish();
    original
        .observe_replacement_receiver(start, start + 1, &[])
        .unwrap();
    assert_eq!(revision(&renewed), start + 1);
    assert_eq!(revision(&original), start, "the old signer is history");
}

#[test]
fn steps_during_a_begun_renewal_do_not_undo_it() {
    let renewal = Renewal::begun();
    let start = renewal.start;
    renewal.step(start);
    renewal.step(start + 1);
    let (_pair, renewed) = renewal.finish();
    assert_eq!(revision(&renewed), start + 2);
    assert!(renewed.streams_described_for_test());
    renewed
        .observe_other_move(start + 2, start + 3, Vec::new())
        .unwrap();
    assert_eq!(revision(&renewed), start + 3);
}

#[test]
fn a_step_waiting_for_an_ice_exchange_goes_over_to_the_renewed_signer() {
    let renewal = Renewal::begun();
    let start = renewal.start;
    let ice = renewal.original.session_lifetime_for_test();
    ice.reserve_ice("ice", start, i64::MAX).unwrap();
    renewal.step(start);
    assert_eq!(revision(&renewal.original), start);
    let (_pair, renewed) = renewal.finish();
    assert_eq!(revision(&renewed), start + 1);
    ice.release_ice("ice");
    assert_eq!(revision(&renewed), start + 1);
}

#[test]
fn a_step_during_a_renewal_that_stops_stays_with_the_old_signer() {
    let renewal = Renewal::begun();
    let start = renewal.start;
    renewal.step(start);
    renewal
        .pair
        .f
        .store
        .record_native_credential_refresh_stopped(&renewal.attempt, true)
        .unwrap();
    assert_eq!(revision(&renewal.original), start + 1);
}
