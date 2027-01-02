//! Which signer may hold a published Connection (ORCH-MEMBER / YAML-211..215),
//! asked of the registry with real signed offers.
use super::signal_fixture::{native_pair, unpublished};
use super::*;
use crate::{NativeMediaOrigin, SessionOfferLease};
use std::sync::Arc;

fn held(f: &Fixture, origin: &NativeMediaOrigin) -> bool {
    let c = f.store.connection().unwrap();
    crate::peer_authority::held_connection(&c, origin.session_id(), origin.connection_id())
        .unwrap()
        .is_some()
}

fn revoke(f: &Fixture, lease: &SessionOfferLease) {
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    assert!(!lease.credentials().current());
}

#[test]
fn a_live_signer_binds_its_ready_connection() {
    let (f, lease, ready) = unpublished();
    assert!(!held(&f, lease.origin()));
    lease.publish_ready(&ready).unwrap();
    assert!(held(&f, lease.origin()));
}

#[test]
fn a_revoked_signer_cannot_bind_its_ready_connection() {
    let (f, lease, ready) = unpublished();
    revoke(&f, &lease);
    let refused = f.store.bind_connection_for_test(lease.origin());
    assert_eq!(refused.unwrap_err().code, "forbidden");
    assert_eq!(lease.publish_ready(&ready).unwrap_err().code, "forbidden");
    assert!(!held(&f, lease.origin()));
}

#[test]
fn an_expired_signer_cannot_bind_its_ready_connection() {
    let (f, lease, ready) = unpublished();
    let deadline = lease.credentials().deadline();
    {
        let _expired = crate::test_clock::Clock::at(deadline);
        let refused = f.store.bind_connection_for_test(lease.origin());
        assert_eq!(refused.unwrap_err().code, "forbidden");
        assert_eq!(lease.publish_ready(&ready).unwrap_err().code, "forbidden");
    }
    assert!(!held(&f, lease.origin()));
    // Only the deadline refused it: one second earlier the same offer binds.
    let _live = crate::test_clock::Clock::at(deadline - 1);
    f.store.bind_connection_for_test(lease.origin()).unwrap();
}

#[test]
fn a_held_connection_is_not_bound_again() {
    let (f, _, leases) = native_pair();
    let origin = leases[0].origin();
    let refused = f.store.bind_connection_for_test(origin);
    assert_eq!(refused.unwrap_err().code, "conflict");
    assert!(held(&f, origin));
}

#[test]
fn only_a_held_connection_passes_to_the_next_signer() {
    let (f, mut request, leases) = native_pair();
    let origin = leases[0].origin();
    credential_refresh::bind_successor(&f, &mut request);
    let (proof, plan) = credential_refresh::admission(&f, &request, origin);
    let target = &plan.targets()[0];
    let _attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "lease-refresh")
        .unwrap();
    let refresh = || {
        f.store.refresh_connection_for_test(
            origin,
            target.next(),
            target.expected_credential_revision(),
        )
    };
    f.store.end_connection_for_test(origin);
    assert_eq!(refresh().unwrap_err().code, "forbidden");
    // Only the missing lease refused it: held again, the same signer takes over.
    f.store.bind_connection_for_test(origin).unwrap();
    refresh().unwrap();
}

#[test]
fn an_ending_removes_only_the_connection_it_opened() {
    let (f, _, leases) = native_pair();
    let (other, _, others) = native_pair();
    let (origin, stranger): (_, &Arc<_>) = (leases[0].origin(), others[0].origin());
    assert_eq!(origin.session_id(), stranger.session_id());
    assert_eq!(origin.connection_id(), stranger.connection_id());
    f.store.end_connection_for_test(stranger);
    assert!(held(&f, origin) && held(&other, stranger));
    f.store.end_connection_for_test(origin);
    assert!(!held(&f, origin));
}

/// Somebody who is being removed loses the connection first, and it is taken
/// away a moment later. In between it carries nothing and is still the one
/// that was ready. One that never was ready is not.
#[test]
fn a_connection_that_is_being_taken_away_is_still_the_one_that_was_ready() {
    let was_ready = |f: &Fixture, origin: &NativeMediaOrigin, off: [u64; 2], port: &str| {
        crate::peer_authority::held_port_was_ready(
            &f.store.connection().unwrap(),
            origin.session_id(),
            origin.connection_id(),
            port,
            origin.generation() + off[0],
            (origin.participant_id(), origin.membership_epoch() + off[1]),
        )
        .unwrap()
    };
    let (f, lease, _) = unpublished();
    let origin = lease.origin();
    f.store.bind_connection_for_test(origin).unwrap();
    let port = origin.runtime_connection_id();
    assert!(!was_ready(&f, origin, [0, 0], port), "listed, never ready");

    let (f, lease, ready) = unpublished();
    let origin = lease.origin();
    let port = origin.runtime_connection_id();
    assert!(!was_ready(&f, origin, [0, 0], port), "not listed yet");
    lease.publish_ready(&ready).unwrap();
    assert!(was_ready(&f, origin, [0, 0], port));
    revoke(&f, &lease);
    let refused = {
        let c = f.store.connection().unwrap();
        crate::peer_authority::held_connection(&c, origin.session_id(), origin.connection_id())
            .map(|held| held.is_some())
    };
    assert_eq!(refused.unwrap_err().code, "forbidden", "it carries nothing");
    assert!(was_ready(&f, origin, [0, 0], port));
    assert!(!was_ready(&f, origin, [1, 0], port), "another turn");
    assert!(!was_ready(&f, origin, [0, 1], port), "a later membership");
    assert!(!was_ready(&f, origin, [0, 0], "another port"));
    lease.retire();
    assert!(!was_ready(&f, origin, [0, 0], port), "taken away");
}
