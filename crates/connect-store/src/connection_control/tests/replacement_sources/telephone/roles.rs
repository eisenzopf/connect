//! Original media origins under the installed Session owner. Its own commands
//! change a role or end a presence, and a Conversation writer hides both ends
//! until that owner publishes again. No RTP, dialog, peer credential or
//! provider I/O is synthesized here.
mod signals;
use super::*;
use crate::{RuntimeController, RuntimeControllerMembership};
use connect_protocol::session_control::Action;
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Waker},
};

fn acquire(
    f: &Fixture,
    sources: &[Arc<crate::NativeMediaOrigin>],
    endpoint: &str,
) -> RuntimeControllerMembership {
    acquire_for(f, [0, 1], sources, endpoint)
}
/// The first member moves to the telephone while the second stays.
fn acquire_for(
    f: &Fixture,
    [moving, staying]: [usize; 2],
    sources: &[Arc<crate::NativeMediaOrigin>],
    endpoint: &str,
) -> RuntimeControllerMembership {
    let store = &f.store;
    let actor = store.revalidate(&key_of(f, moving)).unwrap();
    let initiator = store.revalidate(&f.keys[0]).unwrap().identity_id;
    let retained_owner = store.revalidate(&f.keys[staying]).unwrap().identity_id;
    let target = store
        .endpoint_directory()
        .unwrap()
        .verified(endpoint)
        .unwrap();
    let pair = RuntimeController {
        candidate: None,
        source: sources[moving].clone().into(),
        retained: sources[staying].clone().into(),
        tenant: target.tenant.clone(),
        durable_keys: (1, 2),
        initiator,
        retained_owner,
        target,
    };
    let command = TransitionCommand {
        operation_id: "observe-telephone".into(),
        conversation_id: f.cid.clone(),
        session_id: pair.source.session_id().into(),
        connection_id: Some(pair.source.connection_id().into()),
        expected_revision: 3,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.into()),
            candidate_connid: None,
            retained_connid: pair.retained.connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let _held = store.connection().unwrap();
    store
        .runtime_controller_membership(&actor, &command, &pair)
        .unwrap()
}

fn line() -> (Fixture, RuntimeControllerMembership) {
    let (mut f, _, _, _, sources) = fixture_with_sources();
    f.install_signal_writer();
    let (endpoint, _) = destination(&f);
    let scope = acquire(&f, &sources, &endpoint);
    assert!(scope.current() && scope.telephone_present() && scope.telephone_duplex_current());
    assert!(scope.telephone_sender_current(true) && scope.telephone_sender_current(false));
    (f, scope)
}

fn view(f: &Fixture) -> connect_protocol::session_control::SessionView {
    f.store.session_view(&f.keys[0], &f.cid, "session").unwrap()
}

/// The manager's public role command.
fn give(f: &Fixture, id: &str, role: &str) {
    let revision = view(f).topology_revision;
    f.session_control(
        0,
        &format!("role-{revision}"),
        revision,
        Action::Role {
            participant_id: id.into(),
            role: role.into(),
        },
    )
    .unwrap();
}

/// The member's own public leave command at the revision it last read.
fn leave(f: &Fixture, index: usize, revision: u64) {
    f.session_control(
        index,
        &format!("leave-{revision}"),
        revision,
        Action::Leave {
            participant_id: f.pids[index].clone(),
        },
    )
    .unwrap();
}

/// Commit a Conversation change to a member outside the line. Its writer hides
/// every presence of the Session until the Session owner publishes again.
fn commit(f: &Fixture) {
    let expected_revision = f
        .store
        .membership_snapshot(&f.admin, &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.admin,
            connect_protocol::membership::MembershipRequest {
                operation_id: format!("conversation-role-{expected_revision}"),
                conversation_id: f.cid.clone(),
                expected_revision,
                change: connect_protocol::membership::MembershipAction::UpdateRole {
                    participant_id: f.pids[2].clone(),
                    role: "observer".into(),
                },
            },
        )
        .unwrap();
}

fn publish(f: &Fixture) {
    f._session_host
        .as_ref()
        .unwrap()
        .republish(&f.keys[0], &f.cid, "session")
        .unwrap();
}

#[test]
fn an_unrelated_role_change_fences_admission_but_preserves_the_published_pair() {
    let (f, scope) = line();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ended = pin!(scope.telephone_retired());
    let mut changed = pin!(scope.telephone_role_changed());
    assert!(ended.as_mut().poll(&mut cx).is_pending());
    assert!(changed.as_mut().poll(&mut cx).is_pending());
    // The fixture's host reports every owner refusal as `forbidden`; what
    // matters here is that a refused change moves nothing.
    let revision = view(&f).topology_revision;
    let refused = f.session_control(
        0,
        "stale-role",
        revision - 1,
        Action::Role {
            participant_id: f.pids[0].clone(),
            role: "observer".into(),
        },
    );
    assert_eq!(refused.unwrap_err().code, "forbidden");
    assert_eq!(view(&f).topology_revision, revision);
    assert!(scope.current() && scope.telephone_sender_current(true));
    give(&f, &f.pids[2], "observer");
    assert!(!scope.current());
    assert!(scope.telephone_present());
    assert!(scope.telephone_sender_current(true) && scope.telephone_sender_current(false));
    commit(&f);
    // Until the owner publishes the refresh neither edge can pass.
    assert!(!scope.telephone_present());
    assert!(!scope.telephone_sender_current(true) && !scope.telephone_sender_current(false));
    assert!(ended.as_mut().poll(&mut cx).is_pending());
    publish(&f);
    assert!(!scope.current());
    assert!(scope.telephone_present());
    assert!(scope.telephone_sender_current(true) && scope.telephone_sender_current(false));
    assert!(ended.poll(&mut cx).is_pending());
    assert!(changed.poll(&mut cx).is_pending());
}

#[test]
fn a_demotion_fences_only_the_old_sender_and_promotion_never_revives_it() {
    for source in [0, 1] {
        let (f, scope) = line();
        let mut cx = Context::from_waker(Waker::noop());
        let mut changed = pin!(scope.telephone_role_changed());
        assert!(changed.as_mut().poll(&mut cx).is_pending());
        let id = &f.pids[source];
        let prior = scope.telephone_role(source == 0).unwrap().role().to_owned();
        assert_ne!(prior, "observer");
        give(&f, id, "observer");
        assert!(changed.poll(&mut cx).is_ready());
        assert!(pin!(scope.telephone_role_changed())
            .poll(&mut cx)
            .is_ready());
        assert!(scope.telephone_present() && !scope.current());
        assert!(!scope.telephone_duplex_current());
        assert!(pin!(scope.telephone_retired()).poll(&mut cx).is_pending());
        assert!(!scope.telephone_sender_current(source == 0));
        assert!(scope.telephone_sender_current(source != 0));
        give(&f, id, &prior);
        let promoted = scope.telephone_role(source == 0).unwrap();
        assert_eq!(promoted.role(), prior);
        assert!(scope.telephone_present());
        assert!(!scope.telephone_sender_current(source == 0));
        assert!(scope.telephone_sender_current(source != 0));
    }
}

#[test]
fn either_member_leaving_ends_the_line_even_for_a_late_waiter() {
    for leaving in [0, 1] {
        let (f, scope) = line();
        let mut cx = Context::from_waker(Waker::noop());
        let mut ended = pin!(scope.telephone_retired());
        assert!(ended.as_mut().poll(&mut cx).is_pending());
        leave(&f, leaving, view(&f).topology_revision);
        assert!(ended.poll(&mut cx).is_ready());
        assert!(pin!(scope.telephone_retired()).poll(&mut cx).is_ready());
        assert!(!scope.current() && !scope.telephone_present());
        assert!(!scope.telephone_sender_current(true) && !scope.telephone_sender_current(false));
    }
}

#[test]
fn native_controller_membership_never_substitutes_for_a_telephone_pair() {
    let (f, _, endpoint, _, sources) = fixture_with_sources();
    f.store.load_runtime_memberships().unwrap();
    let scope = acquire(&f, &sources, &endpoint);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(scope.current() && !scope.telephone_present());
    assert!(!scope.telephone_sender_current(true) && !scope.telephone_sender_current(false));
    assert!(pin!(scope.telephone_retired()).poll(&mut cx).is_ready());
}

#[test]
fn a_published_native_move_outlives_a_new_session_revision_until_a_party_leaves() {
    for leaving in [0, 1] {
        let (f, _, endpoint, _, sources) = fixture_with_sources();
        f.store.load_runtime_memberships().unwrap();
        let scope = acquire(&f, &sources, &endpoint);
        let mut cx = Context::from_waker(Waker::noop());
        let mut admission = pin!(scope.invalidated());
        let mut parties = pin!(scope.parties_retired());
        assert!(admission.as_mut().poll(&mut cx).is_pending());
        assert!(parties.as_mut().poll(&mut cx).is_pending());
        // A finished move publishes its Session revision the same way. No new
        // work may start under the old one, but both people are still there.
        give(&f, &f.pids[2], "observer");
        assert!(!scope.current() && admission.poll(&mut cx).is_ready());
        assert!(parties.as_mut().poll(&mut cx).is_pending());
        leave(&f, leaving, view(&f).topology_revision);
        assert!(parties.poll(&mut cx).is_ready());
        assert!(pin!(scope.parties_retired()).poll(&mut cx).is_ready());
    }
}

#[test]
fn private_retained_fence_requires_exact_peer_and_original_sender_role() {
    let (f, _, endpoint, _, sources) = fixture_with_sources();
    f.store.load_runtime_memberships().unwrap();
    let scope = acquire(&f, &sources, &endpoint);
    let retained = &sources[1];
    for publishing in [true, false] {
        assert!(scope.private_retained_current(retained, publishing));
        assert!(!scope.private_retained_current(&sources[0], publishing));
    }
    let revision = || {
        f.store
            .session_view(&f.keys[0], &f.cid, retained.session_id())
            .unwrap()
            .topology_revision
    };
    let participant_id = f.pids[1].clone();
    f.session_control(
        0,
        "demote-private-retained",
        revision(),
        Action::Role {
            participant_id: participant_id.clone(),
            role: "observer".into(),
        },
    )
    .unwrap();
    assert!(!scope.private_retained_current(retained, true));
    assert!(scope.private_retained_current(retained, false));
    f.session_control(
        1,
        "leave-private-retained",
        revision(),
        Action::Leave { participant_id },
    )
    .unwrap();
    assert!(!scope.private_retained_current(retained, false));
}

#[test]
fn reissue_needs_the_same_endpoint_in_a_new_current_role() {
    let (_other, foreign) = line();
    for source in [0, 1] {
        let (f, scope) = line();
        let target = source == 0;
        let id = &f.pids[source];
        let before = scope.telephone_role(target).unwrap();
        let unaffected = scope.telephone_role(!target).unwrap();
        assert!(scope.telephone_role_current(target, &before) && before.observed());
        assert!(!foreign.telephone_role_current(target, &before));
        assert!(!scope.telephone_role_current(!target, &before));
        let mut cx = Context::from_waker(Waker::noop());
        let mut changed = pin!(before.changed());
        assert!(changed.as_mut().poll(&mut cx).is_pending());
        give(&f, id, "observer");
        assert!(changed.poll(&mut cx).is_ready());
        let observer = scope.telephone_role(target).unwrap();
        assert_eq!(observer.role(), "observer");
        assert!(observer.observed() && !before.observed());
        assert!(scope.telephone_role_current(!target, &unaffected));
        assert!(!unaffected.observed());
        commit(&f);
        assert!(scope.telephone_role(target).is_none());
        assert!(!scope.telephone_role_current(target, &observer));
        publish(&f);
        assert!(scope.telephone_role_current(target, &observer));
        give(&f, id, "speaker");
        assert!(pin!(observer.changed()).poll(&mut cx).is_ready());
        let speaker = scope.telephone_role(target).unwrap();
        assert_eq!(speaker.role(), "speaker");
        assert!(speaker.observed() && !observer.observed());
        assert!(!scope.telephone_sender_current(target));
        assert!(scope.telephone_role_current(target, &speaker));
        assert!(!scope.telephone_role_current(target, &before));
        assert!(!scope.telephone_role_current(target, &observer));
        assert!(!scope.telephone_role_current(!target, &speaker));
        assert!(scope.telephone_role_current(!target, &unaffected));
        give(&f, id, "observer");
        assert!(!scope.telephone_role_current(target, &speaker));
        assert!(pin!(speaker.changed()).poll(&mut cx).is_ready());
    }
}

#[test]
fn held_writer_wakes_both_directions_on_unchanged_role_or_physical_loss() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Poll, Wake};
    #[derive(Default)]
    struct Calls(AtomicUsize);
    impl Wake for Calls {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    for loss in [None, Some(0), Some(1)] {
        let (f, scope) = line();
        let old = scope.telephone_role(false).unwrap();
        let revision = view(&f).topology_revision;
        let calls = Arc::new(Calls::default());
        let waker = Waker::from(calls.clone());
        let mut cx = Context::from_waker(&waker);
        let mut a = pin!(scope.settled_telephone_role(true));
        let mut b = pin!(scope.settled_telephone_role(false));
        commit(&f);
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert!(b.as_mut().poll(&mut cx).is_pending());
        assert_eq!(calls.0.load(Ordering::Relaxed), 0);
        // Only the owner's publication settles what that writer changed.
        match loss {
            Some(index) => leave(&f, index, revision),
            None => publish(&f),
        }
        assert_eq!(calls.0.load(Ordering::Relaxed), 2);
        for role in [
            a.poll(&mut cx),
            b.poll(&mut cx),
            pin!(scope.settled_telephone_role(false)).poll(&mut cx),
        ] {
            let Poll::Ready(role) = role else {
                panic!("settlement stranded listener")
            };
            if loss.is_some() {
                assert!(role.is_none());
            } else {
                assert!(role.unwrap().observed());
                assert!(scope.telephone_role_current(false, &old) && !old.observed());
            }
        }
    }
}
