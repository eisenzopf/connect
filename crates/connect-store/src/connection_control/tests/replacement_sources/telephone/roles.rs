//! Original media origins and the actual coordinated membership writer.
//! No RTP, dialog, peer credential or provider I/O is synthesized here.
use super::*;
use crate::{RuntimeController, RuntimeControllerMembership};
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
    let store = &f.store;
    let actor = store.revalidate(&key(f)).unwrap();
    let retained_owner = store.revalidate(&f.keys[1]).unwrap().identity_id;
    let target = store
        .endpoint_directory()
        .unwrap()
        .verified(endpoint)
        .unwrap();
    let pair = RuntimeController {
        candidate: None,
        source: sources[0].clone(),
        retained: sources[1].clone(),
        tenant: target.tenant.clone(),
        durable_keys: (1, 2),
        initiator: actor.identity_id.clone(),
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
    let (f, _, sources, endpoint) = setup(true);
    f.store.load_runtime_memberships().unwrap();
    let scope = acquire(&f, &sources, &endpoint);
    assert!(scope.current() && scope.telephone_present() && scope.telephone_duplex_current());
    assert!(scope.telephone_sender_current(true) && scope.telephone_sender_current(false));
    (f, scope)
}

const OBSERVE: &str = "UPDATE session_participants SET role='observer' WHERE session_id='session' AND participant_id=?1";

#[test]
fn an_unrelated_role_change_fences_admission_but_preserves_the_published_pair() {
    let (f, scope) = line();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ended = pin!(scope.telephone_retired());
    let mut changed = pin!(scope.telephone_role_changed());
    assert!(ended.as_mut().poll(&mut cx).is_pending());
    assert!(changed.as_mut().poll(&mut cx).is_pending());
    {
        let c = f.change_fixture();
        let tx = c.unchecked_transaction().unwrap();
        assert_eq!(tx.execute(OBSERVE, [&f.pids[0]]).unwrap(), 1);
        tx.rollback().unwrap();
    }
    assert!(scope.current() && scope.telephone_sender_current(true));
    {
        let c = f.change_fixture();
        assert_eq!(c.execute(OBSERVE, [&f.pids[2]]).unwrap(), 1);
        assert!(!scope.current());
        // While the writer still owns the refresh neither edge can pass.
        assert!(!scope.telephone_sender_current(true) && !scope.telephone_sender_current(false));
        assert!(ended.as_mut().poll(&mut cx).is_pending());
    }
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
        let prior: String = f.store.connection().unwrap().query_row(
            "SELECT role FROM session_participants WHERE session_id='session' AND participant_id=?1",
            [id], |r|r.get(0)).unwrap();
        assert_ne!(prior, "observer");
        assert_eq!(f.change_fixture().execute(OBSERVE, [id]).unwrap(), 1);
        assert!(changed.poll(&mut cx).is_ready());
        assert!(pin!(scope.telephone_role_changed())
            .poll(&mut cx)
            .is_ready());
        assert!(scope.telephone_present() && !scope.current());
        assert!(!scope.telephone_duplex_current());
        assert!(pin!(scope.telephone_retired()).poll(&mut cx).is_pending());
        assert!(!scope.telephone_sender_current(source == 0));
        assert!(scope.telephone_sender_current(source != 0));
        assert_eq!(f.change_fixture().execute(
            "UPDATE session_participants SET role=?1 WHERE session_id='session' AND participant_id=?2",
            [&prior, id]).unwrap(), 1);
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
        assert_eq!(f.change_fixture().execute(
            "UPDATE session_participants SET state='left' WHERE session_id='session' AND participant_id=?1",
            [&f.pids[leaving]]).unwrap(), 1);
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
