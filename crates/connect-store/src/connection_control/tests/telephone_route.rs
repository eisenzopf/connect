use super::*;

mod scope;
use crate::AuthorityWait;
use std::time::Duration;

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(2))
}

#[test]
fn a_route_needs_its_own_dial_permission_and_exact_live_credential() {
    let f = Fixture::new();
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let issue = |scope| f.store.issue(&owner, scope, crate::now() + 300).unwrap().id;
    let forbidden = issue(Scope::messaging(vec!["*".into()]));
    let dial = issue(Scope::communications(vec!["*".into()]));
    assert!(f
        .store
        .observe_runtime_telephone_route(&forbidden, &wait())
        .is_err());
    let (metadata, watch) = f
        .store
        .observe_runtime_telephone_route(&dial, &wait())
        .unwrap();
    assert_eq!(metadata.actor.identity_id, owner);
    assert_eq!(watch.deadline(), metadata.actor.expires_at);
    assert!(watch.current_in(&f.store));
    let unrelated = Fixture::new();
    assert!(!watch.current_in(&unrelated.store));
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &forbidden).unwrap();
    assert!(watch.current());
    f.store.revoke(&admin, &dial).unwrap();
    assert!(!watch.current());
    assert!(f
        .store
        .observe_runtime_telephone_route(&dial, &wait())
        .is_err());
}

#[test]
fn route_scope_loss_permanently_retires_the_existing_generation() {
    let f = Fixture::new();
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let dial = f
        .store
        .issue(
            &owner,
            Scope::communications(vec!["*".into()]),
            crate::now() + 300,
        )
        .unwrap()
        .id;
    let (_, watch) = f
        .store
        .observe_runtime_telephone_route(&dial, &wait())
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .set_credential_operations_for_test(&admin, &owner, &dial, &["sip_status".into()])
        .unwrap();
    assert!(!watch.current());
    assert!(f
        .store
        .observe_runtime_telephone_route(&dial, &wait())
        .is_err());
    f.store
        .set_credential_operations_for_test(&admin, &owner, &dial, &["sip_dial".into()])
        .unwrap();
    assert!(!watch.current());
    let (_, fresh) = f
        .store
        .observe_runtime_telephone_route(&dial, &wait())
        .unwrap();
    assert!(fresh.current());
}

#[test]
fn a_dtmf_only_reduction_preserves_the_admitted_sip_route_under_the_held_writer() {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };
    let f = Fixture::new();
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::communications(vec!["*".into()]);
    let mut reduced = scope.operations.clone();
    scope
        .operations
        .extend(["dtmf.send".into(), "dtmf.receive".into()]);
    let route = f.store.issue(&owner, scope, crate::now() + 300).unwrap().id;
    let (metadata, watch) = f
        .store
        .observe_runtime_telephone_route(&route, &wait())
        .unwrap();
    for operation in ["dtmf.send", "dtmf.receive", "sip_dial"] {
        metadata.actor.require(operation).unwrap();
    }
    let mut cx = Context::from_waker(Waker::noop());
    let mut lost = pin!(watch.invalidated());
    assert!(watch.current() && lost.as_mut().poll(&mut cx).is_pending());
    {
        let c = f.change_fixture();
        let tx = c.unchecked_transaction().unwrap();
        assert_eq!(
            tx.execute(
                "UPDATE credentials SET operations=?1 WHERE id=?2",
                rusqlite::params![serde_json::to_string(&reduced).unwrap(), route],
            )
            .unwrap(),
            1
        );
        tx.commit().unwrap();
        assert!(
            watch.current(),
            "losing only DTMF retired the live SIP credential"
        );
        assert!(lost.as_mut().poll(&mut cx).is_pending());
    }
    assert!(watch.current_in(&f.store));
    let remaining = f.store.revalidate(&route).unwrap();
    assert!(!remaining.permits("dtmf.send") && !remaining.permits("dtmf.receive"));
    remaining.require("sip_dial").unwrap();
    reduced.retain(|op| op != "sip_dial");
    f.store
        .set_credential_operations_for_test(
            &f.store.revalidate(&f.admin).unwrap(),
            &owner,
            &route,
            &reduced,
        )
        .unwrap();
    assert!(!watch.current());
    assert!(lost.poll(&mut cx).is_ready());
    assert!(f
        .store
        .observe_runtime_telephone_route(&route, &wait())
        .is_err());
}
