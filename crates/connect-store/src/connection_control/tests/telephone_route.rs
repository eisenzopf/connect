use super::*;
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
