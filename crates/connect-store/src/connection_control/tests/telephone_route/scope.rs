use super::*;

fn issue(f: &Fixture) -> (String, Vec<String>) {
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::communications(vec!["*".into()]);
    scope.operations.extend([
        "dtmf.send".into(),
        "dtmf.receive".into(),
        "connection.replace".into(),
    ]);
    let ops = scope.operations.clone();
    (
        f.store
            .issue(&identity, scope, crate::now() + 300)
            .unwrap()
            .id,
        ops,
    )
}

#[test]
fn only_the_sip_route_pin_survives_each_dtmf_loss() {
    let f = Fixture::new();
    let (id, mut ops) = issue(&f);
    let (_, sip) = f
        .store
        .observe_runtime_telephone_route(&id, &wait())
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    for op in ["dtmf.send", "dtmf.receive", "sip_status"] {
        let before = f.store.revalidate(&id).unwrap();
        before.require(op).unwrap();
        let (_, control) = f
            .store
            .observe_runtime_controller(&before, before.expires_at, &wait())
            .unwrap();
        assert!(control.current_in(&f.store));
        ops.retain(|s| s != op);
        f.store
            .set_credential_operations_for_test(&admin, &before.identity_id, &id, &ops)
            .unwrap();
        assert!(!control.current(), "immutable controller pin survived {op}");
        assert!(f
            .store
            .observe_runtime_controller(&before, before.expires_at, &wait())
            .is_err());
        let actual = f.store.revalidate(&id).unwrap();
        assert!(!actual.permits(op));
        actual.require("sip_dial").unwrap();
        assert_eq!(sip.current(), op != "sip_status");
    }
}

#[test]
fn a_broader_credential_change_always_wins_in_one_transaction() {
    let f = Fixture::new();
    for mode in ["expiry-first", "dtmf-first", "combined"] {
        let (id, mut ops) = issue(&f);
        let (_, sip) = f
            .store
            .observe_runtime_telephone_route(&id, &wait())
            .unwrap();
        ops.retain(|v| v != "dtmf.send");
        let json = serde_json::to_string(&ops).unwrap();
        let c = f.change_fixture();
        for commit in [false, true] {
            let tx = c.unchecked_transaction().unwrap();
            let expire = || {
                assert_eq!(
                    tx.execute(
                        "UPDATE credentials SET expires_at=expires_at-5 WHERE id=?1",
                        [&id]
                    )
                    .unwrap(),
                    1
                )
            };
            if mode == "expiry-first" {
                expire();
            }
            let update = if mode == "combined" {
                "UPDATE credentials SET operations=?1,expires_at=expires_at-5 WHERE id=?2"
            } else {
                "UPDATE credentials SET operations=?1 WHERE id=?2"
            };
            assert_eq!(tx.execute(update, [&json, &id]).unwrap(), 1);
            if mode == "dtmf-first" {
                expire();
            }
            assert!(sip.current());
            if commit {
                tx.commit().unwrap();
                assert!(!sip.current(), "{mode} did not retire the credential");
            } else {
                tx.rollback().unwrap();
                assert!(sip.current(), "{mode} retired before commit");
            }
        }
    }
}

/// A moved call is audible on the phone, so the account's own listen
/// permission must last as long as the call does.
#[test]
fn a_phone_account_that_loses_the_listen_permission_loses_its_route() {
    let f = Fixture::new();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::communications(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "dtmf.receive".into()]);
    let id = f
        .store
        .issue(&identity, scope, crate::now() + 300)
        .unwrap()
        .id;
    let (_, sip) = f
        .store
        .observe_runtime_telephone_route(&id, &wait())
        .unwrap();
    f.drop_operation(&id, "dtmf.receive");
    assert!(sip.current_in(&f.store));
    f.drop_operation(&id, "stream.subscribe");
    assert!(!sip.current_in(&f.store));
    let left = f.store.revalidate(&id).unwrap();
    left.require("sip_dial").unwrap();
    assert!(!left.permits("stream.subscribe"));
}
