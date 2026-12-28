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

/// A change that takes the DTMF permission and something else in the same
/// transaction is a broader change, and the broader change decides: the
/// route's pin does not survive it as it survives a loss of DTMF alone.
/// A credential's permissions change only in the grant's own transaction,
/// so there is no state between the two losses to look at.
#[test]
fn a_broader_credential_change_always_wins_in_one_transaction() {
    let f = Fixture::new();
    let admin = f.store.revalidate(&f.admin).unwrap();
    for also in ["sip_dial", "sip_status"] {
        let (id, ops) = issue(&f);
        let owner = f.store.revalidate(&id).unwrap().identity_id;
        let (_, sip) = f
            .store
            .observe_runtime_telephone_route(&id, &wait())
            .unwrap();
        let without = |lost: &[&str]| -> Vec<String> {
            ops.iter()
                .filter(|op| !lost.contains(&op.as_str()))
                .cloned()
                .collect()
        };
        // The same loss without the second permission keeps the pin.
        let (narrow, kept) = issue(&f);
        let (_, pin) = f
            .store
            .observe_runtime_telephone_route(&narrow, &wait())
            .unwrap();
        let only_dtmf: Vec<String> = kept
            .iter()
            .filter(|op| *op != "dtmf.send")
            .cloned()
            .collect();
        f.store
            .set_credential_operations_for_test(&admin, &owner, &narrow, &only_dtmf)
            .unwrap();
        assert!(pin.current(), "losing only DTMF retired the route");
        f.store
            .set_credential_operations_for_test(&admin, &owner, &id, &without(&["dtmf.send", also]))
            .unwrap();
        assert!(!sip.current(), "losing DTMF and {also} kept the route");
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
