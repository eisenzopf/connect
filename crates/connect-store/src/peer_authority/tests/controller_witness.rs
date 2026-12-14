use super::*;

#[test]
fn target_admission_cannot_substitute_or_outlive_the_original_controller() {
    let (f, mut original, request, controller) = target_setup();
    let wrong = f.store.revalidate(&f.user).unwrap();
    let real = f.store.revalidate(&controller).unwrap();
    let until = crate::now() + 20;
    let observe = |actor| {
        f.store
            .observe_runtime_controller(actor, until, &wait())
            .unwrap()
            .1
    };
    let target =
        |source: &RuntimeReplacement| f.store.admit_runtime_peer(&request, &wait(), source);
    original.target.as_mut().unwrap().controller_witness = Some(observe(&wrong));
    assert!(target(&original).is_err());
    original.target.as_mut().unwrap().controller_witness = Some(observe(&real));
    let grant = target(&original).unwrap();
    assert_eq!(grant.expires_at(), until);
    let pin = f.store.runtime_target_witness(&grant).unwrap();
    drop(grant);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .set_credential_operations_for_test(
            &admin,
            &f.identity,
            &controller,
            &["operation.get".into()],
        )
        .unwrap();
    f.store
        .set_credential_operations_for_test(
            &admin,
            &f.identity,
            &controller,
            &real.scope.operations,
        )
        .unwrap();
    assert!(!pin.current());
    assert!(target(&original).is_err());
    original.target.as_mut().unwrap().controller_witness = Some(observe(&real));
    assert!(target(&original).unwrap().current());
}
