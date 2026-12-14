use super::*;
use crate::session_runtime::durable_sink::ReplacementAuthority;

#[tokio::test]
async fn operation_scope_survives_eviction_but_target_admission_ends_on_cancel() {
    let r = rig();
    let mut request = scoped("bound");
    request.named.connection_id = Some("conn-laptop".into());
    request.authority = Some(ReplacementAuthority {
        actor_participant_id: "alice".into(),
        actor_epoch: 1,
        initiator_identity: "idn-alice".into(),
        retained_identity: "idn-bob".into(),
        source_connection_id: "conn-laptop".into(),
        retained_connection_id: "conn-bob".into(),
        candidate_connection_id: None,
    });
    let key = request.key.clone();
    let original = o("bound");
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "bound").await;
    let view = r.replacer.accepted(r.slot, &original).await.unwrap();
    let check = || {
        let scope = r.replacer.operation_resources(&key).unwrap().unwrap();
        assert_eq!(scope.record, view.record_id);
        assert_eq!(scope.durable_keys, (KEYS.tenant, KEYS.principal));
        assert_eq!(scope.owner, "idn-alice");
        assert_eq!(scope.initiator, "idn-alice");
        assert_eq!(scope.retained_owner, "idn-bob");
        assert_eq!(scope.source, "conn-laptop");
        assert_eq!(scope.retained, "conn-bob");
        assert_eq!((scope.participant.as_str(), scope.epoch), ("alice", 1));
        assert!(scope.target.is_none());
        let mut other = key.clone();
        other.keys.principal += 1;
        assert!(r.replacer.operation_resources(&other).unwrap().is_none());
    };
    check();
    assert!(r.replacer.target_resources(&view.record_id).is_err());
    assert!(r.carriers.bind_target(&original, endpoint("phone")));
    assert!(r.replacer.target_resources("bound").is_err());
    let target = r
        .replacer
        .target_resources(&view.record_id)
        .unwrap()
        .target
        .unwrap();
    assert_eq!(target.device, "phone");
    assert_eq!(target.controller, "cred");
    assert_eq!(target.endpoint_revision, 4);
    r.replacer.cancel(r.slot, &original);
    assert!(r.replacer.target_resources(&view.record_id).is_err());
    eventually("cancel settled", || finished(&r, "bound").is_some()).await;
    check();
    r.replacer.forget(&original);
    assert!(r.replacer.find(&key).is_none());
    check();
    assert!(r.replacer.target_resources(&view.record_id).is_err());
    r.stop.cancel();
}

#[tokio::test]
async fn missing_authority_on_known_replacement_is_not_a_legacy_fallback() {
    let r = accepted_rig("missing").await;
    let key = submit("missing", 60_000).key;
    assert!(matches!(r.replacer.operation_resources(&key),Err(e) if e.code=="forbidden"));
    r.replacer.cancel(r.slot, &o("missing"));
    eventually("cancel settled", || finished(&r, "missing").is_some()).await;
    r.replacer.forget(&o("missing"));
    assert!(matches!(r.replacer.operation_resources(&key),Err(e) if e.code=="forbidden"));
    r.stop.cancel();
}
