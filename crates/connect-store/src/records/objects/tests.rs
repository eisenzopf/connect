use super::*;
fn fixture() -> (Vault, Change, RecordBytes) {
    let id = uuid::Uuid::new_v4().to_string();
    let bytes = RecordBytes {
        uuid: id.clone(),
        body: serde_json::to_vec(&serde_json::json!({"uuid":id,"private":"not-for-the-journal"}))
            .unwrap(),
        manifest: b"{}".to_vec(),
    };
    let object = Object {
        name: format!("{}.blob", uuid::Uuid::new_v4()),
        body: bytes.body.len(),
        manifest: 2,
        due: Some(90),
        expires: Some(90),
        availability: Availability::Until(90),
        sha256: hex::encode(
            Sha256::new()
                .chain_update(&bytes.body)
                .chain_update(&bytes.manifest)
                .finalize(),
        ),
    };
    let d = Created {
        owner: "alice".into(),
        handle: bytes.handle(1),
        object,
        epochs: Some(vec![RecordSourceEpoch {
            participant_id: "a".into(),
            membership_epoch: 4,
            source_group: "session".into(),
        }]),
        recipients: vec![Recipient {
            identity: "alice".into(),
            principal: 2,
            participant: "a".into(),
            epoch: 4,
        }],
        session_revision: 5,
    };
    let scope = RecordScope {
        tenant_id: "tenant".into(),
        conversation_id: "cid".into(),
        session_id: "sid".into(),
    };
    (
        Vault {
            root: PathBuf::new(),
            state: RwLock::default(),
        },
        Change {
            tenant: 1,
            actor: 2,
            conversation: 3,
            scope,
            at: 10_000,
            id,
            action: Action::Create(d),
        },
        bytes,
    )
}
#[test]
fn generation_replacement_removes_old_access_deadline_and_snapshot_reference() {
    let (v, d, b) = fixture();
    let scope = d.scope.clone();
    let id = d.id.clone();
    let encoded = serde_json::to_string(&d).unwrap();
    assert!(!encoded.contains("not-for-the-journal"));
    let f = d.fact(encoded.into_bytes()).unwrap();
    assert_eq!(f.deliveries[0].membership_epoch, Some(4));
    v.apply(5, d, Some(Arc::new(b.clone()))).unwrap();
    let first = v.state.read().unwrap().current[&id].clone();
    let name = first.object.as_ref().unwrap().name.clone();
    assert!(v.live(&name).unwrap());
    assert!(first.groups("a", 4).contains("session"));
    assert!(first.groups("a", 5).is_empty());
    assert!(v
        .replace(&scope, &id, &b.handle(2), &b.handle(3), None, None)
        .is_err());
    let duplicate = first.object.clone().unwrap();
    let mut invalid = duplicate.clone();
    invalid.body = 0;
    for incoming in [invalid, duplicate] {
        assert!(v
            .replace(
                &scope,
                &id,
                &b.handle(1),
                &b.handle(2),
                Some(incoming),
                None
            )
            .is_err());
        assert_eq!(v.state.read().unwrap().current[&id].handle, b.handle(1));
        assert!(v.live(&name).unwrap());
    }
    v.replace(&scope, &id, &b.handle(1), &b.handle(2), None, None)
        .unwrap();
    assert!(!v.live(&name).unwrap());
    let state = v.state.read().unwrap();
    assert!(state.deadlines.is_empty());
    assert!(v
        .load(&id, state.current[&id].clone())
        .unwrap()
        .bytes
        .is_none());
    assert_eq!(state.ready.len(), 1);
}
#[test]
fn missing_generation_is_never_an_empty_record() {
    let (mut v, d, b) = fixture();
    let root = tempfile::tempdir().unwrap();
    v.root = root.path().to_owned();
    v.apply(9, d, None).unwrap();
    let current = v.state.read().unwrap().current[&b.uuid].clone();
    assert!(v.load(&b.uuid, current).is_err());
}
#[test]
fn replacement_supersedes_exact_retention_selection() {
    let (v, d, b) = fixture();
    let scope = d.scope.clone();
    v.apply(3, d, Some(Arc::new(b.clone()))).unwrap();
    let job = Job {
        expected: b.handle(1),
        operation: "expire".into(),
        cutoff: 90,
        decision: retention::Decision::Delete,
    };
    let select = || Change {
        tenant: 1,
        actor: 2,
        conversation: 3,
        scope: scope.clone(),
        at: 90_000,
        id: b.uuid.clone(),
        action: Action::Select(job.clone()),
    };
    v.apply(4, select(), None).unwrap();
    assert!(v.apply(5, select(), None).is_err());
    v.replace(&scope, &b.uuid, &b.handle(1), &b.handle(2), None, None)
        .unwrap();
    assert!(v.apply(6, select(), None).is_err());
    let state = v.state.read().unwrap();
    assert!(state.jobs.is_empty() && state.selections.is_empty());
    assert_eq!(state.by_op.get("expire"), Some(&b.uuid));
}
