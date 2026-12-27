use super::{
    fixture::Fixture,
    grants::{binding, definition, get, grant},
};
use crate::changed_rows::Changed as _;
use crate::{Scope, Store};
use connect_protocol::{tasks::*, Limits};

#[test]
fn task_and_issuer_expiry_are_independent_upper_bounds() {
    let f = Fixture::new();
    let mut create = f.create();
    let TaskCommand::Create {
        definition: task, ..
    } = &mut create.command
    else {
        panic!("create")
    };
    task.expires_at = f.now + 60;
    let task = Fixture::record(f.run(&create).unwrap());
    let origin = binding("short", InvocationKind::Native);
    f.store
        .register_task_binding(&f.key.id, &task.id, &origin)
        .unwrap();
    assert_eq!(
        f.store
            .issue_task_grant(
                &f.key.id,
                "too-long",
                &definition(&task, origin.clone(), f.now)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let issuer = f
        .store
        .issue(
            &f.owner,
            Scope {
                operations: vec!["task_grant".into(), "send".into()],
                recipients: vec![f.owner.clone()],
            },
            f.now + 30,
        )
        .unwrap();
    let mut def = definition(&task, origin, f.now);
    def.expires_at = f.now + 31;
    assert_eq!(
        f.store
            .issue_task_grant(&issuer.id, "issuer-ceiling", &def)
            .unwrap_err()
            .code,
        "forbidden"
    );
    def.expires_at = f.now + 30;
    assert!(f
        .store
        .issue_task_grant(&issuer.id, "bounded", &def)
        .is_ok());
}

#[test]
fn issuer_and_registrar_revocation_deny_cached_handles_and_discovery() {
    for revoke_issuer in [false, true] {
        let f = Fixture::new();
        let task = f.task();
        let registrar = f
            .store
            .issue(&f.owner, Scope::operator(), f.now + 600)
            .unwrap();
        let issuer = f
            .store
            .issue(&f.owner, Scope::operator(), f.now + 600)
            .unwrap();
        let origin = binding("separate-delegation", InvocationKind::HostSession);
        f.store
            .register_task_binding(&registrar.id, &task.id, &origin)
            .unwrap();
        let grant = f
            .store
            .issue_task_grant(
                &issuer.id,
                "issue",
                &definition(&task, origin.clone(), f.now),
            )
            .unwrap();
        let handle = f
            .store
            .authenticate_task_grant(grant.expose_secret(), &origin)
            .unwrap();
        assert_eq!(f.store.task_invocation_grant(&handle).unwrap(), grant.grant);
        f.store
            .revoke(
                &f.store.authenticate(&f.key.token).unwrap(),
                if revoke_issuer {
                    &issuer.id
                } else {
                    &registrar.id
                },
            )
            .unwrap();
        assert!(f
            .store
            .execute_task_invocation(&handle, &get(&task))
            .is_err());
        assert!(f.store.task_invocation_grant(&handle).is_err());
    }
}

#[test]
fn lost_membership_and_removed_issuer_operations_deny_previous_authority() {
    for membership in [false, true] {
        let f = Fixture::new();
        let task = f.task();
        let issued = grant(&f, &task);
        let handle = f
            .store
            .authenticate_task_grant(issued.expose_secret(), &issued.grant.binding)
            .unwrap();
        let c = f.change_fixture();
        if membership {
            c.execute(
                "UPDATE participants SET active=0 WHERE conversation_id=?1 AND identity_id=?2",
                rusqlite::params![f.cid, f.owner],
            )
            .changed();
        } else {
            c.execute(
                "UPDATE credentials SET operations=?1 WHERE id=?2",
                rusqlite::params![
                    serde_json::to_string(&vec!["task_grant", "history"]).unwrap(),
                    f.key.id
                ],
            )
            .changed();
        }
        drop(c);
        assert_eq!(
            f.store
                .execute_task_invocation(&handle, &get(&task))
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
}

#[test]
fn binding_and_grant_capacity_preserve_matching_retries_and_rollback_failures() {
    let f = Fixture::new();
    let task = f.task();
    // Binding and grant now share the installation's receipt budget with
    // creation and the outstanding cancellation reserve. Allow exactly one
    // additional receipt at each stage, including across a writer restart.
    let capacity = |store: &Store| {
        let c = store.connection().unwrap();
        crate::tasks::budget::restore(&c).unwrap().1
            + crate::session_control::ending::budget::pending(&c).1
    };
    let mut capped = f.store;
    let before = capacity(&capped);
    capped.limits.operation_receipts = before + 1;
    let mut capped = capped.reopened_for_test();
    let origin = binding("one", InvocationKind::Native);
    capped
        .register_task_binding(&f.key.id, &task.id, &origin)
        .unwrap();
    capped
        .register_task_binding(&f.key.id, &task.id, &origin)
        .unwrap();
    assert_eq!(
        capped
            .register_task_binding(&f.key.id, &task.id, &binding("two", InvocationKind::Native))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let def = definition(&task, origin, f.now);
    assert_eq!(capacity(&capped), before + 1);
    capped.limits.operation_receipts += 1;
    let capped = capped.reopened_for_test();
    let grant = capped.issue_task_grant(&f.key.id, "one", &def).unwrap();
    assert_eq!(
        capped
            .issue_task_grant(&f.key.id, "one", &def)
            .unwrap()
            .expose_secret(),
        grant.expose_secret()
    );
    assert_eq!(
        capped
            .issue_task_grant(&f.key.id, "two", &def)
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(capacity(&capped), before + 2);
    let c = capped.connection().unwrap();
    let grants: u64 = c
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1",
            [connect_durable::session_journal::SUBJECT_TASK_GRANT],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(grants, 2);
    for table in ["task_bindings", "task_grants"] {
        let count: i64 = c
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0, "wrote retired {table}");
    }
}

#[test]
fn an_unknown_or_other_installation_secret_cannot_authenticate() {
    let f = Fixture::new();
    let task = f.task();
    let grant = grant(&f, &task);
    let handle = f
        .store
        .authenticate_task_grant(grant.expose_secret(), &grant.grant.binding)
        .unwrap();
    let unknown = format!("ctg1.{}.{}", uuid::Uuid::new_v4(), "0".repeat(64));
    assert_eq!(
        f.store
            .authenticate_task_grant(&unknown, &grant.grant.binding)
            .unwrap_err()
            .code,
        "unauthorized"
    );
    let other = Fixture::new();
    assert!(other
        .store
        .authenticate_task_grant(grant.expose_secret(), &grant.grant.binding)
        .is_err());
    assert_eq!(
        other
            .store
            .execute_task_invocation(&handle, &get(&task))
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn concurrent_matching_issuance_has_one_secret_and_changed_intent_conflicts() {
    let f = Fixture::new();
    let task = f.task();
    let origin = binding("race", InvocationKind::Native);
    f.store
        .register_task_binding(&f.key.id, &task.id, &origin)
        .unwrap();
    let def = definition(&task, origin, f.now);
    let other = Store::open(&f._dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let grants = std::thread::scope(|scope| {
        let one = scope.spawn(|| {
            barrier.wait();
            f.store.issue_task_grant(&f.key.id, "race", &def).unwrap()
        });
        let two = scope.spawn(|| {
            barrier.wait();
            other.issue_task_grant(&f.key.id, "race", &def).unwrap()
        });
        (one.join().unwrap(), two.join().unwrap())
    });
    assert_eq!(grants.0.expose_secret(), grants.1.expose_secret());
    let mut changed = def;
    changed.expires_at += 1;
    assert_eq!(
        f.store
            .issue_task_grant(&f.key.id, "race", &changed)
            .unwrap_err()
            .code,
        "request-conflict"
    );
}

#[test]
fn installed_grant_revocation_spends_no_extra_receipt_at_capacity_or_after_restart() {
    use crate::session_control::ending::budget::pending;
    let mut f = Fixture::new();
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let task = f.task();
    let issued = grant(&f, &task);
    let invocation = f
        .store
        .authenticate_task_grant(issued.expose_secret(), &issued.grant.binding)
        .unwrap();
    let (held, receipts) = {
        let c = f.store.connection().unwrap();
        (crate::tasks::budget::restore(&c).unwrap().1, pending(&c).1)
    };
    assert!(receipts > 0);
    f.store.limits.operation_receipts = held + receipts;
    assert_eq!(
        f.store
            .register_task_binding(
                &f.key.id,
                &task.id,
                &binding("overflow", InvocationKind::Native)
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert!(f.store.task_invocation_grant(&invocation).is_ok());
    for _ in 0..2 {
        f.store
            .revoke_task_grant(&f.key.id, &issued.grant.id)
            .unwrap();
        assert!(f.store.task_invocation_grant(&invocation).is_err());
        assert_eq!(pending(&f.store.connection().unwrap()).1, receipts);
    }
    drop(invocation);
    drop(writer);
    let Fixture { _dir, store, .. } = f;
    drop(store);
    let store = Store::open(&_dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let transition = store
        .session_capacity(crate::runtime_transition_journal())
        .unwrap();
    let writer = std::sync::Arc::new(
        connect_durable::Durable::open(
            store.path(),
            connect_durable::Config {
                installation_id: [4; 16],
                id_secret: [3; 32],
                transition_journal: Some(transition),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    store.bind_session_writer(&writer).unwrap();
    assert_eq!(pending(&store.connection().unwrap()).1, receipts);
    assert!(store
        .authenticate_task_grant(issued.expose_secret(), &issued.grant.binding)
        .is_err());
}
