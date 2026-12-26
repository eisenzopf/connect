//! The owner keeps finished commands in its journal, not in SQL. A client may
//! still name one in a later cancel, and gets the ordinary answer.
use super::*;
use connect_protocol::events::{EventQuery, JournalData};

fn cancel(store: &Store, key: &str, own: &str, target: &str) -> Result<OperationRecord> {
    store.execute_operation_action(
        key,
        OperationAction::Cancel {
            operation_id: own.into(),
            target_operation_id: target.into(),
            reason: None,
        },
    )
}
/// Signed decisions, and the two SQL tables that must not receive any.
fn written(store: &Store) -> (u64, u64, u64) {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT (SELECT COUNT(*) FROM main.durable_journal_facts WHERE subject_kind=40),
                    (SELECT COUNT(*) FROM main.operations),
                    (SELECT COUNT(*) FROM main.operation_decisions)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

#[test]
fn cancelling_a_finished_owner_command_answers_already_terminal() {
    let f = Fixture::new();
    let before = written(&f.store);
    assert_eq!((before.1, before.2), (0, 0));
    let anchor = f
        .store
        .conversation_snapshot(&f.keys[0], &f.request.conversation_id, Default::default())
        .unwrap()
        .cursor;
    let mut answers = vec![];
    // One command belongs to a conversation, the other to none.
    for (n, target) in ["room", "issue-initial-phone"].into_iter().enumerate() {
        let own = format!("late-cancel-{target}");
        let first = cancel(&f.store, &f.keys[0], &own, target)
            .unwrap_or_else(|e| panic!("{target}: {} {}", e.code, e.message));
        assert_eq!(first.state, OperationState::Completed, "{target}");
        assert_eq!(first.command_type, "operation.cancel");
        assert_eq!(
            first.result,
            Some(
                json!({"target_operation_id":target,"state_at_decision":"completed",
                "disposition":"already_terminal","evidence_id":null})
            )
        );
        let added = before.0 + n as u64 + 1;
        assert_eq!(written(&f.store), (added, 0, 0), "{target}");
        // The same request is the same decision, and no second fact.
        assert_eq!(
            cancel(&f.store, &f.keys[0], &own, target).unwrap(),
            first,
            "{target}"
        );
        let read = OperationAction::Get {
            operation_id: own.clone(),
        };
        assert_eq!(
            f.store.execute_operation_action(&f.keys[0], read).unwrap(),
            first
        );
        assert_eq!(written(&f.store), (added, 0, 0), "{target}");
        answers.push((own, target, first));
    }
    // One ID cannot answer for another target, or name itself a target.
    let (own, _, _) = &answers[0];
    assert_eq!(
        cancel(&f.store, &f.keys[0], own, "issue-initial-phone")
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        cancel(&f.store, &f.keys[0], "cancel-the-cancel", own)
            .unwrap_err()
            .code,
        "invalid-request"
    );
    assert_eq!(written(&f.store), (before.0 + 2, 0, 0));
    // The caller's conversation reports its own decision once.
    let events = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.request.conversation_id,
            EventQuery {
                after: Some(anchor),
                ..Default::default()
            },
        )
        .unwrap();
    let notices = events
        .events
        .iter()
        .filter(|e| e.kind == "operation_decision")
        .collect::<Vec<_>>();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].session_id, None);
    assert_eq!(
        answers[0].2.causal_event_ids,
        vec![notices[0].event_id.clone()]
    );
    assert!(
        matches!(&notices[0].data, JournalData::Operation { record_id, state, .. }
        if record_id == &answers[0].2.record_id && *state == OperationState::Completed)
    );

    // A cold start restores the same decisions from the journal alone.
    let path = f.store.path.clone();
    let key = f.keys[0].clone();
    drop(f.packet_scope);
    drop(f.store);
    let saved = f._session_host.stop_for_restart();
    let next = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _host = next.restored_session_host_for_test(saved, &key);
    for (own, target, first) in answers {
        assert_eq!(cancel(&next, &key, &own, target).unwrap(), first);
    }
    assert_eq!(written(&next), (before.0 + 2, 0, 0));
}

#[test]
fn a_late_cancel_needs_permission_and_its_own_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("initial.sqlite3");
    // No command opens a second tenant, so it was there before the owner.
    let older = Store::initialize(&path, Limits::default()).unwrap();
    older
        .connection()
        .unwrap()
        .execute_batch(
            "INSERT INTO tenants(id) VALUES('tnt_other');
             INSERT INTO identities(id,alias,capabilities,tenant_id)
             VALUES('id_other','elsewhere','[]','tnt_other');",
        )
        .unwrap();
    drop(older);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let f = Fixture::in_store(dir, store);
    let issue = |identity: &str, scope: Scope| {
        f.store
            .issue(identity, scope, crate::now() + 600)
            .unwrap()
            .id
    };
    // Equal but for the one permission under test.
    let narrow = |more: &[&str]| Scope {
        operations: ["admin", "create", "conversation.get", "operation.get"]
            .iter()
            .chain(more)
            .map(|o| (*o).to_owned())
            .collect(),
        recipients: vec!["*".into()],
    };
    let reader = issue(&f.ids[0], narrow(&[]));
    let canceller = issue(&f.ids[0], narrow(&["operation.cancel"]));
    let foreign = issue("id_other", Scope::operator());
    let before = written(&f.store);
    for target in ["room", "issue-initial-phone"] {
        for (who, key) in [
            ("no permission", &reader),
            ("another member", &f.keys[2]),
            ("another tenant", &foreign),
        ] {
            let refused = cancel(&f.store, key, "late-cancel", target).unwrap_err();
            assert_eq!(refused.code, "forbidden", "{who} {target}");
        }
        assert_eq!(written(&f.store), before, "{target}");
    }
    // Nothing above reserved the ID for its real owner.
    cancel(&f.store, &canceller, "late-cancel", "room").unwrap();
    cancel(
        &f.store,
        &canceller,
        "late-cancel-phone",
        "issue-initial-phone",
    )
    .unwrap();
    assert_eq!(written(&f.store), (before.0 + 2, 0, 0));
    // A replay asks for the same permission as the first request.
    assert_eq!(
        cancel(&f.store, &reader, "late-cancel", "room")
            .unwrap_err()
            .code,
        "forbidden"
    );
}

/// The Session runtime owns its own commands. The service asks it first, and it
/// answers for a settled one. The Store has no record to read or cancel.
#[test]
fn a_session_command_is_not_the_stores_to_cancel() {
    let f = Fixture::new();
    let before = written(&f.store);
    let read = OperationAction::Get {
        operation_id: f.request.operation_id.clone(),
    };
    assert_eq!(
        f.store
            .execute_operation_action(&f.keys[0], read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        cancel(&f.store, &f.keys[0], "late-cancel", &f.request.operation_id)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(written(&f.store), before);
}

/// Authority ends while the decision is already written but not committed. A
/// revocation cannot do that: it needs a writer this command excludes. Expiry
/// can, so it is read again immediately before the commit.
#[test]
fn a_late_cancel_whose_authority_ends_before_its_commit_writes_nothing() {
    use std::sync::{Arc, Mutex};
    for target in ["room", "issue-initial-phone"] {
        let f = Fixture::new();
        let start = crate::now();
        let clock = crate::test_clock::Clock::at(start);
        let key = f
            .store
            .issue(&f.ids[0], Scope::operator(), start + 60)
            .unwrap()
            .id;
        let before = written(&f.store);
        let other = Store::open(&f.store.path, Limits::default()).unwrap();
        let caller =
            crate::AuthorityScope::identity(&f.ids[0], crate::AuthorityMode::Write).unwrap();
        let seen = Arc::new(Mutex::new(vec![]));
        let inside = seen.clone();
        {
            let c = f.store.connection().unwrap();
            c.create_scalar_function(
                "authority_ends_v1",
                0,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                move |_| {
                    let excluded = other
                        .try_acquire_authority(std::slice::from_ref(&caller))
                        .is_err();
                    inside.lock().unwrap().push(excluded);
                    // The outer clock restores its own second when it drops.
                    std::mem::forget(crate::test_clock::Clock::at(start + 60));
                    Ok(0)
                },
            )
            .unwrap();
            c.execute_batch(
                "CREATE TEMP TRIGGER authority_ends AFTER INSERT ON main.durable_journal_facts
                 WHEN NEW.subject_kind=40 BEGIN SELECT authority_ends_v1(); END;",
            )
            .unwrap();
        }
        let refused = cancel(&f.store, &key, "late-cancel", target).unwrap_err();
        assert_eq!(refused.code, "forbidden", "{target}");
        assert_eq!(*seen.lock().unwrap(), [true], "{target}");
        assert_eq!(written(&f.store), before, "{target}");
        f.store
            .connection()
            .unwrap()
            .execute_batch("DROP TRIGGER authority_ends;")
            .unwrap();
        clock.set(start);
        // The refusal kept neither the ID nor an uncommitted decision.
        let read = OperationAction::Get {
            operation_id: "late-cancel".into(),
        };
        assert!(f.store.execute_operation_action(&key, read).is_err());
        let answer = cancel(&f.store, &key, "late-cancel", target).unwrap();
        assert_eq!(answer.state, OperationState::Completed);
        assert_eq!(written(&f.store), (before.0 + 1, 0, 0), "{target}");
    }
}

/// Reconcile names evidence, and evidence belongs to an SQL operation. A
/// finished command of this owner has none and can be given none.
#[test]
fn a_finished_owner_command_has_no_evidence_to_reconcile() {
    use connect_protocol::transitions::ReconcileOutcome;
    let f = Fixture::new();
    let before = written(&f.store);
    for target in ["room", "issue-initial-phone"] {
        assert!(f
            .store
            .record_transition_evidence(
                &f.keys[0],
                target,
                "late-evidence",
                crate::EvidenceSource::ProviderStatus,
                ReconcileOutcome::Failed,
                None,
            )
            .is_err());
        for (outcome, code) in [
            (ReconcileOutcome::Completed, "forbidden"),
            (ReconcileOutcome::Failed, "conflict"),
        ] {
            let refused = f
                .store
                .execute_operation_action(
                    &f.keys[0],
                    OperationAction::Reconcile {
                        operation_id: "late-reconcile".into(),
                        target_operation_id: target.into(),
                        outcome,
                        evidence_id: "late-evidence".into(),
                        release: None,
                    },
                )
                .unwrap_err();
            assert_eq!(refused.code, code, "{target} {outcome:?}");
        }
    }
    assert_eq!(written(&f.store), before);
    let evidence: u64 = f
        .store
        .connection()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM main.operation_evidence", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(evidence, 0);
}
