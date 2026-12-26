//! Exercise the public path and count executions on the actual reader.
//! Discovery supplies only fences. Held projections read current sources again.
use super::*;
use crate::changed_rows::Changed as _;
use std::{cell::Cell, sync::Arc};

#[derive(Default, Clone, Copy, Debug)]
struct Reads {
    rosters: usize,
    owners: usize,
    operations: usize,
    receipts: usize,
    participants: usize,
    repeated_members: usize,
}
thread_local! {
    static READS: Cell<Reads> = Cell::new(Reads::default());
}
fn trace(sql: &str) {
    let mut reads = READS.get();
    if sql.contains("SELECT p.identity_id,p.participant_id,p.kind,p.role,p.membership_epoch,") {
        reads.rosters += 1;
    } else if sql.contains("SELECT created_at,record_id FROM operations WHERE owner_id=") {
        reads.owners += 1;
    } else if sql.contains("tenant_id,owner_id,digest,intent_json,ledger_version,tombstoned,") {
        reads.operations += 1;
    } else if sql.contains("o.digest,o.intent_json,o.result_json,o.problem_json,o.state,") {
        reads.receipts += 1;
    } else if sql.contains("SELECT p.participant_id,p.kind,p.role,p.membership_epoch,p.active,") {
        reads.participants += 1;
    } else if sql.contains("SELECT identity_id FROM participants WHERE conversation_id=") {
        reads.repeated_members += 1;
    }
    READS.set(reads);
}

fn capture(f: &Fixture, events: bool, who: usize, size: u32) -> Result<SnapshotPage> {
    if events {
        f.store
            .conversation_events(
                &f.keys[who],
                &f.cid,
                EventQuery {
                    limit: Some(size),
                    ..Default::default()
                },
            )?
            .snapshot
            .ok_or_else(Error::storage)
    } else {
        f.store.conversation_snapshot(
            &f.keys[who],
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(size),
            },
        )
    }
}

#[test]
fn snapshot_and_subscription_read_each_roster_and_control_receipt_once_per_phase() {
    for events in [false, true] {
        let f = Fixture::new();
        f.store
            .publish_runtime_roster(event_roster(&f, "read-cost"))
            .unwrap();
        let observe = |callback: Option<fn(&str)>| {
            if events {
                f.store.connection().unwrap().trace(callback);
            } else {
                f.store.snapshot_reader.take(None).unwrap().trace(callback);
            }
        };
        let before = snapshot_capture_count();
        snapshot_test_probe::take_reads();
        READS.set(Reads::default());
        observe(Some(trace));
        let page = capture(&f, events, 0, 100).unwrap();
        observe(None);
        let counts = snapshot_test_probe::take_reads();
        let sql = READS.get();
        assert_eq!(snapshot_capture_count() - before, 1);
        assert_eq!(counts.rosters, 2, "{counts:?}");
        assert_eq!(counts.owners, 2, "{counts:?}");
        assert_eq!(counts.operations, 2, "{counts:?}");
        assert_eq!(counts.receipts, 2, "{counts:?}");
        assert_eq!(sql.rosters, 0, "{sql:?}");
        assert_eq!(sql.owners, 0, "{sql:?}");
        assert_eq!(sql.operations, 0, "{sql:?}");
        assert_eq!(sql.receipts, 0, "{sql:?}");
        assert_eq!(sql.repeated_members, 0, "{sql:?}");
        assert!(sql.participants <= 10, "{sql:?}");
        assert!(page.next.is_none());
        assert_eq!(
            page.items
                .iter()
                .filter(|item| matches!(item, SnapshotItem::Participant(_)))
                .count(),
            3
        );
        assert!(page
            .items
            .iter()
            .any(|item| matches!(item, SnapshotItem::Session(s) if s.id == "read-cost")));
        let operation = page
            .items
            .iter()
            .find_map(|item| match item {
                SnapshotItem::Operation(op) if op.operation_id == "create" => Some(op),
                _ => None,
            })
            .unwrap();
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
        let expected =
            crate::transitions::snapshot_record(&c, &actor, &operation.record_id).unwrap();
        assert_eq!(operation, &expected);
    }
}

fn active(f: &Fixture, who: usize, present: bool) {
    // A different operator changes the grant, so the subject cannot gain a
    // receipt merely because this test rotated their appearance.
    let issuer = &f.keys[usize::from(who == 0)];
    let before = f.store.membership_snapshot(issuer, &f.cid).unwrap();
    let change = if present {
        MembershipAction::Add {
            identity_id: f.ids[who].clone(),
            kind: connect_protocol::provisioning::IdentityKind::Human,
            role: "participant".into(),
        }
    } else {
        let prior = before
            .participants
            .iter()
            .find(|m| m.identity_id == f.ids[who])
            .unwrap();
        MembershipAction::Remove {
            participant_id: prior.participant_id.clone(),
            reason: None,
        }
    };
    let MembershipOutcome::Participant {
        participant,
        revision,
        ..
    } = f
        .store
        .execute_membership(
            issuer,
            MembershipRequest {
                operation_id: format!("roster-{who}-{}", before.revision),
                conversation_id: f.cid.clone(),
                expected_revision: before.revision,
                change,
            },
        )
        .unwrap()
    else {
        panic!("Expected a participant mutation")
    };
    assert_eq!(revision, before.revision + 1);
    assert_eq!(participant.identity_id, f.ids[who]);
    assert_eq!(participant.active, present);
    assert_eq!(participant.membership_epoch, if present { 2 } else { 1 });
}

#[test]
fn changed_membership_after_discovery_never_publishes_an_uncovered_page() {
    for events in [false, true] {
        let f = Arc::new(Fixture::new());
        active(&f, 2, false);
        let publisher = f.clone();
        let err = snapshot_test_probe::with_discovery(
            move || active(&publisher, 2, true),
            || capture(&f, events, 1, 1),
        )
        .unwrap_err();
        assert_eq!(err.code, "authority-busy");
        assert!(f.store.events.snapshots.lock().unwrap().is_empty());
        assert!(capture(&f, events, 1, 100)
            .unwrap()
            .items
            .iter()
            .any(|item| matches!(item, SnapshotItem::Participant(m) if m.identity_id == f.ids[2])));

        let publisher = f.clone();
        let err = snapshot_test_probe::with_discovery(
            move || active(&publisher, 1, false),
            || capture(&f, events, 1, 1),
        )
        .unwrap_err();
        assert_eq!(err.code, "forbidden");
        assert!(f.store.events.snapshots.lock().unwrap().is_empty());
    }
}

#[test]
fn withdrawn_session_and_previous_membership_receipt_are_absent_after_discovery() {
    for events in [false, true] {
        let f = Arc::new(Fixture::new());
        f.store
            .publish_runtime_roster(event_roster(&f, "old"))
            .unwrap();
        let before = capture(&f, events, 0, 100).unwrap();
        assert!(before.items.iter().any(
            |item| matches!(item, SnapshotItem::Operation(op) if op.operation_id == "create")
        ));
        assert!(before
            .items
            .iter()
            .any(|item| matches!(item, SnapshotItem::Session(s) if s.id == "old")));
        let publisher = f.clone();
        let page = snapshot_test_probe::with_discovery(
            move || {
                publisher.store.withdraw_runtime_roster("old").unwrap();
                active(&publisher, 0, false);
                active(&publisher, 0, true);
            },
            || capture(&f, events, 0, 100),
        )
        .unwrap();
        assert!(!page.items.iter().any(|item| matches!(
            item,
            SnapshotItem::Session(_)
                | SnapshotItem::SessionParticipant(_)
                | SnapshotItem::Operation(_)
        )));
        assert!(page
            .items
            .iter()
            .any(|item| matches!(item, SnapshotItem::Participant(m) if m.identity_id == f.ids[0])));
        assert!(f.store.events.snapshots.lock().unwrap().is_empty());
    }
}

#[test]
fn creation_receipt_keeps_its_identity_reader_after_a_member_leaves() {
    let f = Arc::new(Fixture::new());
    active(&f, 2, false);
    // The current roster alone no longer covers the original recipient.
    let active_scopes = {
        let db = f.store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&db, &f.cid, AuthorityMode::Read).unwrap()
    };
    let held = f.store.try_acquire_authority(&active_scopes).unwrap();
    let denied = f
        .store
        .conversation_events_with_authority(
            &f.keys[0],
            &f.cid,
            EventQuery {
                limit: Some(1),
                ..Default::default()
            },
            &held,
        )
        .unwrap_err();
    assert_eq!(denied.code, "authority-busy");
    assert!(f.store.events.snapshots.lock().unwrap().is_empty());
    drop(held);

    let former = AuthorityScope::identity(&f.ids[2], AuthorityMode::Write).unwrap();
    let probe = former.clone();
    let publisher = f.clone();
    let page = snapshot_test_probe::with_checkpoint(
        move || {
            let denied = publisher
                .store
                .try_acquire_authority(&[probe])
                .err()
                .unwrap();
            assert_eq!(denied.code, "authority-busy");
        },
        || capture(&f, false, 0, 100),
    )
    .unwrap();
    assert!(page
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Operation(op) if op.operation_id == "create")));
    assert!(!page
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Participant(m) if m.identity_id == f.ids[2])));
    assert!(f.store.try_acquire_authority(&[former]).is_ok());
}

#[test]
fn decision_depth_and_cycle_are_bounded_before_rendering_or_publishing_a_page() {
    // Nested decisions exist only on imported installations. Use a real
    // imported parent. The current writer never creates an operations row.
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let key = store
        .issue(&alice, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let cid = "historical".to_string();
    store.import_prior_room_for_test(&cid, &alice, &bob);
    let f = Fixture {
        session_host: Default::default(),
        offers: Default::default(),
        dir,
        store,
        ids: vec![alice, bob],
        keys: vec![key],
        cid,
    };
    {
        let db = f.conversation_fixture_writer();
        let mut previous = String::from("malformed-0");
        db.execute(
            "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,
             command_type,conversation_id,state,result_json,created_at,updated_at)
             VALUES(?1,'tnt_default',?2,'create',?3,'provision.identity',?4,'completed',NULL,100,100)",
            params![previous, f.ids[0], "0".repeat(64), f.cid]
        ).unwrap();
        for n in 1..=32 {
            let record = format!("malformed-{n}");
            assert_eq!(
                db.execute(
                    "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,
                       command_type,conversation_id,state,result_json,created_at,updated_at)
                     SELECT ?1,tenant_id,owner_id,?1,digest,'operation.cancel',conversation_id,
                       'completed','{}',?2,?2 FROM operations WHERE record_id=?3",
                    params![record, 100 - n, previous],
                )
                .unwrap(),
                1
            );
            db.execute(
                "INSERT INTO operation_decisions VALUES(?1,?2,'cancel')",
                params![record, previous],
            )
            .unwrap();
            previous = record;
        }
    }
    let f = Fixture {
        store: f.store.owned_for_test().unwrap(),
        ..f
    };
    f.session_host
        .get_or_init(|| f.store.session_host_for_test());
    let read = |record: &str| {
        let db = f.store.connection().unwrap();
        let actor = actor_from_connection(&db, &f.keys[0]).unwrap();
        crate::transitions::snapshot_record(&db, &actor, record)
    };
    // The original plus 31 linked decisions fit exactly.
    assert_eq!(read("malformed-31").unwrap().operation_id, "malformed-31");
    for cycle in [false, true] {
        if cycle {
            f.conversation_fixture_writer()
                .execute(
                    "UPDATE operation_decisions SET target_record_id=operation_record_id
                     WHERE operation_record_id='malformed-32'",
                    [],
                )
                .changed();
        }
        assert_eq!(read("malformed-32").unwrap_err().code, "capacity-exceeded");
        for events in [false, true] {
            let denied = capture(&f, events, 0, 1).unwrap_err();
            assert_eq!(denied.code, "capacity-exceeded");
            assert!(f.store.events.snapshots.lock().unwrap().is_empty());
        }
    }
}

#[test]
fn journal_originals_share_snapshot_order_and_stay_in_the_issuer_and_room() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
            .unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let alice_key = store
        .issue(&alice, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let bob_key = store
        .issue(&bob, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    // Snapshots of a mounted installation need its Session history reader.
    let _host = store.session_host_for_test();
    let create = |id: &str| {
        let cmd = Operation::Create {
            request_id: id.into(),
            request: connect_protocol::conversations::CreateRequest::persistent(vec![bob.clone()]),
        };
        let Outcome::Conversation(room) = store.execute(&alice_key, &cmd).unwrap() else {
            panic!()
        };
        room.id
    };
    let first = create("open-first");
    let _other = create("open-other");
    let send = Operation::Send {
        request_id: "send-first".into(),
        conversation_id: first.clone(),
        message: MessageDraft::text_all("visible only in the original room"),
    };
    store.execute(&alice_key, &send).unwrap();
    store.execute(&alice_key, &send).unwrap();
    let capture = |key: &str| {
        store
            .conversation_snapshot(
                key,
                &first,
                SnapshotQuery {
                    page: None,
                    limit: Some(100),
                },
            )
            .unwrap()
            .items
            .into_iter()
            .filter_map(|item| match item {
                SnapshotItem::Operation(op) => Some((op.created_at, op.record_id, op.operation_id)),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let seen = capture(&alice_key);
    assert_eq!(seen.len(), 2);
    assert!(seen[0] < seen[1]);
    assert!(seen.iter().any(|v| v.2 == "open-first"));
    assert!(seen.iter().any(|v| v.2 == "send-first"));
    assert!(capture(&bob_key).is_empty());
}
