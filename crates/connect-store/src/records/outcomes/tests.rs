#![allow(clippy::unwrap_used)]
use super::*;
use connect_protocol::Limits;
mod lifecycle;
struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    room: crate::records::fixture::Room,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let room = crate::records::fixture::Room::new(&store);
        room.publish(&store, false);
        Self {
            _dir: dir,
            store,
            room,
        }
    }
    fn end(&self, state: &str, reason: &str) {
        let roster = self.room.roster(&self.store, state, reason);
        self.store.publish_runtime_roster(roster).unwrap();
    }
    fn pending(&self) -> RecordIntent {
        let id = self.store.pending_record_intents(1).unwrap().pop().unwrap();
        intent(&self.store.connection().unwrap(), &id)
            .unwrap()
            .unwrap()
    }
    fn finalize(&self, i: &RecordIntent) -> Result<bool> {
        self.store
            .finalize_record_intent(&i.uuid, |i| Ok((encoded(i), self.room.epochs())))
    }
    fn records(&self) -> Vec<RecordHandle> {
        self.store
            .list_records("tnt_default", &self.room.scope.conversation_id, None)
            .unwrap()
    }
    fn membership(&self, change: connect_protocol::membership::MembershipAction) {
        let cid = &self.room.scope.conversation_id;
        let revision = self
            .store
            .membership_snapshot(&self.room.key, cid)
            .unwrap()
            .revision;
        self.store
            .execute_membership(
                &self.room.key,
                connect_protocol::membership::MembershipRequest {
                    operation_id: format!("membership-{revision}"),
                    conversation_id: cid.clone(),
                    expected_revision: revision,
                    change,
                },
            )
            .unwrap();
    }
}
fn encoded(i: &RecordIntent) -> RecordBytes {
    RecordBytes {
        uuid: i.uuid.clone(),
        body: serde_json::to_vec(
            &serde_json::json!({"vcon":"0.4.0","uuid":i.uuid,"created_at":"2026-10-21T00:00:00Z"}),
        )
        .unwrap(),
        manifest: b"{}".to_vec(),
    }
}
#[test]
fn terminal_intent_is_atomic_stable_and_frozen_for_every_terminal_state() {
    for state in ["ended", "rejected", "cancelled", "failed"] {
        let f = Fixture::new();
        assert!(f.store.pending_record_intents(1).unwrap().is_empty());
        f.end(state, "original-reason");
        let original = f.pending();
        assert_eq!(
            uuid::Uuid::parse_str(&original.uuid)
                .unwrap()
                .get_version_num(),
            8
        );
        assert_eq!(original.snapshot["state"], state);
        assert_eq!(original.snapshot["reason"], "original-reason");
        assert_eq!(
            original.snapshot["appearances"].as_array().unwrap().len(),
            2
        );
        assert_eq!(original.snapshot["audience"].as_array().unwrap().len(), 2);
        // The same end told again, and a person who leaves later, change
        // nothing in what the call left behind.
        f.end(state, "later-reason");
        f.membership(connect_protocol::membership::MembershipAction::Remove {
            participant_id: f.room.b.clone(),
            reason: None,
        });
        let after = f.pending();
        assert_eq!(original.uuid, after.uuid);
        assert_eq!(original.snapshot, after.snapshot);
    }
}
#[test]
fn finalization_commits_record_epochs_and_snapshot_release_or_rolls_back_all_of_them() {
    let f = Fixture::new();
    f.end("ended", "finished");
    let original = f.pending();
    assert!(f
        .store
        .finalize_record_intent(&original.uuid, |i| {
            let mut epochs = f.room.epochs();
            epochs[0].participant_id = "part_foreign".into();
            Ok((encoded(i), epochs))
        })
        .is_err());
    assert_eq!(f.pending().snapshot, original.snapshot);
    assert!(f.records().is_empty());
    assert!(f.finalize(&original).unwrap());
    assert!(f.store.pending_record_intents(1).unwrap().is_empty());
    let c = f.store.connection().unwrap();
    assert!(intent(&c, &original.uuid).unwrap().is_none());
    let record = objects::current(&c, &original.uuid).unwrap().unwrap();
    assert!(record.groups(&f.room.a, 1).contains("session"));
    assert!(record.groups(&f.room.a, 2).is_empty());
    drop(c);
    let once = || {
        f.store.finalize_record_intent(&original.uuid, |_| {
            panic!("a finished or deleted record cannot be built again")
        })
    };
    assert!(!once().unwrap());
    let h = f.records().pop().unwrap();
    f.store
        .mutate_record(
            &original.scope,
            "delete",
            RecordMutationKind::Delete,
            "delete-v1",
            &h,
            |_| Ok(None),
        )
        .unwrap();
    assert!(!once().unwrap());
    assert!(f.records().is_empty());
}
#[test]
fn a_failed_call_freezes_only_its_own_people() {
    let f = Fixture::new();
    // In the conversation, but never in this call.
    let other = f.store.create_identity("other").unwrap().id;
    f.membership(connect_protocol::membership::MembershipAction::Add {
        identity_id: other,
        kind: connect_protocol::provisioning::IdentityKind::Human,
        role: "participant".into(),
    });
    f.end("failed", "no-answer");
    let snapshot = f.pending().snapshot;
    assert_eq!(snapshot["audience_count"], 2);
    assert_eq!(snapshot["appearance_count"], 2);
    let mut expected = vec![f.room.a.clone(), f.room.b.clone()];
    expected.sort();
    for people in ["audience", "appearances"] {
        let named = snapshot[people]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["participant_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(named, expected, "{people}");
    }
}
#[test]
fn outcome_slot_remains_available_at_the_ordinary_record_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ephemeral-state");
    let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
    let store = Store::initialize_ephemeral(&path, Limits::default(), &owner).unwrap();
    let room = crate::records::fixture::Room::new(&store);
    room.publish(&store, false);
    objects::fill_ordinary_prefix(&store, &room).unwrap();
    let original = room.pending(&store);
    let mut other = original.clone();
    other.uuid = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        store
            .put_record(&other.scope, encoded(&other))
            .err()
            .unwrap()
            .code,
        "capacity-exceeded"
    );
    assert!(store
        .put_record(&original.scope, encoded(&original))
        .is_err());
    assert!(store
        .finalize_record_intent(&original.uuid, |i| Ok((encoded(i), room.epochs())))
        .unwrap());
    assert_eq!(
        store
            .list_records(&room.scope.tenant_id, &room.scope.conversation_id, None)
            .unwrap()
            .len(),
        MAX_RECORDS
    );
}

#[test]
fn pending_discovery_and_atomic_ready_journal_survive_reopen_without_duplicate_finalization() {
    use connect_protocol::events::{EventQuery, JournalData, RecordAvailability, SnapshotQuery};
    let f = Fixture::new();
    let key = f.room.key.clone();
    let cid = f.room.scope.conversation_id.clone();
    f.end("ended", "finished");
    let original = f.pending();
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &key).unwrap();
    assert!(matches!(
        super::super::read::availability(&c, &actor, &cid, "sess_record").unwrap(),
        Some(RecordAvailability::Pending { .. })
    ));
    drop(c);
    let history = f.store.empty_session_history_for_test();
    let cursor = f
        .store
        .conversation_snapshot(&key, &cid, SnapshotQuery::default())
        .unwrap()
        .cursor;
    assert!(f.finalize(&original).unwrap());
    assert!(!f
        .store
        .finalize_record_intent(&original.uuid, |_| panic!("must not recreate"))
        .unwrap());
    let path = f.store.path().to_owned();
    drop((history, f.store));
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _history = store.empty_session_history_for_test();
    // Service restart restores the exact terminal roster.
    f.room.publish(&store, true);
    let page = store
        .conversation_events(
            &key,
            &cid,
            EventQuery {
                after: Some(cursor),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        page.events
            .iter()
            .filter(|e| matches!(
                e.data,
                JournalData::Record(RecordAvailability::Ready { .. })
            ))
            .count(),
        1
    );
    assert!(store
        .conversation_snapshot(&key, &cid, SnapshotQuery::default())
        .unwrap()
        .items
        .iter()
        .any(|i| matches!(
            i,
            connect_protocol::events::SnapshotItem::Record(RecordAvailability::Ready { .. })
        )));
}
#[test]
fn readiness_journal_capacity_refusal_rolls_back_bytes_and_retries_original_intent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    let room = crate::records::fixture::Room::new(&store);
    let original = room.pending(&store);
    let old = crate::session_control::ending::budget::durable_usage(&store).0;
    drop(store);
    let mut limits = Limits::default();
    limits.journal_events = old + 1;
    let store = Store::open_owned_for_test(&path, limits).unwrap();
    // Service restart restores the exact terminal roster before finalization.
    assert_eq!(room.pending(&store).uuid, original.uuid);
    let before = Store::inspect_snapshot(&path).unwrap();
    assert_eq!(
        store
            .finalize_record_intent(&original.uuid, |i| Ok((encoded(i), room.epochs())))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(Store::inspect_snapshot(&path).unwrap(), before);
    assert!(store
        .list_records(&room.scope.tenant_id, &room.scope.conversation_id, None)
        .unwrap()
        .is_empty());
    assert_eq!(
        store.pending_record_intents(1).unwrap(),
        vec![original.uuid.clone()]
    );
    drop(store);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    assert_eq!(room.pending(&store).uuid, original.uuid);
    assert!(store
        .finalize_record_intent(&original.uuid, |i| Ok((encoded(i), room.epochs())))
        .unwrap());
    assert_eq!(
        crate::session_control::ending::budget::durable_usage(&store).0,
        old + 2
    );
}

#[test]
fn readiness_failure_rolls_back_record_audience_journal_and_snapshot_release_then_recovers_once() {
    let f = Fixture::new();
    f.end("ended", "finished");
    let original = f.pending();
    let outage = |sql: &str| f.store.connection().unwrap().execute_batch(sql).unwrap();
    outage(
        "CREATE TRIGGER fail_ready BEFORE INSERT ON durable_journal_facts
         BEGIN SELECT RAISE(ABORT,'controlled readiness failure'); END",
    );
    assert!(f.finalize(&original).is_err());
    assert_eq!(f.pending().snapshot, original.snapshot);
    assert!(f.records().is_empty());
    assert!(f.store.record_ready_notices(0).unwrap().is_empty());
    let c = f.store.connection().unwrap();
    assert!(objects::current(&c, &original.uuid).unwrap().is_none());
    drop(c);
    outage("DROP TRIGGER fail_ready");
    assert!(f.finalize(&original).unwrap());
    assert!(!f
        .store
        .finalize_record_intent(&original.uuid, |_| panic!("replay is read only"))
        .unwrap());
    assert_eq!(f.records().len(), 1);
    assert_eq!(f.store.record_ready_notices(0).unwrap().len(), 1);
}

#[test]
fn batch_distinguishes_contention_from_mixed_failure_without_record_data() {
    let mut batch = RecordIntentBatch::default();
    batch.observe(Ok(true));
    batch.observe(Ok(false));
    assert!(!batch.only_authority_busy());
    for _ in 0..2 {
        batch.observe(Err(Error::new("authority-busy", "private record name")));
    }
    assert!(batch.only_authority_busy());
    batch.observe(Err(Error::storage()));
    assert!(!batch.only_authority_busy());
    batch.observe(Err(Error::new("private-record-id", "private record body")));
    batch.observe(Err(Error::new("authority-busy-extra", "private metadata")));
    assert_eq!((batch.examined, batch.stored, batch.failed), (7, 1, 5));
    assert_eq!(
        batch.refusal_codes,
        std::collections::BTreeMap::from([
            ("authority-busy", 2),
            ("storage-unavailable", 1),
            ("other", 2),
        ])
    );
    assert!(!format!("{batch:?}").contains("private"));
}
