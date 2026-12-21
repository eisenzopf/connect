#![allow(clippy::unwrap_used)]
use super::*;
use connect_protocol::{
    record_retention::{Lifetime, Policy},
    Limits,
};
use serde_json::json;
struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    room: crate::records::fixture::Room,
    scope: RecordScope,
    uuid: String,
    handle: RecordHandle,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        Self::from_store(dir, store)
    }
    fn from_store(dir: tempfile::TempDir, store: Store) -> Self {
        let room = crate::records::fixture::Room::new(&store);
        room.publish(&store, false);
        let scope = room.scope.clone();
        let uuid = uuid::Uuid::new_v4().to_string();
        let bytes=RecordBytes{uuid:uuid.clone(),body:serde_json::to_vec(&json!({"uuid":uuid,"subject":"original"})).unwrap(),manifest:serde_json::to_vec(&json!({"sources":[{"id":"document","target":{"kind":"document"},"state":"available","metadata_retention":{"kind":"until","until":"1970-01-01T00:03:20Z"},"content_retention":{"kind":"until-deleted"}}]})).unwrap()};
        let handle = store.put_record(&scope, bytes).unwrap();
        Self {
            _dir: dir,
            store,
            room,
            scope,
            uuid,
            handle,
        }
    }
    fn end_session(&self) {
        self.room.publish(&self.store, true);
    }
    fn prepare(&self) -> String {
        self.store
            .prepare_record_retention(&self.uuid, 200, |_, _, _, _| Ok(Some(Decision::Delete)))
            .unwrap()
            .unwrap()
    }
    fn state(&self, op: &str) -> String {
        let c = self.store.connection().unwrap();
        assert_eq!(
            objects::selected(&c, op).unwrap().as_ref(),
            Some(&self.uuid)
        );
        if objects::job(&c, &self.uuid)
            .unwrap()
            .is_some_and(|job| job.operation == op)
        {
            "pending".into()
        } else if mutations::journal::issued(&c, &self.uuid, op).unwrap() {
            "applied".into()
        } else {
            "superseded".into()
        }
    }
}
#[test]
fn terminal_policy_freezes_before_materialization_and_survives_configuration_change() {
    let f = Fixture::new();
    let policy = Policy {
        name: "short-metadata".into(),
        metadata: Lifetime::After { seconds: 60 },
        transcript: Lifetime::After { seconds: 120 },
        ..Default::default()
    };
    f.store.configure_record_retention(&policy).unwrap();
    f.end_session();
    f.store
        .configure_record_retention(&Policy::default())
        .unwrap();
    let uuid = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let original = super::super::outcomes::intent(&f.store.connection().unwrap(), &uuid)
        .unwrap()
        .unwrap();
    assert_eq!(original.retention, policy);
    // The Service replays the terminal roster and frozen policy together.
    // This Store fixture supplies that boundary without a second intent write.
    let path = f.store.path().to_owned();
    let count = |store: &Store| {
        store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM session_record_retention WHERE uuid=?1",
                [&uuid],
                |r| r.get::<_, u64>(0),
            )
            .unwrap()
    };
    assert_eq!(count(&f.store), 0);
    drop(f.store);
    let reopened = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    assert_eq!(count(&reopened), 0);
    assert_eq!(
        reopened.runtime_record_retention().unwrap(),
        Policy::default()
    );
    assert!(reopened.pending_record_intents(1).unwrap().is_empty());
    f.room
        .publish_with_retention(&reopened, true, Some(policy.clone()));
    assert_eq!(
        reopened.pending_record_intents(2).unwrap(),
        vec![uuid.clone()]
    );
    f.room
        .publish_with_retention(&reopened, true, Some(policy.clone()));
    assert_eq!(
        reopened.pending_record_intents(2).unwrap(),
        vec![uuid.clone()]
    );
    assert_eq!(count(&reopened), 0);
    let restored = super::super::outcomes::intent(&reopened.connection().unwrap(), &uuid)
        .unwrap()
        .unwrap();
    assert_eq!(restored.retention, policy);
    assert_eq!(restored.snapshot, original.snapshot);
    assert_eq!(restored.uuid, original.uuid);
    let mut invalid = policy;
    invalid.metadata = Lifetime::After { seconds: 0 };
    assert!(reopened.configure_record_retention(&invalid).is_err());
}
#[test]
fn ephemeral_record_retention_caps_default_and_configured_terminal_policy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ephemeral-state");
    let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
    let store = Store::initialize_ephemeral(&path, Limits::default(), &owner).unwrap();
    let configured: String = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT policy_json FROM record_retention_settings WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let default: Policy = serde_json::from_str(&configured).unwrap();
    for lifetime in [
        default.metadata,
        default.transcript,
        default.recorded_media,
        default.provider_reference,
    ] {
        assert_eq!(lifetime, Lifetime::After { seconds: 3600 });
    }

    let f = Fixture::from_store(dir, store);
    f.store
        .configure_record_retention(&Policy {
            name: "mixed-lifetimes".into(),
            metadata: Lifetime::After { seconds: 60 },
            transcript: Lifetime::After { seconds: 7200 },
            ..Default::default()
        })
        .unwrap();
    f.end_session();
    f.store
        .configure_record_retention(&Policy::default())
        .unwrap();
    let uuid = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let original = super::super::outcomes::intent(&f.store.connection().unwrap(), &uuid)
        .unwrap()
        .unwrap()
        .retention;
    assert_eq!(original.metadata, Lifetime::After { seconds: 60 });
    for lifetime in [
        original.transcript,
        original.recorded_media,
        original.provider_reference,
    ] {
        assert_eq!(lifetime, Lifetime::After { seconds: 3600 });
    }
}

#[test]
fn original_decision_cutoff_and_id_recover_after_restart_without_reselection_or_duplicate_journal()
{
    let f = Fixture::new();
    assert!(f.store.pending_record_retention(1, 199).unwrap().is_empty());
    assert_eq!(
        f.store.pending_record_retention(1, 200).unwrap(),
        vec![f.uuid.clone()]
    );
    let op = f.prepare();
    let Fixture {
        _dir,
        store,
        room,
        scope,
        uuid,
        handle,
    } = f;
    let reopened = store.reopened_for_test();
    room.publish(&reopened, false);
    assert_eq!(
        reopened
            .prepare_record_retention(&uuid, 900, |_, _, _, _| panic!(
                "must not select at later cutoff"
            ))
            .unwrap(),
        Some(op.clone())
    );
    let saved = objects::job(&reopened.connection().unwrap(), &uuid)
        .unwrap()
        .unwrap();
    assert_eq!(saved.operation, op);
    assert_eq!(saved.cutoff, 200);
    assert!(reopened
        .apply_record_retention(&op, |_, expected, id, decision| {
            assert_eq!(expected, &handle);
            assert_eq!(id, op);
            assert!(matches!(decision, Decision::Delete));
            Ok(None)
        })
        .unwrap());
    let unavailable = || {
        let c = reopened.connection().unwrap();
        let entries = connect_durable::session_journal::application_recovery(&c, 0).unwrap();
        let rows = entries
            .iter()
            .filter(|entry| {
                entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_RECORD
            })
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1);
        rows[0].fact.deliveries.len()
    };
    assert_eq!(unavailable(), 2);
    assert!(!reopened
        .apply_record_retention(&op, |_, _, _, _| panic!())
        .unwrap());
    assert!(reopened
        .pending_record_retention(32, 1000)
        .unwrap()
        .is_empty());
    assert!(reopened
        .read_record(&scope, Some(&uuid), None, None)
        .unwrap()
        .is_none());
    assert_eq!(unavailable(), 2);
}

#[test]
fn expiry_retains_live_conversation_reads_and_excludes_only_the_selected_record() {
    let f = Fixture::new();
    let op = f.prepare();
    let conversation =
        AuthorityScope::conversation(&f.scope.conversation_id, AuthorityMode::Read).unwrap();
    let exact_record = AuthorityScope::record(&f.uuid, AuthorityMode::Read).unwrap();
    let disjoint_record =
        AuthorityScope::record(&uuid::Uuid::new_v4().to_string(), AuthorityMode::Write).unwrap();
    let _admitted = f
        .store
        .try_acquire_authority(&[conversation.clone()])
        .unwrap();
    let _disjoint = f.store.try_acquire_authority(&[disjoint_record]).unwrap();
    assert!(f
        .store
        .apply_record_retention(&op, |_, expected, _, decision| {
            assert_eq!(expected, &f.handle);
            assert!(matches!(decision, Decision::Delete));
            assert!(f.store.try_acquire_authority(&[conversation]).is_ok());
            assert!(matches!(
                f.store.try_acquire_authority(&[exact_record]),
                Err(error) if error.code == "authority-busy"
            ));
            Ok(None)
        })
        .unwrap());
    assert_eq!(f.state(&op), "applied");
    assert!(f
        .store
        .read_record(&f.scope, Some(&f.uuid), None, None)
        .unwrap()
        .is_none());
}

#[test]
fn quota_failure_rolls_back_expiry_and_receipt_but_retains_original_decision_for_retry() {
    let mut f = Fixture::new();
    let op = f.prepare();
    let limit = f.store.limits.journal_events;
    f.store.limits.journal_events =
        crate::session_control::ending::budget::durable_usage(&f.store).0;
    f.store = f.store.reopened_for_test();
    f.room.publish(&f.store, false);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert!(
        matches!(f.store.apply_record_retention(&op,|_,_,_,_|Ok(None)),Err(e) if e.code=="capacity-exceeded")
    );
    assert_eq!(f.state(&op), "pending");
    assert_eq!(before, Store::inspect_snapshot(f.store.path()).unwrap());
    f.store.limits.journal_events = limit;
    f.store = f.store.reopened_for_test();
    f.room.publish(&f.store, false);
    assert!(f
        .store
        .apply_record_retention(&op, |_, _, _, _| Ok(None))
        .unwrap());
    assert_eq!(f.state(&op), "applied");
}
#[test]
fn concurrent_new_revision_supersedes_frozen_decision_without_overwriting_new_bytes() {
    let f = Fixture::new();
    let op = f.prepare();
    f.store
        .mutate_record(
            &f.scope,
            "competing",
            RecordMutationKind::Redact,
            "competitor-v1",
            &f.handle,
            |b| {
                let mut next = b.clone();
                next.body = serde_json::to_vec(&json!({"uuid":f.uuid,"subject":"new"})).unwrap();
                Ok(Some(next))
            },
        )
        .unwrap()
        .unwrap();
    assert!(!f
        .store
        .apply_record_retention(&op, |_, _, _, _| panic!("stale decision must not run"))
        .unwrap());
    assert_eq!(f.state(&op), "superseded");
    let read = f
        .store
        .read_record(&f.scope, Some(&f.uuid), None, None)
        .unwrap()
        .unwrap();
    assert_eq!(read.handle.revision, 2);
    drop(read);
    let next = f.prepare();
    assert_ne!(next, op);
    assert!(f
        .store
        .apply_record_retention(&next, |_, _, _, _| Ok(None))
        .unwrap());
}
