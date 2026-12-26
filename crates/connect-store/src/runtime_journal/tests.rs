#![allow(clippy::unwrap_used)]
use super::*;
use crate::{Scope, Store};
use connect_protocol::events::{EventQuery, SnapshotQuery};
use connect_protocol::{Limits, Operation, Outcome};
use rusqlite::params;
mod holds;

fn fixture() -> (tempfile::TempDir, Store, String, String, String) {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
            .unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let peer = store.create_identity("peer").unwrap().id;
    let key = store
        .issue(&owner, Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let Outcome::Conversation(conversation) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "create".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![peer]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    (dir, store, owner, key, conversation.id)
}

fn entry(id: &str, owner: &str, cid: &str) -> RuntimeJournalEntry {
    RuntimeJournalEntry {
        id: id.into(),
        recipient: owner.into(),
        conversation_id: cid.into(),
        kind: "operation_updated".into(),
        data_json: serde_json::json!({
            "operation_id": "replace-1",
            "command_type": "connection.replace",
            "replacement_subjects": ["id-initiator", "id-retained"],
            "record_id": "7",
            "state": "completed",
        })
        .to_string(),
        resource_revision: 3,
        membership: None,
        connection_source: None,
    }
}

/// The cursor a client holds before the entries are written: the first
/// read without one answers a snapshot, never events.
fn cursor(store: &Store, key: &str, cid: &str) -> String {
    store
        .conversation_snapshot(
            key,
            cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .cursor
}

fn operation_events(store: &Store, key: &str, cid: &str, after: &str) -> Vec<serde_json::Value> {
    store
        .conversation_events(
            key,
            cid,
            EventQuery {
                after: Some(after.to_owned()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap()
        .events
        .iter()
        .filter(|e| e.kind == "operation_updated")
        .map(|e| serde_json::to_value(e).unwrap())
        .collect()
}

#[test]
fn a_runtime_finish_entry_is_appended_once_and_delivered() {
    let (_dir, store, owner, key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let before = cursor(&store, &key, &cid);
    let entries = [entry("rt-7-1-0", &owner, &cid)];
    assert_eq!(store.append_runtime_journal(&entries).unwrap(), 1);
    // A retried finish names the same entry: nothing is written again.
    assert_eq!(store.append_runtime_journal(&entries).unwrap(), 0);
    let events = operation_events(&store, &key, &cid, &before);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["event_id"], "rt-7-1-0");
    assert_eq!(events[0]["operation_id"], "replace-1");
    assert_eq!(events[0]["conversation_id"], cid);
    assert_eq!(events[0]["revision"], 3);
    assert_eq!(
        events[0]["data"],
        serde_json::json!({
            "kind": "operation",
            "data": {"operation_id": "replace-1", "record_id": "7", "state": "completed"}
        })
    );
}

/// Replace ruling 3: an entry is read only by its append-time audience.
#[test]
fn an_operation_event_rechecks_the_action_and_both_recipient_ceilings() {
    let (_dir, store, owner, _key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let both = ["id-initiator", "id-retained"];
    // A cursor is bound to the ceiling of the credential that obtained it.
    let reader = |grant: bool, ids: &[&str]| {
        let mut scope = Scope::collaboration(ids.iter().map(|id| id.to_string()).collect());
        if grant {
            scope.operations.push("connection.replace".into());
        }
        let issued = store.issue(&owner, scope, crate::now() + 3600).unwrap();
        let before = cursor(&store, &issued.id, &cid);
        (issued.id, before)
    };
    let refused = [
        reader(false, &both),
        reader(true, &both[1..]),
        reader(true, &both[..1]),
    ];
    let (allowed, before) = reader(true, &both);
    store
        .append_runtime_journal(&[entry("rt-authority", &owner, &cid)])
        .unwrap();
    for (key, before) in &refused {
        assert!(operation_events(&store, key, &cid, before).is_empty());
    }
    let allowed = operation_events(&store, &allowed, &cid, &before);
    assert_eq!(allowed.len(), 1);
    assert_eq!(allowed[0]["event_id"], "rt-authority");
    for internal in ["replacement_subjects", "id-initiator", "id-retained"] {
        assert!(!allowed[0].to_string().contains(internal));
    }
}

#[test]
fn a_wildcard_grant_does_not_restore_missing_original_subjects() {
    let (_dir, store, owner, key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let before = cursor(&store, &key, &cid);
    let mut missing = entry("rt-unscoped", &owner, &cid);
    let mut body: serde_json::Value = serde_json::from_str(&missing.data_json).unwrap();
    body.as_object_mut().unwrap().remove("replacement_subjects");
    missing.data_json = body.to_string();
    store
        .append_runtime_journal(&[missing, entry("rt-current", &owner, &cid)])
        .unwrap();
    let found = operation_events(&store, &key, &cid, &before);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["event_id"], "rt-current");
}

/// A conversation member who is not the recipient never sees it.
#[test]
fn a_non_recipient_member_cannot_read_a_runtime_entry() {
    let (_dir, store, owner, key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let peer = store
        .conversation_snapshot(
            &key,
            &cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .map(|_| ())
        .and_then(|()| {
            let c = store.connection()?;
            let peer: String = c
                .query_row(
                    "SELECT identity_id FROM participants WHERE conversation_id=?1 AND identity_id!=?2 AND active=1",
                    params![cid, owner],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            Ok(peer)
        })
        .unwrap();
    let peer_key = store
        .issue(&peer, Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let before = cursor(&store, &peer_key, &cid);
    let owner_before = cursor(&store, &key, &cid);
    store
        .append_runtime_journal(&[entry("rt-np-0", &owner, &cid)])
        .unwrap();
    assert!(operation_events(&store, &peer_key, &cid, &before).is_empty());
    assert_eq!(operation_events(&store, &key, &cid, &owner_before).len(), 1);
}

/// Remove a member and add the same identity again, at its next epoch.
fn rejoin(store: &Store, key: &str, cid: &str, member: &connect_protocol::membership::MemberView) {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    for (id, change) in [
        (
            "rejoin-remove",
            MembershipAction::Remove {
                participant_id: member.participant_id.clone(),
                reason: None,
            },
        ),
        (
            "rejoin-add",
            MembershipAction::Add {
                identity_id: member.identity_id.clone(),
                kind: member.kind.clone(),
                role: "participant".into(),
            },
        ),
    ] {
        let expected_revision = store.membership_snapshot(key, cid).unwrap().revision;
        store
            .execute(
                key,
                &Operation::Membership {
                    request: MembershipRequest {
                        operation_id: id.into(),
                        conversation_id: cid.into(),
                        expected_revision,
                        change,
                    },
                },
            )
            .unwrap();
    }
}

/// Replace ruling 3: a revoked recipient credential reads nothing, and a
/// recipient whose membership changed since the append (removed and
/// re-added: a new membership epoch) does not see the old entry.
#[test]
fn a_revoked_or_rejoined_recipient_cannot_read_a_runtime_entry() {
    let (_dir, store, administrator, administrator_key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let original = store
        .membership_snapshot(&administrator_key, &cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id != administrator)
        .unwrap();
    let owner = original.identity_id.clone();
    let key = store
        .issue(&owner, Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let second = store
        .issue(&owner, Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let before = cursor(&store, &second, &cid);
    store
        .append_runtime_journal(&[entry("rt-rv-0", &owner, &cid)])
        .unwrap();
    assert_eq!(operation_events(&store, &second, &cid, &before).len(), 1);
    let actor = store.revalidate(&key).unwrap();
    store.revoke(&actor, &second).unwrap();
    let read = store.conversation_events(
        &second,
        &cid,
        EventQuery {
            after: Some(before.clone()),
            limit: Some(100),
            ..Default::default()
        },
    );
    assert_eq!(read.unwrap_err().code, Error::unauthorized().code);
    // The recipient's membership epoch moves on (a removal and re-add).
    rejoin(&store, &administrator_key, &cid, &original);
    let seen = store
        .conversation_events(
            &key,
            &cid,
            EventQuery {
                after: Some(before),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(seen.code, "forbidden", "old membership cursor refused");
    let next = cursor(&store, &key, &cid);
    // A delayed finish carries the old frozen address even when this
    // identity has since returned under a different membership epoch.
    let mut delayed = entry("rt-rv-old", &owner, &cid);
    delayed.membership = Some((original.participant_id, original.membership_epoch));
    let rows = [delayed];
    assert_eq!(store.append_runtime_journal(&rows).unwrap(), 1);
    assert_eq!(store.append_runtime_journal(&rows).unwrap(), 0);
    assert!(operation_events(&store, &key, &cid, &next).is_empty());
    store
        .append_runtime_journal(&[entry("rt-rv-1", &owner, &cid)])
        .unwrap();
    let events = operation_events(&store, &key, &cid, &next);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["event_id"], "rt-rv-1");
}

#[test]
fn a_runtime_entry_must_be_an_operation_entry_that_names_its_operation() {
    let (_dir, store, owner, key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let before = cursor(&store, &key, &cid);
    let mut wrong_kind = entry("rt-a", &owner, &cid);
    wrong_kind.kind = "message_created".into();
    let mut unnamed = entry("rt-b", &owner, &cid);
    unnamed.data_json = "{}".into();
    for bad in [wrong_kind, unnamed] {
        let error = store.append_runtime_journal(&[bad]).unwrap_err();
        assert_eq!(error.code, "invalid-request");
    }
    assert!(operation_events(&store, &key, &cid, &before).is_empty());
}

/// A connection that is not a Store handle (as connect-durable's write
/// connection is), prepared by the writer's own set-up.
fn foreign(store: &Store) -> rusqlite::Connection {
    let c = rusqlite::Connection::open(store.path()).unwrap();
    c.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert!(register_runtime_journal_writer(&c));
    crate::membership::journal::register(
        &c,
        &std::sync::Arc::downgrade(&store.require_runtime_owner().unwrap()),
    )
    .unwrap();
    c
}

/// Validator 02 finding 1: the entries are appended inside another
/// writer's transaction (the finish's), commit with it, and roll back
/// with it. The Store's facts see the change through the unit.
#[test]
fn a_runtime_entry_commits_or_rolls_back_with_the_foreign_transaction() {
    let (_dir, store, owner, key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let before = cursor(&store, &key, &cid);
    // The other writer is the ordered journal worker, on its own connection.
    let writer = store
        .require_runtime_owner()
        .unwrap()
        .session_writer
        .get()
        .unwrap()
        .durable
        .upgrade()
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let finish = |commit: bool| {
        let _unit = store.runtime_journal_unit().unwrap();
        let rows = [entry("rt-f-0", &owner, &cid)];
        runtime.block_on(writer.write(move |tx| {
            tx.append_transition_journal(&rows)?;
            if commit {
                Ok(())
            } else {
                Err(connect_durable::Error::Invalid("fixture rollback"))
            }
        }))
    };
    assert!(finish(false).is_err());
    assert!(operation_events(&store, &key, &cid, &before).is_empty());
    finish(true).unwrap();
    assert_eq!(operation_events(&store, &key, &cid, &before).len(), 1);
}

/// The guard registered on the foreign connection admits only the
/// journal append. Adversarial review W3: each refusal is the guard's own
/// (its message), on tables whose triggers call nothing but the guard,
/// so a guard that admitted every write would fail here. Counter: the
/// append itself goes through the same connection.
#[test]
fn the_foreign_guard_admits_only_the_journal_append() {
    const GUARD: &str = "Only the runtime journal append writes through this connection";
    let (_dir, store, owner, _key, cid) = fixture();
    let mut c = foreign(&store);
    let _unit = store.runtime_journal_unit().unwrap();
    let tx = c.transaction().unwrap();
    for table in [
        "installation",
        "journal_retention",
        "record_retention_settings",
    ] {
        let present: i64 = tx
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert!(present > 0, "{table} has a row to refuse");
        let refused = tx
            .execute(&format!("DELETE FROM {table}"), [])
            .expect_err(table)
            .to_string();
        assert!(refused.contains(GUARD), "{table}: {refused}");
        let after: i64 = tx
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(after, present, "{table} unchanged");
    }
    assert!(tx
        .execute(
            "INSERT INTO journal(id,recipient,conversation_id,kind,observed_at,resource_revision) VALUES('rt-raw',?1,?2,'operation_updated',1,1)",
            params![owner, cid],
        )
        .is_err(), "a raw journal insert is refused");
    assert_eq!(
        append_runtime_journal_in(&tx, &[entry("rt-g-0", &owner, &cid)]).unwrap(),
        1
    );
    tx.rollback().unwrap();
}

/// Coordinator ruling 2: the foreign connection enforces the Store's
/// foreign keys, so an entry for a missing conversation is refused.
#[test]
fn a_foreign_append_to_a_missing_conversation_is_refused() {
    let (_dir, store, owner, _key, _cid) = fixture();
    let c = foreign(&store);
    let on: i64 = c
        .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
        .unwrap();
    assert_eq!(on, 1);
    let refused = append_runtime_journal_in(&c, &[entry("rt-m-0", &owner, "cnv_missing")]);
    assert!(refused.is_err(), "{refused:?}");
    // And for a recipient that is no identity.
    let (_d2, store2, _o, _k, cid2) = fixture();
    let c2 = foreign(&store2);
    assert!(append_runtime_journal_in(&c2, &[entry("rt-m-1", "idn_missing", &cid2)]).is_err());
}

/// No foreign key or trigger states these parents any more: the writer does,
/// against the owner's directory. One unknown name refuses the whole batch.
#[test]
fn a_store_append_refuses_an_unknown_room_or_recipient_and_keeps_nothing() {
    let (_dir, store, owner, key, cid) = fixture();
    let _host = store.task_media_host_observed_for_test();
    let before = cursor(&store, &key, &cid);
    for (room, recipient) in [("cnv_missing", owner.as_str()), (&cid, "idn_missing")] {
        let batch = [
            entry("rt-p-0", &owner, &cid),
            entry("rt-p-1", recipient, room),
        ];
        assert!(
            store.append_runtime_journal(&batch).is_err(),
            "{recipient} in {room}"
        );
        assert!(operation_events(&store, &key, &cid, &before).is_empty());
    }
    let known = [entry("rt-p-0", &owner, &cid)];
    assert_eq!(store.append_runtime_journal(&known).unwrap(), 1);
    assert_eq!(operation_events(&store, &key, &cid, &before).len(), 1);
}

/// Coordinator ruling 1: the conversation's integer key is its rowid,
/// and names the conversation back.
#[test]
fn a_conversation_key_names_the_conversation() {
    let (_dir, store, _owner, _key, cid) = fixture();
    let key = store.conversation_key(&cid).unwrap().unwrap();
    let c = foreign(&store);
    assert_eq!(
        conversation_id_in(&c, key).unwrap().as_deref(),
        Some(cid.as_str())
    );
    assert_eq!(store.conversation_key("cnv_missing").unwrap(), None);
    assert_eq!(conversation_id_in(&c, key + 1000).unwrap(), None);
}

#[test]
fn a_journal_address_survives_vacuum_and_is_never_reassigned() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("compact.sqlite");
    let c = Connection::open(&path).unwrap();
    // Isolate the actual conversation table definition so the fixture
    // can delete rows above and below a live reference.
    c.execute_batch(include_str!("../../migrations/002_conversations.sql"))
        .unwrap();
    c.execute_batch("INSERT INTO conversations(id) VALUES('before'),('keep'),('after');")
        .unwrap();
    let keep = conversation_key_in(&c, "keep").unwrap().unwrap();
    let deleted = conversation_key_in(&c, "after").unwrap().unwrap();
    c.execute_batch("DELETE FROM conversations WHERE id IN ('before','after'); VACUUM;")
        .unwrap();
    drop(c);
    let c = Connection::open(&path).unwrap();
    c.execute_batch("INSERT INTO conversations(id) VALUES('next'),('last');")
        .unwrap();
    assert_eq!(
        conversation_id_in(&c, keep).unwrap().as_deref(),
        Some("keep")
    );
    assert_eq!(
        conversation_id_in(&c, deleted).unwrap(),
        None,
        "a stale operation cannot be delivered to another conversation"
    );
    assert!(conversation_key_in(&c, "next").unwrap().unwrap() > deleted);
}
