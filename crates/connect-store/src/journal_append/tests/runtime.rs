//! Compare the runtime's normal entry point with the prior derived INSERT
//! on the same installed schema, authority guards, indexes and triggers.
use super::*;
use crate::{append_runtime_journal_in, register_runtime_journal_writer, RuntimeJournalEntry};
use rusqlite::{types::Value, StatementStatus};
use serde_json::json;

thread_local! {
    static INSERTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
fn count_inserts(sql: &str) {
    if sql.trim_start().starts_with("INSERT INTO journal(") {
        INSERTS.set(INSERTS.get() + 1);
    }
}

fn large_room() -> (Fixture, Vec<(String, u64)>) {
    use connect_protocol::membership::{MembershipAction, MembershipOutcome, MembershipRequest};
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize_owned_for_test(
        &dir.path().join("members.sqlite3"),
        Limits {
            participants: 256,
            journal_events: 100_000,
            ..Default::default()
        },
    )
    .unwrap();
    let ids: Vec<_> = (0..256)
        .map(|i| {
            store
                .create_identity(&format!("participant{i}"))
                .unwrap()
                .id
        })
        .collect();
    let key = store
        .issue(&ids[0], Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let Outcome::Conversation(conversation) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(
                    ids[..128].to_vec(),
                ),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let cid = conversation.id;
    // The public snapshot is capped at 128. Keep each subsequent
    // membership result and its revision for the next mutation.
    let mut roster = store.membership_snapshot(&key, &cid).unwrap();
    assert_eq!(roster.participants.len(), 128);
    for (i, id) in ids[128..].iter().enumerate() {
        let MembershipOutcome::Participant {
            participant,
            revision,
            ..
        } = store
            .execute_membership(
                &key,
                MembershipRequest {
                    operation_id: format!("add-{i}"),
                    conversation_id: cid.clone(),
                    expected_revision: roster.revision,
                    change: MembershipAction::Add {
                        identity_id: id.clone(),
                        kind: connect_protocol::provisioning::IdentityKind::Human,
                        role: "participant".into(),
                    },
                },
            )
            .unwrap()
        else {
            panic!("expected membership")
        };
        assert_eq!(participant.identity_id, *id);
        assert!(participant.active);
        roster.revision = revision;
        roster.participants.push(participant);
    }
    assert_eq!(roster.participants.len(), 256);
    let members = ids
        .iter()
        .map(|id| {
            let member = roster
                .participants
                .iter()
                .find(|p| p.identity_id == *id)
                .unwrap();
            (member.participant_id.clone(), member.membership_epoch)
        })
        .collect();
    (
        Fixture {
            _dir: dir,
            store,
            ids,
            cid,
        },
        members,
    )
}

struct Event<'a> {
    earlier: JournalRow<'a>,
    runtime: RuntimeJournalEntry,
}

fn event<'a>(f: &'a Fixture, member: &'a (String, u64), position: usize) -> Event<'a> {
    let recipient = &f.ids[position.saturating_sub(1)];
    let id = format!("bound-{position}");
    let revision = 3;
    let (kind, mut data, source) = if position == 0 {
        (
            "operation_updated",
            json!({
                "operation_id":"cancel-\\-é", "command_type":"connection.end","state":"cancelled",
                "record_id":"parent","session_id":"session","connection_id":"voice"
            }),
            None,
        )
    } else {
        (
            "connection_retired",
            json!({
                "source_kind":"session","session_id":"session","source_id":"session",
                "connection":{"connection_id":"voice","revision":revision,"state":"retired"}
            }),
            Some(json!({"kind":"connect-native-runtime","correlation_id":"voice"}).to_string()),
        )
    };
    let mut runtime = RuntimeJournalEntry::operation(
        id.clone(),
        recipient.clone(),
        f.cid.clone(),
        kind.into(),
        data.to_string(),
        revision,
        Some(member.clone()),
    );
    if let Some(provenance) = &source {
        runtime = runtime.connection(provenance.clone());
    } else {
        data[crate::runtime_journal::MARKER] = json!(true);
    }
    Event {
        runtime,
        earlier: JournalRow {
            recipient_participant_id: Some(&member.0),
            recipient_epoch: Some(member.1),
            resource_revision: Some(revision),
            data_json: Some(data.to_string()),
            source_json: source,
            ..JournalRow::new(id, recipient, &f.cid, kind)
        },
    }
}

fn read(c: &Connection, before: i64) -> Vec<Vec<Value>> {
    let mut stmt=c.prepare(
        "SELECT sequence,id,recipient,conversation_id,kind,message_id,session_json,artifact_json,
         call_json,data_json,source_json,operation_record_id,resource_revision,
         recipient_participant_id,recipient_epoch,observed_at BETWEEN ?1 AND ?2
         FROM journal WHERE id LIKE 'bound-%' ORDER BY sequence"
    ).unwrap();
    let n = stmt.column_count();
    let rows = stmt
        .query_map([before, crate::now()], |r| {
            (0..n)
                .map(|i| r.get(i))
                .collect::<rusqlite::Result<Vec<Value>>>()
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(rows.iter().all(|r| r.last() == Some(&Value::Integer(1))));
    rows
}

fn costs(c: &Connection, sql: &str) -> (i32, i32) {
    let statement = c.prepare_cached(sql).unwrap();
    (
        statement.reset_status(StatementStatus::Run),
        statement.reset_status(StatementStatus::VmStep),
    )
}

#[test]
fn complete_runtime_batches_keep_exact_facts_and_use_fewer_vm_steps() {
    let (f, members) = large_room();
    let mut c = Connection::open(f.store.path()).unwrap();
    assert!(register_runtime_journal_writer(&c));
    crate::membership::journal::register(
        &c,
        &std::sync::Arc::downgrade(&f.store.require_runtime_owner().unwrap()),
    )
    .unwrap();
    c.trace(Some(count_inserts));
    let address = |i: usize| &members[i.saturating_sub(1)];
    let before = crate::now();
    let _unit = f.store.runtime_journal_unit().unwrap();
    for n in [1, 2, 8, 128, 129, 256, 257] {
        let (baseline, runtime): (Vec<_>, Vec<_>) = (0..n)
            .map(|i| {
                let item = event(&f, address(i), i);
                (item.earlier, item.runtime)
            })
            .unzip();
        let derived = statement(true);
        let bound = bound::statement(n).unwrap();
        let sampled = |c: &Connection| costs(c, &bound);
        let _ = costs(&c, &derived);
        let _ = sampled(&c);
        let tx = c.transaction().unwrap();
        INSERTS.set(0);
        assert_eq!(write(&tx, &baseline, true).unwrap(), n);
        assert_eq!(INSERTS.get(), 1);
        let old = costs(&tx, &derived);
        let original = read(&tx, before);
        assert_eq!(original.len(), n);
        tx.rollback().unwrap();
        let tx = c.transaction().unwrap();
        INSERTS.set(0);
        assert_eq!(append_runtime_journal_in(&tx, &runtime).unwrap(), n);
        let new = sampled(&tx);
        eprintln!(
            "runtime journal rows={n} inserts={} derived={old:?} bound={new:?}",
            INSERTS.get()
        );
        // SQLITE_STMTSTATUS_RUN also includes trigger programs. Measure
        // top-level INSERTs by trace and check the full run count separately.
        assert_eq!(old.0, new.0);
        assert_eq!(INSERTS.get(), 1);
        assert!(new.1 > 0 && new.1 < old.1);
        assert_eq!(read(&tx, before), original);
        INSERTS.set(0);
        assert_eq!(append_runtime_journal_in(&tx, &runtime).unwrap(), 0);
        assert_eq!(INSERTS.get(), 1);
        assert_eq!(read(&tx, before), original);
        tx.rollback().unwrap();
        assert!(read(&c, before).is_empty());
    }
    // Exercise the packed path with complete rows and the JSON-derived
    // path with an unresolved operation address, including exact replay.
    for complete in [true, false] {
        let batch: Vec<_> = (0..4096).map(|i| {
            RuntimeJournalEntry::operation(
                format!("bound-packed-{i}"),
                f.ids[0].clone(),
                f.cid.clone(),
                "operation_updated".into(),
                json!({"operation_id":format!("op-\\-é-{i}"),"record_id":format!("record-{i}"),"state":"completed"}).to_string(),
                3,
                (complete || i != 0).then(|| address(0).clone()),
            )
        }).collect();
        let tx = c.transaction().unwrap();
        for count in [batch.len(), 0] {
            INSERTS.set(0);
            assert_eq!(append_runtime_journal_in(&tx, &batch).unwrap(), count);
            assert_eq!(INSERTS.get(), 1);
            let received = read(&tx, before);
            assert_eq!(received.len(), batch.len());
            for (i, row) in received.iter().enumerate() {
                assert_eq!(row[1], Value::Text(format!("bound-packed-{i}")));
                let Value::Text(data) = &row[9] else {
                    panic!("missing data")
                };
                let data: serde_json::Value = serde_json::from_str(data).unwrap();
                assert_eq!(data["operation_id"], format!("op-\\-é-{i}"));
            }
        }
        tx.rollback().unwrap();
        assert!(read(&c, before).is_empty());
        let mut corrupt = batch;
        let member = address(0);
        corrupt.push(event(&f, &(member.0.clone(), member.1 + 1), 0).runtime);
        let tx = c.transaction().unwrap();
        assert!(append_runtime_journal_in(&tx, &corrupt).is_err());
        assert!(read(&tx, before).is_empty());
        tx.rollback().unwrap();
    }
    let member = address(JOURNAL_WRITE_BATCH);
    let future = (member.0.clone(), member.1 + 1);
    let mut batch: Vec<_> = (0..JOURNAL_WRITE_BATCH)
        .map(|i| event(&f, address(i), i).runtime)
        .collect();
    batch.push(event(&f, &future, JOURNAL_WRITE_BATCH).runtime);
    let tx = c.transaction().unwrap();
    assert!(
        append_runtime_journal_in(&tx, &batch).is_err(),
        "epoch is still checked by the trigger"
    );
    assert!(read(&tx, before).is_empty(), "failed INSERT left a prefix");
    tx.rollback().unwrap();
    assert!(read(&c, before).is_empty());
}
