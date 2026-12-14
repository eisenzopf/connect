//! Compare the runtime's normal entry point with the prior derived INSERT
//! on the same installed schema, authority guards, indexes and triggers.
use super::*;
use crate::{append_runtime_journal_in, register_runtime_journal_writer, RuntimeJournalEntry};
use rusqlite::{types::Value, StatementStatus};
use serde_json::json;

struct Event<'a> {
    earlier: JournalRow<'a>,
    runtime: RuntimeJournalEntry,
}

fn event<'a>(f: &'a Fixture, member: &'a (String, u64), position: usize) -> Event<'a> {
    let recipient = &f.ids[0];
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
    let mut statement = c.prepare_cached(sql).unwrap();
    (
        statement.reset_status(StatementStatus::Run),
        statement.reset_status(StatementStatus::VmStep),
    )
}

#[test]
fn complete_runtime_batches_keep_exact_facts_and_use_fewer_vm_steps() {
    let f = Fixture::new();
    let mut c = Connection::open(f.store.path()).unwrap();
    assert!(register_runtime_journal_writer(&c));
    let member:(String,u64)=c.query_row(
        "SELECT participant_id,membership_epoch FROM participants WHERE identity_id=?1 AND conversation_id=?2 AND active=1",
        [&f.ids[0],&f.cid],|r|Ok((r.get(0)?,r.get(1)?))
    ).unwrap();
    let before = crate::now();
    let _unit = f.store.runtime_journal_unit(0).unwrap();
    for n in [1, 2, 8, 128, 256] {
        let (baseline, runtime): (Vec<_>, Vec<_>) = (0..n)
            .map(|i| {
                let item = event(&f, &member, i);
                (item.earlier, item.runtime)
            })
            .unzip();
        let derived = statement(true);
        let bound = bound::statement(n.min(JOURNAL_WRITE_BATCH)).unwrap();
        let _ = costs(&c, &derived);
        let _ = costs(&c, &bound);
        let tx = c.transaction().unwrap();
        assert_eq!(write(&tx, &baseline, true).unwrap(), n);
        let old = costs(&tx, &derived);
        let original = read(&tx, before);
        assert_eq!(original.len(), n);
        tx.rollback().unwrap();
        let tx = c.transaction().unwrap();
        assert_eq!(append_runtime_journal_in(&tx, &runtime).unwrap(), n);
        let new = costs(&tx, &bound);
        eprintln!("runtime journal rows={n} derived={old:?} bound={new:?}");
        assert_eq!(old.0, new.0);
        assert_eq!(new.0 as usize, n.div_ceil(JOURNAL_WRITE_BATCH));
        assert!(new.1 > 0 && new.1 < old.1);
        assert_eq!(read(&tx, before), original);
        assert_eq!(append_runtime_journal_in(&tx, &runtime).unwrap(), 0);
        assert_eq!(read(&tx, before), original);
        tx.rollback().unwrap();
        assert!(read(&c, before).is_empty());
    }
    let future = (member.0.clone(), member.1 + 1);
    let mut batch: Vec<_> = (0..JOURNAL_WRITE_BATCH)
        .map(|i| event(&f, &member, i).runtime)
        .collect();
    batch.push(event(&f, &future, JOURNAL_WRITE_BATCH).runtime);
    let tx = c.transaction().unwrap();
    assert!(
        append_runtime_journal_in(&tx, &batch).is_err(),
        "epoch is still checked by the trigger"
    );
    tx.rollback().unwrap();
    assert!(read(&c, before).is_empty());
}
