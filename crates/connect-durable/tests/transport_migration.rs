//! Meter the one-time v8 upgrade separately from normal restart.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::{Connection, StatementStatus};

fn pages(c: &Connection) -> i64 {
    c.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap()
}

#[tokio::test]
async fn v8_index_upgrade_rolls_back_as_a_unit_and_never_attributes_an_adapter() {
    let path = db("transport-migration");
    let d = open(&path);
    let fx = fixture(&d).await;
    for n in 0..16 {
        d.write(move |tx| {
            for i in 0..64 {
                let id = format!("scope-{n}-{i}");
                let h = accepted(tx.accept_with_source(
                    intent(fx, id.as_bytes()),
                    Some(&OperationSource {
                        conversation_id: "room".into(),
                        session_id: "session".into(),
                        connection_id: Some("old".into()),
                        expected_revision: Some(n),
                        authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
                            private_consultation: None,
                            transport: Some(ReplacementTransport::Native),
                            actor_participant_id: "actor".into(),
                            actor_epoch: 1,
                            initiator_identity: "actor".into(),
                            retained_identity: "peer".into(),
                            source_connection_id: "old".into(),
                            retained_connection_id: "other".into(),
                            candidate_connection_id: None,
                            video: None,
                        })),
                    }),
                )?);
                if i != 0 {
                    tx.finish(h, Outcome::Cancelled(None))?;
                }
            }
            Ok(())
        })
        .await
        .unwrap();
    }
    d.close();
    let raw = Connection::open(&path).unwrap();
    fixture_before_invitations(&raw);
    raw.execute_batch(
        "DROP INDEX durable_operations_open;
        ALTER TABLE durable_operations DROP COLUMN replacement_transport;
        CREATE INDEX durable_operations_open ON durable_operations(op_k) WHERE state<=2 OR state=6;
        DROP INDEX durable_offer_name;
        DELETE FROM durable_schema WHERE version>=9;
        VACUUM;
        BEGIN IMMEDIATE",
    )
    .unwrap();
    let before = pages(&raw);
    let mut steps = 0;
    let mut scan = 0;
    let mut sorts = 0;
    for sql in include_str!("../migrations/009_replacement_transport.sql").split_terminator(';') {
        if sql.trim().is_empty() {
            continue;
        }
        let mut statement = raw.prepare(sql).unwrap();
        statement.execute([]).unwrap();
        steps += statement.get_status(StatementStatus::VmStep);
        scan += statement.get_status(StatementStatus::FullscanStep);
        sorts += statement.get_status(StatementStatus::Sort);
    }
    let after = pages(&raw);
    println!("v8 upgrade DDL only, 1024 operations / 16 open: vm_steps={steps}, fullscan_steps={scan}, sorts={sorts}, page_count {before}->{after}");
    raw.execute_batch("ROLLBACK").unwrap();
    assert!(raw
        .prepare("SELECT replacement_transport FROM durable_operations")
        .is_err());
    let original:i64=raw.query_row("SELECT COUNT(*) FROM durable_operations INDEXED BY durable_operations_open WHERE state<=2 OR state=6",[],|r|r.get(0)).unwrap();
    assert_eq!(original, 16);
    drop(raw);

    for pass in 1..=2 {
        let migrated = open(&path);
        let rows = migrated.read(|r| r.unfinished_operations()).await.unwrap();
        assert_eq!(rows.value.len(), 16);
        assert_eq!(rows.cost.data_statements(), 1);
        assert!(rows.value.iter().all(|row| row
            .source
            .as_ref()
            .unwrap()
            .replacement()
            .unwrap()
            .transport
            .is_none()));
        println!("after v9 open #{pass}, 16 unfinished: {:?}", rows.cost);
        migrated.close();
        assert_eq!(count(&path, "durable_operations"), 1024);
    }
}
