//! The cold reader uses the durable outcome once. Active Sessions perform no
//! history walk and the index never contains an open or unsuccessful attempt.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::Connection;

async fn publish(d: &Durable, fx: Fixture, key: i64, sid: &str, rev: u64, success: bool) {
    let sid = sid.to_owned();
    let id = format!("{sid}-{rev}-{key}-{success}");
    d.write(move |tx| {
        let mut intent = intent(fx, id.as_bytes());
        intent.journal = Some(key);
        let handle = accepted(tx.accept_with_source(
            intent,
            Some(&OperationSource {
                conversation_id: format!("conversation-{key}"),
                session_id: sid,
                connection_id: Some("old".into()),
                expected_revision: Some(rev),
                authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
                    private_consultation: None,
                    transport: Some(ReplacementTransport::Native),
                    actor_participant_id: "author".into(),
                    actor_epoch: 1,
                    initiator_identity: "owner".into(),
                    retained_identity: "peer".into(),
                    source_connection_id: "old".into(),
                    retained_connection_id: "other".into(),
                    candidate_connection_id: Some("new".into()),
                    video: None,
                })),
            }),
        )?);
        tx.finish(
            handle,
            if success {
                Outcome::Succeeded(Some(&[23]))
            } else {
                Outcome::Cancelled(None)
            },
        )
    })
    .await
    .expect("publish");
}

fn read(
    c: &Connection,
    tenant: TenantKey,
    key: i64,
    session: &str,
    max: usize,
) -> Result<Vec<u64>> {
    let mut revisions = Vec::new();
    operations::visit_published_replacements_in(c, tenant, key, session, max, |record| {
        assert_eq!(record.outcome.as_deref(), Some(&[23][..]));
        let source = record.source.as_ref().expect("source");
        assert_eq!(source.session_id, session);
        assert_eq!(source.conversation_id, format!("conversation-{key}"));
        revisions.push(source.expected_revision.expect("precondition"));
        Ok(())
    })?;
    Ok(revisions)
}

#[tokio::test]
async fn publication_history_is_bounded_ordered_and_specific_to_the_journal_key_and_session() {
    let path = db("publication-history");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    publish(&durable, fx, 45, "one", 6, true).await;
    publish(&durable, fx, 45, "one", 5, false).await;
    publish(&durable, fx, 45, "one", 5, true).await;
    publish(&durable, fx, 45, "another", 2, true).await;
    publish(&durable, fx, 43, "one", 3, true).await;
    durable.close();
    let reader = Connection::open(&path).expect("read");
    assert_eq!(read(&reader, fx.tenant, 45, "one", 2), Ok(vec![5, 6]));
    let foreign = TenantKey::new(fx.tenant.get() + 1);
    assert_eq!(read(&reader, foreign, 45, "one", 2), Ok(vec![]));
    assert_eq!(read(&reader, fx.tenant, 45, "another", 1), Ok(vec![2]));
    assert!(read(&reader, fx.tenant, 45, "one", 1).is_err());
    assert!(read(&reader, fx.tenant, 0, "one", 2).is_err());
    assert_eq!(read(&reader, fx.tenant, 41, "one", 1), Ok(vec![]));
    // A v6 installation already has the full original source and result.
    fixture_before_invitations(&reader);
    reader
        .execute_batch(
            "DROP INDEX durable_offer_name; DROP INDEX durable_operations_published; ALTER TABLE durable_operations DROP COLUMN replacement_transport; ALTER TABLE durable_operations DROP COLUMN video_reservation; DELETE FROM durable_schema WHERE version>=7;",
        )
        .expect("v6");
    assert!(
        read(&reader, fx.tenant, 45, "one", 2).is_err(),
        "never degrade to a scan"
    );
    drop(reader);
    let reopened = open(&path);
    let reader = Connection::open(&path).expect("read");
    assert_eq!(read(&reader, fx.tenant, 45, "one", 2), Ok(vec![5, 6]));
    reopened.close_period().await.expect("close");
    let report = reopened.purge_operations(i64::MAX, 2).await.expect("purge");
    assert_eq!(report.removed, 5);
    assert_eq!(read(&reader, fx.tenant, 45, "one", 2), Ok(vec![]));
    println!(
        "published purge {:?} (5 records across 3 batches)",
        report.cost
    );
}

#[tokio::test]
async fn missing_result_never_silently_revives_the_original_source() {
    let path = db("publication-broken");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    publish(&durable, fx, 45, "one", 6, true).await;
    durable.close();
    let reader = Connection::open(&path).expect("read");
    reader
        .execute("DELETE FROM durable_operation_outcomes", [])
        .expect("damage");
    assert!(read(&reader, fx.tenant, 45, "one", 1).is_err());
}

#[tokio::test]
async fn publication_index_size_and_recovery_seek_are_measurable_without_a_table_scan() {
    let path = db("published-pages");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    for group in 0..16 {
        let done = durable
            .write(move |tx| {
                for seq in 0..64_u64 {
                    let n = group * 64 + seq;
                    let key_id = format!("op-{n}");
                    let mut intent = intent(fx, key_id.as_bytes());
                    intent.journal = Some(42);
                    let sid = format!("sid-{n:032}");
                    let source = OperationSource {
                        conversation_id: "room".into(),
                        session_id: sid,
                        connection_id: Some("old".into()),
                        expected_revision: Some(12),
                        authority: None,
                    };
                    let h = accepted(tx.accept_with_source(intent, Some(&source))?);
                    tx.finish(h, Outcome::Succeeded(Some(&[23])))?;
                }
                Ok(())
            })
            .await
            .expect("group");
        if group == 15 {
            println!("64 accepts + published payload finishes {:?}", done.cost);
        }
    }
    durable.close();
    let c = Connection::open(&path).expect("inspect");
    let page_count = || {
        c.query_row("PRAGMA page_count", [], |r| r.get::<_, u64>(0))
            .expect("pages")
    };
    c.execute_batch("VACUUM").expect("pack fixture");
    let before = page_count();
    let bytes = c
        .query_row("PRAGMA page_size", [], |r| r.get::<_, u64>(0))
        .expect("size");
    let mut stmt=c.prepare("SELECT op_k FROM durable_operations INDEXED BY durable_operations_published WHERE session_id IS NOT NULL AND state=3 AND command=2 AND journal_conversation_k=42 AND session_id=?1 AND tenant_k=?2 ORDER BY expected_revision").expect("prepare");
    let sid = format!("sid-{:032}", 577);
    let found = stmt
        .query_row(rusqlite::params![&sid, fx.tenant.get()], |r| {
            r.get::<_, i64>(0)
        })
        .expect("found");
    assert_eq!(found, 578);
    assert_eq!(stmt.get_status(rusqlite::StatementStatus::FullscanStep), 0);
    assert_eq!(stmt.get_status(rusqlite::StatementStatus::Sort), 0);
    drop(stmt);
    c.execute_batch("DROP INDEX durable_operations_published; VACUUM")
        .expect("control");
    let freed = before - page_count();
    assert!(freed > 0);
    println!("1024 scoped published receipts, 36-byte Session IDs: {freed} packed index pages at {bytes} B = {} bytes",freed*bytes);
}
