//! Cold replay uses only the ordered movement journal. Live owners serve
//! the current topology without a SQL history walk.
mod common;
#[allow(dead_code)]
#[path = "support/movement_fixture.rs"]
mod movement_fixture;
use common::*;
use connect_durable::*;
use movement_fixture::{installed, issue};
use rusqlite::Connection;

fn admit(
    tx: &mut Tx<'_>,
    fx: Fixture,
    key: i64,
    sid: String,
    rev: u64,
    id: &str,
    transport: ReplacementTransport,
) -> Result<Accepted> {
    let mut source = movement_fixture::source();
    source.conversation_id = format!("conversation-{key}");
    source.session_id = sid;
    source.expected_revision = Some(rev);
    let Some(OperationAuthority::Replacement(scope)) = source.authority.as_mut() else {
        panic!("replacement scope")
    };
    scope.transport = Some(transport);
    let intent = AcceptIntent {
        session: None,
        journal: Some(key),
        ..intent(fx, id.as_bytes())
    };
    tx.accept_with_source(intent, Some(&source)).map(accepted)
}

fn finish(tx: &mut Tx<'_>, handle: &Accepted, effect: EffectKey, success: bool) -> Result<()> {
    let (outcome, answer, state) = if success {
        (
            Outcome::Succeeded(Some(&[23])),
            Settlement::Confirmed,
            "completed",
        )
    } else {
        (Outcome::Cancelled(None), Settlement::Failed, "cancelled")
    };
    let row = tx.finish_kept(handle, outcome)?;
    tx.settle_effect(effect, answer, None)?;
    let mut projection = movement_fixture::delivery(&row, state);
    let source = row.source.as_ref().unwrap();
    projection.conversation_id = source.conversation_id.clone();
    let mut data: serde_json::Value = serde_json::from_str(&projection.data_json).unwrap();
    data["operation_id"] = std::str::from_utf8(&row.operation_id).unwrap().into();
    data["session_id"] = source.session_id.clone().into();
    projection.data_json = data.to_string();
    tx.append_transition_journal(&[projection])?;
    if success && source.replacement().unwrap().transport == Some(ReplacementTransport::Native) {
        tx.successor_publication(handle, row)?;
    }
    Ok(())
}

async fn publish(d: &Durable, fx: Fixture, key: i64, sid: &str, rev: u64, success: bool) {
    let sid = sid.to_owned();
    let id = format!("{sid}-{rev}-{key}-{success}");
    let h = d
        .write(move |tx| admit(tx, fx, key, sid, rev, &id, ReplacementTransport::Native))
        .await
        .unwrap()
        .value;
    movement_fixture::prepare(d, &h).await;
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let done = d.write(move |tx| finish(tx, &h, k, success)).await.unwrap();
    assert_eq!(done.cost.data_statements(), 2);
}

fn journal_reader(path: &std::path::Path) -> Connection {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    for name in [
        "durable_operations",
        "durable_external_effects",
        "durable_operation_outcomes",
    ] {
        assert_eq!(count(path, name), 0, "legacy rows in {name}");
    }
    let c = Connection::open(path).unwrap();
    c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name:
                "durable_operations" | "durable_external_effects" | "durable_operation_outcomes",
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }));
    c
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
        assert_eq!(record.command, Command::ConnectionReplace);
        assert_eq!(record.status()?, Status::Succeeded);
        assert_eq!(record.tenant(), tenant);
        assert_eq!(record.journal, Some(key));
        assert!(record.finished_at.is_some());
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
    let durable = installed(&path);
    let fx = fixture(&durable).await;
    publish(&durable, fx, 45, "one", 6, true).await;
    publish(&durable, fx, 45, "one", 5, false).await;
    publish(&durable, fx, 45, "one", 5, true).await;
    publish(&durable, fx, 45, "another", 2, true).await;
    publish(&durable, fx, 43, "one", 3, true).await;
    durable.close();
    let reader = journal_reader(&path);
    assert_eq!(read(&reader, fx.tenant, 45, "one", 2), Ok(vec![5, 6]));
    let foreign = TenantKey::new(fx.tenant.get() + 1);
    assert_eq!(read(&reader, foreign, 45, "one", 2), Ok(vec![]));
    assert_eq!(read(&reader, fx.tenant, 45, "another", 1), Ok(vec![2]));
    assert!(read(&reader, fx.tenant, 45, "one", 1).is_err());
    assert!(read(&reader, fx.tenant, 0, "one", 2).is_err());
    assert_eq!(read(&reader, fx.tenant, 41, "one", 1), Ok(vec![]));
    assert_eq!(read(&reader, fx.tenant, 43, "one", 1), Ok(vec![3]));
    assert!(read(&reader, fx.tenant, 45, "one", 0).is_err());
    assert!(read(&reader, fx.tenant, 45, "", 1).is_err());
    let mut called = false;
    assert!(
        operations::visit_published_replacements_in(&reader, fx.tenant, 45, "one", 1, |_| {
            called = true;
            Ok(())
        })
        .is_err()
    );
    assert!(!called, "overflow cannot expose a truncated chain");
    drop(reader);
    let reopened = installed(&path);
    let c = journal_reader(&path);
    assert_eq!(read(&c, fx.tenant, 45, "one", 2), Ok(vec![5, 6]));
    reopened.close_period().await.expect("close");
    let report = reopened.purge_operations(i64::MAX, 2).await.expect("purge");
    assert_eq!(
        report.removed, 1,
        "only the cancellation is eligible before conversation closure"
    );
    assert_eq!(read(&c, fx.tenant, 45, "one", 2), Ok(vec![5, 6]));
    reopened.close();
}

#[tokio::test]
async fn missing_result_never_silently_revives_the_original_source() {
    let path = db("publication-broken");
    let durable = installed(&path);
    let fx = fixture(&durable).await;
    publish(&durable, fx, 45, "one", 6, true).await;
    durable.close();
    let reader = journal_reader(&path);
    let damaged = reader
        .execute(
            "UPDATE durable_journal_facts
             SET body=CAST(json_set(CAST(body AS TEXT),'$.change.Finish.payload',NULL) AS BLOB)
             WHERE subject_kind=?1 AND kind=5 AND terminal=1",
            [session_journal::SUBJECT_MOVEMENT],
        )
        .expect("remove the committed payload");
    assert_eq!(damaged, 1);
    assert!(read(&reader, fx.tenant, 45, "one", 1).is_err());
}

#[tokio::test]
async fn publication_index_size_and_recovery_seek_are_measurable_without_a_table_scan() {
    let path = db("published-pages");
    let durable = installed(&path);
    let fx = fixture(&durable).await;
    for group in 0..16 {
        // Parallel independent calls share each journal append. A group
        // keeps admission, dial, cut and settlement in distinct transactions.
        let handles = durable
            .write(move |tx| {
                (0..64)
                    .map(|i| {
                        let n = group * 64 + i;
                        admit(
                            tx,
                            fx,
                            42,
                            format!("sid-{n:032}"),
                            12,
                            &format!("op-{n}"),
                            ReplacementTransport::Telephone,
                        )
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .unwrap()
            .value;
        let calls = durable
            .write(move |tx| {
                handles
                    .into_iter()
                    .map(|h| {
                        let id = format!("dial-{}@phone", h.op().get());
                        tx.begin_effect_kept(
                            &h,
                            EffectIntent {
                                provider: Provider::SipReplace,
                                provider_ref: Some(&id),
                            },
                        )
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .unwrap()
            .value;
        let cuts = durable
            .write(move |tx| {
                calls
                    .into_iter()
                    .map(|(h, dial)| {
                        let (h, cut) = issue(tx, &h)?;
                        Ok((h, dial, cut))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .unwrap()
            .value;
        let done = durable
            .write(move |tx| {
                for (handle, dial, cut) in cuts {
                    finish(tx, &handle, cut, true)?;
                    tx.settle_effect(dial, Settlement::Confirmed, None)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(done.cost.data_statements(), 2);
        if group == 15 {
            println!("64 paired SIP and cut settlements {:?}", done.cost);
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
    let mut stmt = c
        .prepare(
            "SELECT a.subject_k FROM durable_journal_facts a INDEXED BY journal_conversation
             JOIN durable_journal_facts z INDEXED BY journal_terminal ON z.original_seq=a.seq AND z.terminal=1
             WHERE a.tenant_k=?1 AND a.conversation_k=?2 AND a.session_k=?3
               AND a.subject_kind=?4 AND a.kind=2 AND z.kind=5",
        )
        .unwrap();
    let sid = format!("sid-{:032}", 577);
    let address = movement_ledger::session_address(fx.tenant.get(), 42, &sid);
    let found = stmt
        .query_row(
            [
                fx.tenant.get(),
                42,
                address,
                session_journal::SUBJECT_MOVEMENT,
            ],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(found, 578);
    assert_eq!(stmt.get_status(rusqlite::StatementStatus::FullscanStep), 0);
    assert_eq!(stmt.get_status(rusqlite::StatementStatus::Sort), 0);
    drop(stmt);
    assert_eq!(
        read(&journal_reader(&path), fx.tenant, 42, &sid, 1),
        Ok(vec![12])
    );
    c.execute_batch("DROP INDEX journal_conversation; VACUUM")
        .expect("control");
    assert!(
        read(&journal_reader(&path), fx.tenant, 42, &sid, 1).is_err(),
        "never degrade to a scan"
    );
    let freed = before - page_count();
    assert!(freed > 0);
    println!("1024 scoped published receipts, 36-byte Session IDs: {freed} packed index pages at {bytes} B = {} bytes",freed*bytes);
}
