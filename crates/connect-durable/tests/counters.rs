//! The O(1) counters (R5b) and the per-tenant counts against full COUNT(*)
//! recounts: random accept, finish, cancel, close-out, rollback (savepoint,
//! transaction and whole group), out-of-order purge, period close and drop,
//! and reopen. Also: the sequence counter is restored by every kind of
//! rollback, and opening costs the same at any size.
mod common;
use common::*;
use connect_durable::*;
use std::collections::HashMap;
use std::path::Path;

/// A small deterministic generator, so a failure replays.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64
}

/// Periods whose tables still exist.
fn live_periods(c: &rusqlite::Connection) -> Vec<i64> {
    c.prepare("SELECT period FROM durable_journal_periods WHERE dropped_at IS NULL ORDER BY period")
        .expect("prepare")
        .query_map([], |r| r.get(0))
        .expect("query")
        .collect::<rusqlite::Result<_>>()
        .expect("rows")
}

/// Ground truth through an independent connection: rows per table, and per
/// tenant (operations, deliveries).
struct Recount {
    operations: i64,
    events: i64,
    deliveries: i64,
    tenants: HashMap<i64, TenantCounts>,
}

fn recount(path: &Path) -> Recount {
    let c = rusqlite::Connection::open(path).expect("open");
    // Independently replay physical admissions and retirement ranges. Check
    // each key and its owner rather than trusting the production counters.
    let mut live = HashMap::new();
    let mut statement = c
        .prepare(
            "SELECT tenant_k,actor_k,subject_kind,subject_k,body FROM durable_journal_facts
         WHERE (subject_kind=16 AND kind=2) OR subject_kind=14 ORDER BY seq",
        )
        .unwrap();
    let mut rows = statement.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let owner = (row.get::<_, i64>(0).unwrap(), row.get::<_, i64>(1).unwrap());
        let key = row.get::<_, i64>(3).unwrap();
        if row.get::<_, i64>(2).unwrap() == 16 {
            assert!(live.insert(key, owner).is_none());
        } else {
            let body = row.get::<_, Vec<u8>>(4).unwrap();
            assert!(body.len() >= 9 && body.len() % 8 == 1);
            assert_eq!(key, i64::from_be_bytes(body[1..9].try_into().unwrap()));
            for bytes in body[1..].chunks_exact(8) {
                let op = i64::from_be_bytes(bytes.try_into().unwrap());
                assert_eq!(live.remove(&op), Some(owner));
            }
        }
    }
    assert_eq!(count(path, "durable_operations"), 0);
    assert_eq!(count(path, "durable_operation_outcomes"), 0);
    let operations = live.len() as i64;
    let mut tenants: HashMap<i64, TenantCounts> = HashMap::new();
    for (tenant, _) in live.into_values() {
        tenants.entry(tenant).or_default().operations += 1;
    }
    let (mut events, mut deliveries) = (0, 0);
    for period in live_periods(&c) {
        events += c
            .query_row(
                &format!("SELECT COUNT(*) FROM durable_journal_events_p{period}"),
                [],
                |r| r.get::<_, i64>(0),
            )
            .expect("events");
        let mut statement = c
            .prepare(&format!("SELECT e.tenant_k,COUNT(*) FROM durable_journal_deliveries_p{period} d JOIN durable_journal_events_p{period} e ON e.seq=d.seq GROUP BY e.tenant_k"))
            .expect("prepare");
        for row in statement
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
            .expect("query")
        {
            let (t, n) = row.expect("row");
            tenants.entry(t).or_default().deliveries += n;
            deliveries += n;
        }
    }
    tenants.retain(|_, v| *v != TenantCounts::default());
    Recount {
        operations,
        events,
        deliveries,
        tenants,
    }
}

async fn assert_counts(durable: &Durable, path: &Path, step: &str) {
    let truth = recount(path);
    let counters = durable.counters();
    assert_eq!(
        counters.live_operations, truth.operations,
        "{step}: operations"
    );
    assert_eq!(counters.journal_events, truth.events, "{step}: events");
    assert_eq!(
        counters.journal_deliveries, truth.deliveries,
        "{step}: deliveries"
    );
    let tenants: HashMap<i64, TenantCounts> = durable
        .all_tenant_counts()
        .await
        .expect("tenants")
        .into_iter()
        .map(|(k, v)| (k.get(), v))
        .collect();
    assert_eq!(tenants, truth.tenants, "{step}: per tenant");
}

/// A second tenant with its own owner and conversation.
#[derive(Clone, Copy)]
struct Party {
    fx: Fixture,
}

async fn parties(durable: &Durable) -> Vec<Party> {
    let base = fixture(durable).await;
    let mut out = vec![Party { fx: base }];
    for n in 2..=3 {
        let owner = provisioned(durable, &format!("tenant-{n}"), &format!("identity-{n}")).await;
        let key = base.new_conversation_key();
        let conversation = durable
            .write(move |tx| tx.new_conversation(owner.tenant(), key))
            .await
            .expect("conversation")
            .value;
        out.push(Party {
            fx: Fixture {
                tenant: owner.tenant(),
                owner,
                conversation,
                session: base.session,
                blocks: base.blocks,
            },
        });
    }
    out
}

fn intent_for(fx: Fixture, id: &[u8]) -> AcceptIntent<'_> {
    AcceptIntent {
        session: None,
        ..intent(fx, id)
    }
}

/// Random accept, finish (succeeded, failed, cancelled), close-out,
/// rollbacks of every kind, appends, out-of-order purge, period close and
/// drop, and reopen across three tenants; every step is checked against a
/// full recount, the per-tenant counts included.
#[tokio::test]
async fn counts_match_count_star_under_random_sequences() {
    let path = db("count-random");
    let mut durable = open(&path);
    let mut people = parties(&durable).await;
    let mut rng = Lcg(0x5EED_0001);
    let mut open_handles: Vec<(usize, Accepted)> = Vec::new();
    let mut next_id = 0u32;
    let mut survivors = Vec::new();
    let (mut purged, mut rolled_back, mut dropped) = (0i64, 0u32, 0u32);
    for step in 0..900 {
        let who = rng.below(people.len() as u64) as usize;
        let fx = people[who].fx;
        match rng.below(14) {
            // Accept.
            0..=2 => {
                next_id += 1;
                let id = format!("op-{next_id}").into_bytes();
                let handle = durable
                    .write(move |tx| tx.accept(intent_for(fx, &id)).map(accepted))
                    .await
                    .expect("accept")
                    .value;
                open_handles.push((who, handle));
            }
            // Finish: succeeded, failed or cancelled, sometimes with payload,
            // sometimes with its journal fact.
            3 | 4 if !open_handles.is_empty() => {
                let at = rng.below(open_handles.len() as u64) as usize;
                let (owner, handle) = open_handles.swap_remove(at);
                let fx = people[owner].fx;
                let pick = rng.below(3);
                let payload = rng.below(2) == 0;
                let journal = rng.below(2) == 0;
                durable
                    .write(move |tx| {
                        if journal {
                            let link = handle.link();
                            let r = [member(fx)];
                            tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))?;
                        }
                        let p: Option<&[u8]> = payload.then_some(&b"ids"[..]);
                        let outcome = match pick {
                            0 => Outcome::Succeeded(p),
                            1 => Outcome::Failed {
                                code: FailureCode::Refused,
                                payload: p,
                            },
                            _ => Outcome::Cancelled(p),
                        };
                        tx.finish(handle, outcome)
                    })
                    .await
                    .expect("finish");
            }
            // Close-out: Interrupted or Unknown. These rows survive purge.
            5 if !open_handles.is_empty() => {
                let at = rng.below(open_handles.len() as u64) as usize;
                let (_, mut handle) = open_handles.swap_remove(at);
                let unknown = rng.below(2) == 0;
                let closed = durable
                    .write(move |tx| {
                        let op = handle.op();
                        if unknown {
                            tx.begin_effect(
                                &mut handle,
                                EffectIntent {
                                    provider: Provider::SipInitial,
                                    provider_ref: None,
                                },
                            )?;
                            tx.close_operation(
                                op,
                                OperationState::Committing,
                                handle.revision(),
                                Close::Unknown,
                            )
                        } else {
                            tx.close_operation(
                                op,
                                OperationState::Accepted,
                                handle.revision(),
                                Close::Interrupted,
                            )
                        }
                    })
                    .await
                    .expect("close")
                    .value;
                assert_eq!(
                    closed.status().unwrap(),
                    if unknown {
                        Status::Unknown
                    } else {
                        Status::Interrupted
                    }
                );
                survivors.push(closed);
            }
            // A lone job that accepts and appends, then rolls back.
            6 => {
                next_id += 1;
                let id = format!("op-{next_id}").into_bytes();
                let error = durable
                    .write(move |tx| {
                        tx.accept(intent_for(fx, &id))?;
                        tx.append(&event(
                            fx,
                            EventKind::ConnectionReplaced,
                            None,
                            &[member(fx)],
                        ))?;
                        Err::<(), _>(Error::Invalid("rolled back"))
                    })
                    .await
                    .expect_err("rollback");
                assert_eq!(error, Error::Invalid("rolled back"));
                rolled_back += 1;
            }
            // Journal fact without an operation.
            7 | 8 => {
                durable
                    .write(move |tx| {
                        tx.append(&event(
                            fx,
                            EventKind::ConnectionReplaced,
                            None,
                            &[member(fx)],
                        ))
                    })
                    .await
                    .expect("append");
            }
            // Out-of-order purge of a random key range.
            9 => {
                let high = durable.counters().live_operations + purged + 1;
                let low = 1 + rng.below(high.max(1) as u64) as i64;
                let width = 1 + rng.below(30) as i64;
                let report = durable
                    .purge_operation_range(low, low + width, now_ms())
                    .await
                    .expect("purge range");
                purged += report.removed;
            }
            // Close the period (so its rows may be purged), sometimes drop
            // the oldest closed one.
            10 if rng.below(3) == 0 => {
                durable.close_period().await.expect("close period");
                if rng.below(2) == 0 {
                    let oldest = durable
                        .periods()
                        .await
                        .expect("periods")
                        .into_iter()
                        .find(|p| !p.dropped && p.last_seq.is_some());
                    if let Some(oldest) = oldest {
                        durable.drop_period(oldest.period).await.expect("drop");
                        dropped += 1;
                    }
                }
            }
            // Reopen: everything is rebuilt.
            11 if rng.below(4) == 0 => {
                open_handles.clear();
                durable.close();
                durable = open(&path);
                people = parties(&durable).await;
            }
            _ => {}
        }
        assert_counts(&durable, &path, &format!("step {step}")).await;
    }
    assert!(
        purged > 0 && rolled_back > 0 && dropped > 0,
        "{purged} {rolled_back} {dropped}"
    );
    let c = rusqlite::Connection::open(&path).expect("open");
    assert!(!survivors.is_empty());
    // Purge everything that may go, then reopen: the ledger keeps the key
    // bound and the count.
    durable.close_period().await.expect("close");
    durable.purge_operations(now_ms(), 64).await.expect("purge");
    durable.close();
    let durable = open(&path);
    assert_counts(&durable, &path, "final reopen").await;
    let fx = fixture_again(&durable).await;
    for expected in survivors {
        let key = expected.op;
        let restored = durable
            .read(move |read| read.operation_by_key(key))
            .await
            .unwrap();
        assert_eq!(restored.value, Some(expected));
        assert_eq!(restored.cost.data_statements(), 0);
    }
    let high: i64 = c
        .query_row(
            "SELECT max(subject_k) FROM durable_journal_facts WHERE subject_kind=16 AND kind=2",
            [],
            |r| r.get(0),
        )
        .expect("admission bound");
    let fresh = accept(&durable, fx, "after-purge").await;
    assert_eq!(
        fresh.op().get(),
        high + 1,
        "keys continue above the ledger bound"
    );
    assert_counts(&durable, &path, "after reopen accept").await;
}

#[tokio::test]
async fn purge_writes_its_ledger_only_when_it_removes_rows_and_never_per_admission() {
    let path = db("count-ledger");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    // One directory fact for the conversation and one for the Session binding.
    let opening = count(&path, "durable_journal_facts");
    assert_eq!(opening, 2);
    for n in 0..20 {
        let handle = accept(&durable, fx, &format!("op-{n}")).await;
        durable
            .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
            .await
            .expect("finish");
    }
    assert_no_legacy_purges(&path);
    // The rows are in the open period: nothing may be purged yet.
    let report = durable.purge_operations(now_ms(), 8).await.expect("purge");
    assert_eq!(report.removed, 0);
    assert_no_legacy_purges(&path);
    durable.close_period().await.expect("close");
    let report = durable.purge_operations(now_ms(), 8).await.expect("purge");
    assert_eq!(report.removed, 20);
    assert_no_legacy_purges(&path);
    assert_eq!(report.batches, 3);
    assert_eq!(report.cost.data_statements(), 3);
    // Twenty admissions, twenty results and three immutable retirements.
    assert_eq!(count(&path, "durable_journal_facts"), opening + 43);
    assert_eq!(count(&path, "durable_journal_deliveries"), 0);
    assert_counts(&durable, &path, "purged").await;
}

/// The sequence (and every other key) counter is restored when a job's
/// savepoint rolls back, when a lone job's transaction rolls back, and when
/// a whole group-commit batch fails.
#[tokio::test]
async fn the_sequence_counter_is_restored_by_every_rollback() {
    let path = db("count-rollback");
    let durable = std::sync::Arc::new(open(&path));
    let fx = fixture(&durable).await;
    let append = move |tx: &mut Tx<'_>| {
        tx.append(&event(
            fx,
            EventKind::ConnectionReplaced,
            None,
            &[member(fx)],
        ))
    };
    let first = durable.write(append).await.expect("append").value;
    assert_eq!(first, 1);

    // 1. Transaction rollback: a lone job appends twice, then fails.
    let error = durable
        .write(move |tx| {
            append(tx)?;
            append(tx)?;
            Err::<(), _>(Error::Invalid("lone rollback"))
        })
        .await
        .expect_err("rollback");
    assert_eq!(error, Error::Invalid("lone rollback"));
    assert_eq!(durable.write(append).await.expect("append").value, 2);
    assert_counts(&durable, &path, "after transaction rollback").await;

    // 2. Savepoint rollback inside a group: jobs 0..6, odd ones fail after
    // appending. The survivors get dense sequences 3, 4, 5.
    // The blocker runs alone; the jobs are queued only once it is running,
    // so they drain together as the next group (no timing assumption).
    let (hold, blocker) = running_blocker(&durable);
    let jobs: Vec<_> = (0..6)
        .map(|n| {
            durable
                .try_write(move |tx| {
                    let seq = append(tx)?;
                    if n % 2 == 1 {
                        return Err(Error::Invalid("savepoint rollback"));
                    }
                    Ok(seq)
                })
                .expect("queued")
        })
        .collect();
    hold.send(()).expect("release");
    assert_eq!(blocker.wait().await.expect("blocker").group, 1);
    let mut seqs = Vec::new();
    for job in jobs {
        match job.wait().await {
            Ok(done) => {
                assert!(done.group > 1, "one group");
                seqs.push(done.value);
            }
            Err(error) => assert_eq!(error, Error::Invalid("savepoint rollback")),
        }
    }
    assert_eq!(seqs, vec![3, 4, 5]);
    assert_counts(&durable, &path, "after savepoint rollbacks").await;

    // 3. A whole group fails: the third job aborts the transaction (as an
    // I/O error would). Every job fails, and every counter returns to its
    // value before the group.
    let before = durable.counters();
    // The blocker runs alone; the jobs are queued only once it is running,
    // so they drain together as the next group (no timing assumption).
    let (hold, blocker) = running_blocker(&durable);
    let jobs: Vec<_> = (0..5)
        .map(|n| {
            let id = format!("group-{n}").into_bytes();
            durable
                .try_write(move |tx| {
                    tx.accept(intent(fx, &id))?;
                    let seq = append(tx)?;
                    if n == 2 {
                        tx.fault_abort_transaction();
                    }
                    Ok(seq)
                })
                .expect("queued")
        })
        .collect();
    hold.send(()).expect("release");
    assert_eq!(
        blocker
            .wait()
            .await
            .expect("the blocker committed alone")
            .group,
        1
    );
    let mut failed = 0;
    for job in jobs {
        if job.wait().await.is_err() {
            failed += 1;
        }
    }
    assert_eq!(failed, 5, "the aborted group failed together");
    assert_counts(&durable, &path, "after a failed group").await;
    assert_eq!(durable.counters(), before);
    let next = durable.write(append).await.expect("append").value;
    assert_eq!(next, 6, "no sequence gap after the failed group");
    assert_counts(&durable, &path, "after the next append").await;
}

/// Per-tenant counts are rebuilt at open from the closed periods' totals
/// plus a scan of the current period, and match a full recount.
#[tokio::test]
async fn per_tenant_counts_are_rebuilt_from_closed_periods_and_the_current_one() {
    let path = db("count-tenants");
    let durable = open(&path);
    let people = parties(&durable).await;
    for round in 0..4 {
        for (n, party) in people.iter().enumerate() {
            let fx = party.fx;
            for i in 0..(5 + n * 3) {
                let id = format!("op-{round}-{i}").into_bytes();
                durable
                    .write(move |tx| {
                        let handle = tx.accept(intent_for(fx, &id)).map(accepted)?;
                        let link = handle.link();
                        tx.append(&event(
                            fx,
                            EventKind::OperationCompleted,
                            Some(&link),
                            &[member(fx)],
                        ))?;
                        tx.finish(handle, Outcome::Succeeded(None))
                    })
                    .await
                    .expect("pair");
            }
        }
        let report = durable.close_period().await.expect("close");
        assert_eq!(report.tenant_rows, 3, "one totals row per tenant");
    }
    durable.purge_operations(now_ms(), 16).await.expect("purge");
    let oldest = durable.periods().await.expect("periods")[0].period;
    durable.drop_period(oldest).await.expect("drop");
    // Some work in the current period.
    let fx = people[1].fx;
    for i in 0..7 {
        let handle = accept(&durable, fx, &format!("current-{i}")).await;
        durable
            .write(move |tx| {
                let link = handle.link();
                tx.append(&event(
                    fx,
                    EventKind::OperationAccepted,
                    Some(&link),
                    &[member(fx)],
                ))
            })
            .await
            .expect("append");
    }
    assert_counts(&durable, &path, "before reopen").await;
    let before = durable.all_tenant_counts().await.expect("tenants");
    durable.close();
    let durable = open(&path);
    assert_eq!(durable.all_tenant_counts().await.expect("tenants"), before);
    assert_counts(&durable, &path, "rebuilt").await;
    let cost = durable.tenant_rebuild_cost();
    println!(
        "tenant_rebuild statements={} vm_steps={}",
        cost.statements, cost.vm_steps
    );
    // Recover operation and journal ownership once. Reuse both scans for
    // tenant counts, plus closed totals and current-period deliveries.
    assert_eq!(cost.statements, 4, "{cost:?}");
    // Counter-test: a totals row edited behind the writer's back shows up as
    // a mismatch with the recount, so the rebuild really reads them.
    durable.close();
    rusqlite::Connection::open(&path)
        .expect("open")
        .execute(
            "UPDATE durable_tenant_period_totals SET operations=operations+1",
            [],
        )
        .expect("tamper");
    let durable = open(&path);
    let truth = recount(&path);
    let rebuilt: HashMap<i64, TenantCounts> = durable
        .all_tenant_counts()
        .await
        .expect("tenants")
        .into_iter()
        .map(|(k, v)| (k.get(), v))
        .collect();
    assert_ne!(rebuilt, truth.tenants, "the rebuild reads the totals rows");
}

#[tokio::test]
async fn periods_drop_oldest_first_and_sequences_continue() {
    let path = db("count-periods");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let append = move |tx: &mut Tx<'_>| {
        tx.append(&event(
            fx,
            EventKind::ConnectionReplaced,
            None,
            &[member(fx)],
        ))
    };
    for _ in 0..10 {
        durable.write(append).await.expect("append");
    }
    let first = durable.close_period().await.expect("close");
    assert_eq!((first.period, first.events, first.deliveries), (1, 10, 10));
    for _ in 0..5 {
        durable.write(append).await.expect("append");
    }
    durable.close_period().await.expect("close");
    let error = durable.drop_period(2).await.expect_err("not oldest");
    assert_eq!(error, Error::Conflict("periods are dropped oldest first"));
    let error = durable.drop_period(3).await.expect_err("current");
    assert!(matches!(error, Error::Conflict(_)), "{error:?}");
    let dropped = durable.drop_period(1).await.expect("drop");
    assert_eq!((dropped.events, dropped.deliveries), (10, 10));
    assert_counts(&durable, &path, "dropped").await;
    let c = rusqlite::Connection::open(&path).expect("open");
    let gone: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE 'durable_journal_%_p1'",
            [],
            |r| r.get(0),
        )
        .expect("schema");
    assert_eq!(gone, 0, "dropped whole");
    // Reads skip the dropped period; the cursor continues.
    let entries = durable
        .read(move |r| r.journal_after(fx.owner, &[fx.conversation], 0, 100))
        .await
        .expect("read")
        .value;
    assert_eq!(entries.first().map(|e| e.seq), Some(11));
    assert_eq!(entries.len(), 5);
    durable.close();
    let durable = open(&path);
    assert_counts(&durable, &path, "reopened").await;
    let fx = fixture_again(&durable).await;
    let seq = durable
        .write(move |tx| {
            tx.append(&event(
                fx,
                EventKind::ConnectionReplaced,
                None,
                &[member(fx)],
            ))
        })
        .await
        .expect("append")
        .value;
    assert_eq!(seq, 16, "client cursors stay monotonic");
}

#[tokio::test]
async fn rebuilding_the_counters_at_open_does_not_grow_with_the_rows() {
    let mut costs = Vec::new();
    for rows in [50usize, 2_000] {
        let path = db("count-open");
        let durable = open(&path);
        let fx = fixture(&durable).await;
        for n in 0..rows {
            let id = format!("op-{n}").into_bytes();
            durable
                .write(move |tx| {
                    let handle = tx.accept(intent(fx, &id)).map(accepted)?;
                    let link = handle.link();
                    let r = [member(fx)];
                    tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))?;
                    tx.finish(handle, Outcome::Succeeded(None))
                })
                .await
                .expect("pair");
        }
        durable.close_period().await.expect("close");
        durable
            .purge_operations(now_ms(), 500)
            .await
            .expect("purge");
        durable.close();
        let durable = open(&path);
        let cost = durable.open_cost();
        println!(
            "open_rebuild rows={rows} statements={} vm_steps={}",
            cost.statements, cost.vm_steps
        );
        costs.push(cost);
    }
    // The provisioning bounds share one statement. The Session frontier
    // and catalog remain bounded. Removing the redundant purge ledger
    // eliminates one query. The separate owner replay scans are not part
    // of this frontier cost.
    assert_eq!(costs[0].statements, costs[1].statements, "{costs:?}");
    // The in-memory membership directory no longer needs a SQL frontier.
    assert_eq!(costs[0].statements, 7, "{costs:?}");
    // A scan would grow 40-fold; b-tree edge reads grow by at most a level.
    assert!(costs[1].vm_steps <= costs[0].vm_steps + 20, "{costs:?}");
}

/// Periods close on size, not on a clock: with `period_rows = 20` the
/// worker closes the period right after the commit that brings it to 20
/// journal rows (events plus deliveries), and the counts stay exact.
#[tokio::test]
async fn periods_close_on_a_row_threshold() {
    let path = db("count-threshold");
    let durable = Durable::open(
        &path,
        Config {
            period_rows: 20,
            ..metered()
        },
    )
    .expect("open");
    let fx = fixture(&durable).await;
    let append = move |tx: &mut Tx<'_>| {
        tx.append(&event(
            fx,
            EventKind::ConnectionReplaced,
            None,
            &[member(fx)],
        ))
    };
    // Each fact is 2 rows (1 event, 1 delivery): 9 facts stay below 20.
    for _ in 0..9 {
        durable.write(append).await.expect("append");
    }
    assert_eq!(durable.periods().await.expect("periods").len(), 1);
    durable.write(append).await.expect("append");
    let periods = durable.periods().await.expect("periods");
    assert_eq!(periods.len(), 2, "closed at 20 rows");
    assert_eq!((periods[0].first_seq, periods[0].last_seq), (1, Some(10)));
    assert_eq!(periods[1].first_seq, 11);
    assert_counts(&durable, &path, "after the threshold close").await;
    // A fact of 16 recipients (17 rows) plus two more facts cross it again.
    let audience = principals(&durable, fx, "viewer", 16).await;
    durable
        .write(move |tx| {
            let r: Vec<Recipient> = audience
                .iter()
                .map(|p| Recipient {
                    recipient: *p,
                    epoch: None,
                    membership: None,
                })
                .collect();
            tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
        })
        .await
        .expect("wide fact");
    assert_eq!(durable.periods().await.expect("periods").len(), 2);
    durable.write(append).await.expect("append");
    durable.write(append).await.expect("append");
    let periods = durable.periods().await.expect("periods");
    assert_eq!(periods.len(), 3, "17 + 2 + 2 rows crosses 20");
    assert_eq!(periods[1].last_seq, Some(13));
    // Reopen: the threshold counts from the current period's start.
    durable.close();
    let durable = Durable::open(
        &path,
        Config {
            period_rows: 20,
            ..metered()
        },
    )
    .expect("reopen");
    assert_counts(&durable, &path, "reopened").await;
    let fx = fixture_again(&durable).await;
    for _ in 0..9 {
        durable
            .write(move |tx| {
                tx.append(&event(
                    fx,
                    EventKind::ConnectionReplaced,
                    None,
                    &[member(fx)],
                ))
            })
            .await
            .expect("append");
    }
    assert_eq!(durable.periods().await.expect("periods").len(), 3);
}

/// Ground truth for one period's totals rows: accepts with `op_k` in the
/// period's range and deliveries in its tables, per tenant.
fn period_recount(
    path: &Path,
    period: i64,
    after_op: i64,
    through_op: i64,
) -> Vec<(i64, i64, i64)> {
    let c = rusqlite::Connection::open(path).expect("open");
    let mut out: HashMap<i64, (i64, i64)> = HashMap::new();
    let mut q = c
        .prepare("SELECT tenant_k,COUNT(*) FROM durable_journal_facts WHERE subject_kind=16 AND kind=2 AND subject_k>?1 AND subject_k<=?2 GROUP BY tenant_k")
        .expect("prepare");
    for row in q
        .query_map([after_op, through_op], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
        })
        .expect("query")
    {
        let (t, n) = row.expect("row");
        out.entry(t).or_default().0 += n;
    }
    let mut q = c
        .prepare(&format!("SELECT e.tenant_k,COUNT(*) FROM durable_journal_deliveries_p{period} d JOIN durable_journal_events_p{period} e ON e.seq=d.seq GROUP BY e.tenant_k"))
        .expect("prepare");
    for row in q
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
        .expect("query")
    {
        let (t, n) = row.expect("row");
        out.entry(t).or_default().1 += n;
    }
    let mut rows: Vec<(i64, i64, i64)> = out
        .into_iter()
        .filter(|(_, (o, d))| *o != 0 || *d != 0)
        .map(|(t, (o, d))| (t, o, d))
        .collect();
    rows.sort_unstable();
    rows
}

fn written_totals(path: &Path, period: i64) -> Vec<(i64, i64, i64)> {
    let c = rusqlite::Connection::open(path).expect("open");
    let mut q = c
        .prepare("SELECT tenant_k,operations,deliveries FROM durable_tenant_period_totals WHERE period=?1 ORDER BY tenant_k")
        .expect("prepare");
    q.query_map([period], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .expect("query")
        .collect::<rusqlite::Result<_>>()
        .expect("rows")
}

/// Close writes the in-memory period counts, without scanning the period:
/// after random accepts, appends, rollbacks, whole-group failures, purges
/// of older periods and a reopen mid-period, every period's totals rows
/// equal a full recount of that period.
#[tokio::test]
async fn period_totals_written_at_close_equal_a_full_recount() {
    let path = db("count-close-totals");
    let mut durable = open(&path);
    let mut people = parties(&durable).await;
    let mut rng = Lcg(0xC105E);
    let mut next = 0u32;
    let mut after_op = 0i64;
    for period in 1..=5i64 {
        for _ in 0..120 {
            let fx = people[rng.below(people.len() as u64) as usize].fx;
            next += 1;
            let id = format!("op-{next}").into_bytes();
            let fanout = 1 + rng.below(3) as usize;
            let fail = rng.below(5) == 0;
            let result = durable
                .write(move |tx| {
                    tx.accept(intent_for(fx, &id))?;
                    let r = vec![member(fx); 1];
                    for _ in 0..fanout {
                        tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))?;
                    }
                    if fail {
                        return Err(Error::Invalid("rolled back"));
                    }
                    Ok(())
                })
                .await;
            assert_eq!(result.is_err(), fail);
        }
        if period == 3 {
            // Reopen mid-period: the period counts are seeded by one scan.
            durable.close();
            durable = open(&path);
            people = parties(&durable).await;
        }
        let report = durable.close_period().await.expect("close");
        assert_eq!(report.period, period);
        let through = durable
            .periods()
            .await
            .expect("periods")
            .iter()
            .find(|p| p.period == period)
            .and_then(|p| p.last_op_k)
            .expect("closed");
        assert_eq!(
            written_totals(&path, period),
            period_recount(&path, period, after_op, through),
            "period {period}"
        );
        after_op = through;
        // Purging older periods must not disturb the next period's counts.
        durable.purge_operations(i64::MAX, 50).await.expect("purge");
        assert_counts(&durable, &path, &format!("period {period}")).await;
    }
}

/// The close's cost does not grow with the period: the same statements and
/// about the same VM steps for 30 facts and for 3,000.
#[tokio::test]
async fn closing_a_period_costs_the_same_at_any_period_size() {
    let mut costs = Vec::new();
    for facts in [30usize, 3_000] {
        let durable = open(&db("count-close-size"));
        let people = parties(&durable).await;
        for i in 0..facts {
            let fx = people[i % people.len()].fx;
            let id = format!("op-{i}").into_bytes();
            durable
                .write(move |tx| {
                    tx.accept(intent_for(fx, &id))?;
                    tx.append(&event(
                        fx,
                        EventKind::ConnectionReplaced,
                        None,
                        &[member(fx)],
                    ))
                })
                .await
                .expect("write");
        }
        let report = durable.close_period().await.expect("close");
        assert_eq!(report.tenant_rows, 3);
        println!(
            "period_close facts={facts} statements={} vm_steps={}",
            report.cost.data_statements(),
            report.cost.vm_steps
        );
        costs.push(report.cost);
    }
    // 3 totals rows, the catalog UPDATE, the next period's two tables
    // (with the index created inline), and its catalog row.
    assert_eq!(costs[0].data_statements(), 7, "{costs:?}");
    assert_eq!(costs[0].data_statements(), costs[1].data_statements());
    // A scan of the period would grow 100-fold.
    assert!(costs[1].vm_steps <= costs[0].vm_steps + 20, "{costs:?}");
}

/// A close at the threshold that fails is counted, never blocks writes,
/// and is retried one threshold later (not on every commit). The close runs
/// after the crossing commit's reply, so each check first queues an ordered
/// job behind it.
#[tokio::test]
async fn a_failed_threshold_close_is_counted_retried_and_never_blocks_writes() {
    let path = db("count-close-fail");
    let durable = Durable::open(
        &path,
        Config {
            period_rows: 20,
            ..metered()
        },
    )
    .expect("open");
    let fx = fixture(&durable).await;
    // Make the close fail for real: the next period's events table already
    // exists, so its CREATE TABLE fails and the close rolls back.
    let side = rusqlite::Connection::open(&path).expect("side");
    side.execute_batch("CREATE TABLE durable_journal_events_p2 (blocker INTEGER)")
        .expect("blocker");
    let append = move |tx: &mut Tx<'_>| {
        tx.append(&event(
            fx,
            EventKind::ConnectionReplaced,
            None,
            &[member(fx)],
        ))
    };
    for i in 1..=10 {
        let seq = durable.write(append).await.expect("writes continue").value;
        assert_eq!(seq, i);
    }
    durable
        .periods()
        .await
        .expect("ordered after the close attempt");
    assert_eq!(durable.period_close_failures(), 1, "failed at 20 rows");
    assert_eq!(durable.periods().await.expect("periods").len(), 1);
    // Not retried on every commit: the next attempt is at 40 rows.
    for _ in 0..9 {
        durable.write(append).await.expect("writes continue");
    }
    assert_eq!(
        durable.period_close_failures(),
        1,
        "no retry before 40 rows"
    );
    assert_counts(&durable, &path, "after a failed close").await;
    // Fixed underneath; the retry at 40 rows succeeds.
    side.execute_batch("DROP TABLE durable_journal_events_p2")
        .expect("unblock");
    durable.write(append).await.expect("append");
    durable
        .periods()
        .await
        .expect("ordered after the close attempt");
    assert_eq!(durable.period_close_failures(), 1);
    let periods = durable.periods().await.expect("periods");
    assert_eq!(periods.len(), 2, "closed on the retry");
    assert_eq!(periods[0].last_seq, Some(20));
    assert_eq!(
        written_totals(&path, 1),
        period_recount(&path, 1, 0, periods[0].last_op_k.expect("closed"))
    );
    // Period 2 fails at 20 rows (10 facts), is not retried at 38, and is
    // retried (and fails again) at 40.
    side.execute_batch("CREATE TABLE durable_journal_events_p3 (blocker INTEGER)")
        .expect("blocker");
    for _ in 0..10 {
        durable.write(append).await.expect("writes continue");
    }
    durable.periods().await.expect("ordered");
    assert_eq!(durable.period_close_failures(), 2);
    for _ in 0..9 {
        durable.write(append).await.expect("writes continue");
    }
    durable.periods().await.expect("ordered");
    assert_eq!(
        durable.period_close_failures(),
        2,
        "no retry before 40 rows"
    );
    durable.write(append).await.expect("writes continue");
    durable.periods().await.expect("ordered");
    assert_eq!(
        durable.period_close_failures(),
        3,
        "retried at the next threshold"
    );
    assert_counts(&durable, &path, "while failing").await;
}
