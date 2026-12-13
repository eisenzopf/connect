//! The O(1) counters (R5b) against full COUNT(*) scans: random accept,
//! finish, close-out and purge sequences for the live-operation count;
//! appends and batched retention for the journal's event and delivery
//! counts; and an open whose cost does not grow with the rows stored.
mod common;
use common::*;
use connect_durable::*;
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

fn assert_live(durable: &Durable, path: &Path, step: &str) {
    let counted = count(path, "durable_operations");
    assert_eq!(durable.counters().live_operations, counted, "{step}");
}

#[tokio::test]
async fn live_operation_count_matches_count_star_through_random_purges() {
    let path = db("count-purge");
    let mut durable = open(&path);
    let mut fx = fixture(&durable).await;
    let mut rng = Lcg(0x5EED_0001);
    let mut open_handles: Vec<Accepted> = Vec::new();
    let mut next_id = 0u32;
    let mut purged = 0i64;
    for step in 0..600 {
        match rng.below(10) {
            // Accept.
            0..=3 => {
                next_id += 1;
                let handle = accept(&durable, fx, &format!("op-{next_id}")).await;
                open_handles.push(handle);
            }
            // Finish: succeeded, failed or cancelled, sometimes with payload.
            4 | 5 if !open_handles.is_empty() => {
                let at = rng.below(open_handles.len() as u64) as usize;
                let handle = open_handles.swap_remove(at);
                let pick = rng.below(3);
                let payload = rng.below(2) == 0;
                durable
                    .write(move |tx| {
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
            // Close-out: Interrupted (an accepted row) or Unknown (after
            // an external attempt). These rows must survive every purge.
            6 if !open_handles.is_empty() => {
                let at = rng.below(open_handles.len() as u64) as usize;
                let mut handle = open_handles.swap_remove(at);
                let unknown = rng.below(2) == 0;
                let key = format!("k-{step}").into_bytes();
                durable
                    .write(move |tx| {
                        let op = handle.op();
                        if unknown {
                            tx.begin_effect(
                                &mut handle,
                                EffectIntent {
                                    provider: Provider::SipInitial,
                                    idempotency_key: &key,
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
                    .expect("close");
            }
            // Purge with a random batch, everything finished so far.
            7 => {
                let batch = 1 + rng.below(40) as usize;
                let report = durable
                    .purge_operations(now_ms(), batch)
                    .await
                    .expect("purge");
                purged += report.removed;
            }
            // Reopen: the count is rebuilt from key bounds and the ledger.
            8 if rng.below(4) == 0 => {
                drop(open_handles.drain(..));
                durable.close();
                durable = open(&path);
                fx = fixture_again(&durable).await;
            }
            _ => {}
        }
        assert_live(&durable, &path, &format!("step {step}"));
    }
    assert!(purged > 0, "the sequence purged rows");
    let c = rusqlite::Connection::open(&path).expect("open");
    let survivors: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM durable_operations WHERE state=6 OR (state=4 AND code=1)",
            [],
            |r| r.get(0),
        )
        .expect("survivors");
    assert!(survivors > 0, "Unknown and Interrupted rows remain");
    // Orphaned outcomes: none.
    let orphans: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM durable_operation_outcomes WHERE op_k NOT IN (SELECT op_k FROM durable_operations)",
            [],
            |r| r.get(0),
        )
        .expect("orphans");
    assert_eq!(orphans, 0);
    // Purge everything that may go, including the highest key, then reopen:
    // the ledger keeps the key bound and the count.
    durable.purge_operations(now_ms(), 64).await.expect("purge");
    durable.close();
    let durable = open(&path);
    assert_live(&durable, &path, "final reopen");
    let fx = fixture_again(&durable).await;
    let (high, max): (i64, Option<i64>) = c
        .query_row(
            "SELECT (SELECT high_op_k FROM durable_operation_purges),(SELECT max(op_k) FROM durable_operations)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("bounds");
    let fresh = accept(&durable, fx, "after-purge").await;
    assert_eq!(
        fresh.op().get(),
        high.max(max.unwrap_or(0)) + 1,
        "keys continue above the ledger bound"
    );
    assert_live(&durable, &path, "after reopen accept");
}

#[tokio::test]
async fn purge_writes_its_ledger_only_when_it_removes_rows_and_never_per_admission() {
    let path = db("count-ledger");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    for n in 0..20 {
        accept(&durable, fx, &format!("op-{n}")).await;
    }
    assert_eq!(count(&path, "durable_operation_purges"), 0);
    let report = durable.purge_operations(now_ms(), 8).await.expect("purge");
    assert_eq!(report.removed, 0);
    assert_eq!(count(&path, "durable_operation_purges"), 0);
}

fn assert_journal(durable: &Durable, path: &Path, step: &str) {
    let counters = durable.counters();
    assert_eq!(
        counters.journal_events,
        count(path, "durable_journal_events"),
        "{step}"
    );
    assert_eq!(
        counters.journal_deliveries,
        count(path, "durable_journal_deliveries"),
        "{step}"
    );
}

#[tokio::test]
async fn delivery_count_matches_count_star_through_batched_retention() {
    let path = db("count-journal");
    let mut durable = open(&path);
    let fx = fixture(&durable).await;
    let audience = durable
        .write(move |tx| {
            let mut all = vec![fx.owner];
            for n in 0..40 {
                all.push(tx.principal(fx.tenant, &format!("viewer-{n}"))?);
            }
            Ok(all)
        })
        .await
        .expect("audience")
        .value;
    let mut rng = Lcg(0x5EED_0002);
    let mut last_seq = 0;
    for round in 0..6 {
        for _ in 0..40 {
            let fanout = 1 + rng.below(audience.len() as u64) as usize;
            let mut chosen = audience.clone();
            for i in 0..chosen.len() {
                let j = i + rng.below((chosen.len() - i) as u64) as usize;
                chosen.swap(i, j);
            }
            chosen.truncate(fanout);
            last_seq = durable
                .write(move |tx| {
                    let r: Vec<Recipient> = chosen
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
                .expect("append")
                .value;
        }
        assert_journal(&durable, &path, &format!("round {round} appended"));
        // Retain up to a random point behind the head, in small batches.
        let through = last_seq - rng.below(30) as i64;
        let batch = 1 + rng.below(16) as usize;
        let report = durable
            .retain_journal(through, batch)
            .await
            .expect("retain");
        assert!(report.jobs > 2, "batched: {report:?}");
        assert_journal(&durable, &path, &format!("round {round} retained"));
        let c = rusqlite::Connection::open(&path).expect("open");
        let low: Option<i64> = c
            .query_row("SELECT min(seq) FROM durable_journal_deliveries", [], |r| {
                r.get(0)
            })
            .expect("min");
        assert!(low.is_none_or(|s| s > through));
        if round % 2 == 1 {
            durable.close();
            durable = open(&path);
            assert_journal(&durable, &path, &format!("round {round} reopened"));
        }
    }
    // Retain everything: sequences continue above the ledger after a reopen.
    let head = durable.counters().journal_events;
    assert!(head > 0);
    durable
        .retain_journal(last_seq, 7)
        .await
        .expect("retain all");
    assert_journal(&durable, &path, "empty");
    durable.close();
    let durable = open(&path);
    assert_journal(&durable, &path, "empty reopened");
    let fx = fixture_again(&durable).await;
    let seq = durable
        .write(move |tx| {
            let r = [member(fx)];
            tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
        })
        .await
        .expect("append")
        .value;
    assert_eq!(seq, last_seq + 1, "client cursors stay monotonic");
    assert_journal(&durable, &path, "after retention");
}

#[tokio::test]
async fn an_interrupted_retention_resumes_with_exact_counts() {
    let path = db("count-resume");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    for _ in 0..30 {
        durable
            .write(move |tx| {
                let r = [member(fx)];
                tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
            })
            .await
            .expect("append");
    }
    durable.retain_journal(20, 4).await.expect("retain");
    let error = durable.retain_journal(10, 4).await.expect_err("behind");
    assert_eq!(error, Error::Invalid("retention target"));
    let error = durable.retain_journal(31, 4).await.expect_err("ahead");
    assert_eq!(error, Error::Invalid("retention target"));
    assert_journal(&durable, &path, "after");
}

#[tokio::test]
async fn rebuilding_the_counters_at_open_does_not_grow_with_the_rows() {
    let mut steps = Vec::new();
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
        assert_eq!(
            cost.statements, 11,
            "one bound or ledger read per table: {cost:?}"
        );
        steps.push(cost.vm_steps);
    }
    // A scan would grow 40-fold; b-tree edge reads grow by at most a level.
    assert!(steps[1] <= steps[0] + 20, "{steps:?}");
}
