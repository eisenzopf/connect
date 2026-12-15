//! One installation per test executable so the process-wide SQLite probe
//! cannot count another fixture or omit work performed by a worker thread.
#![cfg(feature = "test-support")]
mod common;
#[path = "support/movement_fixture.rs"]
mod movement_fixture;
use common::*;
use connect_durable::statement_probe::Probe;
use movement_fixture::*;

#[tokio::test]
async fn native_move_trace_covers_each_private_ticket_and_the_addressed_cut() {
    let probe = Probe::start();
    let d = installed(&db("move-trace"));
    let fx = fixture(&d).await;
    probe.take();
    probe.take_appends();
    probe.take_samples();
    let before = probe.vm_progress();
    let started = std::time::Instant::now();
    let accept = d.write(move |tx| admit(tx, fx)).await.unwrap();
    let h = accepted(accept.value);
    let setup_steps = prepare(&d, &h).await;
    let begin = d.write(move |tx| issue(tx, &h)).await.unwrap();
    let (h, k) = begin.value;
    let done = d.write(move |tx| finish(tx, &h, k, 9)).await.unwrap();
    let elapsed = started.elapsed();
    let steps = probe.vm_progress() - before;
    let sql = probe.take();
    let appends = probe.take_appends();
    let samples = probe.take_samples();
    println!("journal append details {samples:?}");
    assert_eq!(
        samples.len() as u64,
        appends.observed + appends.without_writes
    );
    assert!(samples.iter().all(|s| s.sql.writes <= 2
        && s.changed_rows.is_some()
        && s.sql.triggers == 0
        && s.sql.bodies == 0));
    assert_eq!(
        samples.iter().map(|s| s.sql.writes).sum::<u64>(),
        appends.writes
    );
    println!(
        "one move in {elapsed:?}, {steps} VM steps ({setup_steps} setup), {sql:?}, {appends:?}"
    );
    assert_eq!(
        steps,
        setup_steps + accept.cost.vm_steps + begin.cost.vm_steps + done.cost.vm_steps
    );
    assert_eq!((sql.triggers, sql.bodies, sql.reads), (0, 0, 0));
    assert_eq!((sql.statements, sql.controls, sql.commits), (28, 18, 9));
    assert_eq!((sql.writes, sql.journal_writes), (10, 10));
    assert_eq!(
        (
            appends.observed,
            appends.fact_inserts,
            appends.delivery_inserts
        ),
        (9, 9, 1)
    );
    assert_eq!(
        (
            appends.noncanonical,
            appends.over_limit,
            appends.without_writes
        ),
        (0, 0, 0)
    );
    assert_eq!((appends.max_writes, appends.writes), (2, 10));
}
