//! Statement and VM-step budgets per call, counted by SQLite's trace hook and
//! a progress handler with period 1 on the worker connection.
mod common;
use common::*;
use connect_durable::*;

fn report(name: &str, cost: Cost) {
    println!(
        "budget {name}: data_statements={} control_statements={} vm_steps={}",
        cost.data_statements(),
        cost.control_statements,
        cost.vm_steps
    );
}

fn within(name: &str, cost: Cost, data: u64, vm_steps: u64) {
    report(name, cost);
    assert!(cost.data_statements() <= data, "{name}: {cost:?}");
    // Every write is BEGIN IMMEDIATE ... COMMIT; a read runs none.
    assert!(cost.control_statements <= 2, "{name}: {cost:?}");
    assert!(cost.vm_steps <= vm_steps, "{name}: {cost:?}");
}

/// A replace's durable writes: accept with its journal append, then finish
/// with its journal append. At most four data statements in total.
#[tokio::test]
async fn replace_writes_at_most_four_statements() {
    let durable = open(&db("budget-replace"));
    // Warm the statement cache so the measured pair is a steady-state one.
    for warm in ["warm-1", "warm-2"] {
        replace(&durable, warm).await;
    }
    let (accept, finish) = replace(&durable, "op-measured").await;
    within("replace.accept", accept, 2, ACCEPT_STEPS);
    within("replace.finish", finish, 2, FINISH_STEPS);
    let total = accept + finish;
    report("replace.total", total);
    assert!(total.data_statements() <= 4, "{total:?}");
    assert_eq!(total.control_statements, 4, "two transactions");
}

/// Measured December 12, 2026 (156 and 213 steps, BEGIN/COMMIT included)
/// plus about 25 percent.
const ACCEPT_STEPS: u64 = 195;
const FINISH_STEPS: u64 = 265;

async fn replace(durable: &Durable, operation: &str) -> (Cost, Cost) {
    let key = key(operation);
    let accepted_id = format!("{operation}-accepted");
    let done = durable
        .write(move |tx| {
            let handle = accepted(tx.accept(intent(&key))?);
            let link = handle.link();
            let mut e = entry(&accepted_id, Some(&link));
            e.kind = "operation_accepted";
            tx.append(&[e])?;
            Ok(handle)
        })
        .await
        .expect("accept");
    let accept_cost = done.cost;
    let handle = done.value;
    let finished_id = format!("{operation}-finished");
    let done = durable
        .write(move |tx| {
            let link = handle.link();
            let mut e = entry(&finished_id, Some(&link));
            e.kind = "operation_completed";
            tx.append(&[e])?;
            tx.finish(handle, Outcome::Succeeded(None))
        })
        .await
        .expect("finish");
    (accept_cost, done.cost)
}

#[tokio::test]
async fn every_call_has_a_measured_budget() {
    let durable = open(&db("budget-calls"));
    for round in 0..3 {
        let handle = std::sync::Arc::new(accept(&durable, &format!("op-{round}")).await);
        let effect_id = format!("fx-{round}");
        let call_id = format!("call-{round}");
        let h = handle.clone();
        let id = effect_id.clone();
        let begin = durable
            .write(move |tx| {
                tx.begin_effect(
                    &h,
                    EffectIntent {
                        id: &id,
                        provider: "sip-initial",
                        idempotency_key: &id,
                        provider_ref: None,
                    },
                )
            })
            .await
            .expect("begin")
            .cost;
        let id = effect_id.clone();
        let settle = durable
            .write(move |tx| tx.settle_effect(&id, Settlement::Confirmed, Some("ref"), None))
            .await
            .expect("settle")
            .cost;
        let id = call_id.clone();
        let link = handle.link();
        let answer = durable
            .write(move |tx| {
                tx.call_answered(CallAnswered {
                    call_id: &id,
                    tenant_id: "tenant-1",
                    conversation_id: "conversation-1",
                    session_id: None,
                    operation: Some(&link),
                    direction: Direction::Outbound,
                    from_uri: "sip:a@example.test",
                    to_uri: "sip:b@example.test",
                    answered_at: 1_000,
                })
            })
            .await
            .expect("answer")
            .cost;
        let id = call_id.clone();
        let end = durable
            .write(move |tx| tx.call_ended(&id, 2_000, "hangup"))
            .await
            .expect("end")
            .cost;
        let k = key(&format!("op-{round}"));
        let outcome = durable
            .read(move |r| r.operation(&k))
            .await
            .expect("read")
            .cost;
        let journal = durable
            .read(|r| r.journal_after("identity-1", 0, 100))
            .await
            .expect("journal")
            .cost;
        if round == 2 {
            // Begin also marks the operation Committing.
            within("effect.begin", begin, 2, BEGIN_STEPS);
            within("effect.settle", settle, 1, SETTLE_STEPS);
            within("call.answered", answer, 1, ANSWER_STEPS);
            within("call.ended", end, 1, END_STEPS);
            within("operation.read", outcome, 1, READ_STEPS);
            within("journal.read_empty", journal, 1, JOURNAL_READ_STEPS);
            assert_eq!(outcome.control_statements, 0);
        }
    }
}

/// Measured December 12, 2026 (135, 90, 40, 78, 30, 16) plus about 25
/// percent.
const BEGIN_STEPS: u64 = 170;
const SETTLE_STEPS: u64 = 115;
const ANSWER_STEPS: u64 = 55;
const END_STEPS: u64 = 100;
const READ_STEPS: u64 = 40;
const JOURNAL_READ_STEPS: u64 = 24;

/// The counter is real: a journal batch of sixteen costs more steps than one
/// entry, and one INSERT either way.
#[tokio::test]
async fn the_meter_counts_sqlite_work_not_calls() {
    let durable = open(&db("budget-meter"));
    durable
        .write(|tx| tx.append(&[entry("warm", None)]))
        .await
        .expect("warm");
    let one = durable
        .write(|tx| tx.append(&[entry("one", None)]))
        .await
        .expect("one")
        .cost;
    let ids: Vec<String> = (0..16).map(|i| format!("many-{i}")).collect();
    let many = durable
        .write(move |tx| {
            let entries: Vec<_> = ids.iter().map(|id| entry(id, None)).collect();
            tx.append(&entries)
        })
        .await
        .expect("many")
        .cost;
    report("journal.append_1", one);
    report("journal.append_16", many);
    assert_eq!(one.data_statements(), 1);
    assert_eq!(many.data_statements(), 1);
    assert!(many.vm_steps > one.vm_steps * 4, "{one:?} {many:?}");
    // With metering off nothing is counted.
    let plain = Durable::open(&db("budget-off"), Config::default()).expect("open");
    let off = plain
        .write(|tx| tx.append(&[entry("off", None)]))
        .await
        .expect("off")
        .cost;
    assert_eq!(off, Cost::default());
}
