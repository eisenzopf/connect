//! What one public assistant session costs the Store on the owner path (D6
//! C1): its receipt row and provider reference, counted the way
//! `offer_statements` counts an offer: top-level statements plus every
//! statement the triggers it fired ran. The number only goes down.
use super::*;
use crate::connection_control::tests::native_wire::offer_statements as counter;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use std::collections::BTreeMap;

/// Top-level statements plus trigger body statements of one lifecycle.
/// Base f3caf222 (old C1 path, preparation to delivery): 117 top-level + 155
/// trigger bodies = 272. The owner path (D6) writes only the receipt row and
/// its provider reference here; the operation, effects and finish are
/// connect-durable's (measured by the service's `assistant_durable_cost`).
const BUDGET: u64 = 272;

/// The Store's part of one owner-path session: the receipt row at accept
/// and the provider reference at creation. `step` is called before each step
/// and once at the end with its name.
fn one_assistant(
    f: &Fixture,
    target: &crate::NativeMediaOrigin,
    endpoint: &str,
    id: &str,
    step: &mut dyn FnMut(&'static str),
) {
    let selection = f
        .store
        .try_native_assistant_context_read(target, &f.keys[0], endpoint)
        .unwrap();
    step("receipt");
    let index = f
        .store
        .record_assistant_receipt(id, &format!("actx_{id}"), selection)
        .unwrap();
    step("reference");
    f.store
        .record_assistant_reference(&index.delivery, &format!("{id}-call"))
        .unwrap();
    step("end");
}

fn top_level() -> Option<BTreeMap<&'static str, u64>> {
    let (f, target, endpoint, _) = setup(true);
    let pilot = PilotRun::start();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let unowned = crate::authority_facts::unowned_writes();
    let mut counts = BTreeMap::new();
    let mut last: Option<(
        &'static str,
        crate::native_handoff_pilot_for_test::SqlCounts,
    )> = None;
    one_assistant(&f, &target, &endpoint, "counted", &mut |name| {
        let now = thread_snapshot();
        if let Some((previous, at)) = last.take() {
            counts.insert(previous, now.since(at).statements);
        }
        last = Some((name, now));
    });
    (crate::authority_facts::unowned_writes() == unowned).then_some(counts)
}

#[test]
fn an_owner_path_assistant_stays_within_its_statement_budget() {
    let _exclusive = exclusive_unit_test();
    let mut counted = None;
    for _ in 0..8 {
        if let Some(counts) = top_level() {
            counted = Some(counts);
            break;
        }
    }
    let counts = counted.expect("not counted: other tests kept writing; run this test alone");
    let (f, target, endpoint, _) = setup(true);
    let bodies = counter::start_trigger_trace(&f.store);
    one_assistant(&f, &target, &endpoint, "traced", &mut |_| {});
    let (triggers, by_trigger) = counter::finish_trigger_trace(&f.store, bodies);
    let (f2, target2, endpoint2, _) = setup(true);
    counter::start_vm_steps(&f2.store);
    one_assistant(&f2, &target2, &endpoint2, "stepped", &mut |_| {});
    println!(
        "assistant owner-path store vm steps {}",
        counter::finish_vm_steps(&f2.store)
    );
    for (name, (fired, body)) in &by_trigger {
        println!("trigger {fired:4} fired {body:5} statements {name}");
    }
    let top: u64 = counts.values().sum();
    println!("steps {counts:?}");
    println!(
        "assistant owner-path store top-level {top} trigger bodies {triggers} total {}",
        top + triggers
    );
    assert!(top + triggers <= BUDGET, "{} statements", top + triggers);
}

/// Wall time of 200 lifecycles (median of three runs; each on a fresh
/// fixture, only the lifecycle timed). Run alone in a release build:
/// `--ignored --exact ...assistant_wall_time`.
#[test]
#[ignore = "measurement"]
fn assistant_wall_time() {
    let _exclusive = exclusive_unit_test();
    let mut runs = Vec::new();
    for _ in 0..3 {
        let mut total = std::time::Duration::ZERO;
        for n in 0..200 {
            let (f, target, endpoint, _) = setup(true);
            let began = std::time::Instant::now();
            one_assistant(&f, &target, &endpoint, &format!("timed-{n}"), &mut |_| {});
            total += began.elapsed();
        }
        runs.push(total);
    }
    runs.sort();
    println!(
        "200 assistant owner-path store lifecycles wall {runs:?} median {:?}",
        runs[1]
    );
}
