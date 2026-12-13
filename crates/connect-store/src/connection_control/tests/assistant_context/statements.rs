//! What one initialization-timed public assistant costs the Store, from its
//! preparation to the delivered export, counted the way `offer_statements`
//! counts an offer: top-level statements plus every statement the triggers it
//! fired ran. The number only goes down.
use super::*;
use crate::connection_control::tests::native_wire::offer_statements as counter;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use std::collections::BTreeMap;

/// Top-level statements plus trigger body statements of one lifecycle.
/// Base f3caf222 (old C1 path): 117 top-level + 155 trigger bodies = 272.
const BUDGET: u64 = 272;

/// One initialization-timed assistant from preparation to delivery. `step` is
/// called before each step and once at the end with its name.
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
    step("prepare");
    let context = f
        .store
        .prepare_native_assistant_provider_timed(
            id,
            selection,
            crate::AssistantProviderTiming::Initialization,
        )
        .unwrap();
    step("begin");
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    let (init, read) = f
        .store
        .begin_native_assistant_initialization(context.clone(), read)
        .unwrap();
    let json = read.context_json().unwrap().to_owned();
    drop(read);
    step("created");
    let created = init.attempt().created(format!("{id}-call")).unwrap();
    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    step("delivered");
    let read = f
        .store
        .try_native_assistant_initialization_read(&context)
        .unwrap();
    let applied = init
        .export_for(&created)
        .unwrap()
        .acknowledged(&json)
        .unwrap();
    drop(read);
    f.store.record_native_assistant_delivered(&applied).unwrap();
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
fn an_initialization_assistant_stays_within_its_statement_budget() {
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
        "assistant initialization vm steps {}",
        counter::finish_vm_steps(&f2.store)
    );
    for (name, (fired, body)) in &by_trigger {
        println!("trigger {fired:4} fired {body:5} statements {name}");
    }
    let top: u64 = counts.values().sum();
    println!("steps {counts:?}");
    println!(
        "assistant initialization top-level {top} trigger bodies {triggers} total {}",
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
        "200 assistant initializations wall {runs:?} median {:?}",
        runs[1]
    );
}
