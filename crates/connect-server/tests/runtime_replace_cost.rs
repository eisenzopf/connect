#![recursion_limit = "256"]
//! Run as a separate test binary. The probes are process-wide so background
//! work on the same installation is included, even on another thread.
#![allow(clippy::unwrap_used)]
#[path = "behaviour/replace_harness.rs"]
mod replace_harness;
use connect_store::native_handoff_pilot_for_test::{
    snapshot, statement_probe, PilotRun, SqlCounts,
};
use replace_harness::*;

// SQLite reports every executed VM instruction, including trigger programs,
// through its period-one progress hook. Complex statement preparation can
// report extra ticks. Compare the same instrumented phases across builds.
struct Sample {
    phase: &'static str,
    store: SqlCounts,
    store_triggers: u64,
    durable: statement_probe::Counts,
    store_vm_progress: u64,
    durable_vm_progress: u64,
    elapsed_us: u128,
}

struct Interval<'a> {
    pilot: &'a PilotRun,
    probe: &'a statement_probe::Probe,
    durable_base: u64,
    durable: statement_probe::Counts,
    samples: Vec<Sample>,
}

impl Interval<'_> {
    fn checkpoint(&mut self, phase: &'static str) {
        let elapsed_us = self.pilot.start_instant().elapsed().as_micros();
        let delta = self.probe.take();
        self.durable.statements += delta.statements;
        self.durable.bodies += delta.bodies;
        self.durable.triggers += delta.triggers;
        self.durable.commits += delta.commits;
        self.durable.controls += delta.controls;
        self.durable.reads += delta.reads;
        self.durable.writes += delta.writes;
        self.durable.journal_writes += delta.journal_writes;
        let (store_vm_progress, store_triggers) = self.pilot.vm_progress_and_triggers();
        self.samples.push(Sample {
            phase,
            store: snapshot(),
            store_triggers,
            durable: self.durable,
            store_vm_progress,
            durable_vm_progress: self.probe.vm_progress() - self.durable_base,
            elapsed_us,
        });
    }

    // Keep formatting, shape aggregation and console I/O outside the interval.
    fn report(&self) {
        for sample in &self.samples {
            eprintln!(
                "replace phase={} cumulative Store={:?} durable={:?} store_triggers={} store_vm_progress={} durable_vm_progress={} elapsed_us={}",
                sample.phase,
                sample.store,
                sample.durable,
                sample.store_triggers,
                sample.store_vm_progress,
                sample.durable_vm_progress,
                sample.elapsed_us,
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_device_move_counts_store_and_durable_statements_through_terminal_reply() {
    let pilot = PilotRun::start_with_progress();
    let probe = statement_probe::Probe::start();
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    let (reader, _) = host.device(&host.owner.identity_id, "cost-reader", &[]);
    let (device, endpoint) = host.device(
        &host.owner.identity_id,
        "cost-target",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-cost", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, &["connection.replace", "operation.cancel"]).await;
    let mut target = Target::open(&device).await;
    host.server()
        .store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = pilot.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(
        calibration.connection_read_canaries,
        calibration.traced_writers + calibration.traced_readers
    );
    assert!(
        probe.take().statements > 0,
        "worker was not traced at startup"
    );
    let (store_ticks, triggers) = pilot.vm_progress_and_triggers();
    assert!(store_ticks > 0 && triggers > 0);
    assert_eq!(calibration.calibration_writer_sql.nested, 2);
    let durable_base = probe.vm_progress();
    assert!(durable_base > 0, "durable progress hook missing at startup");
    let mut window = Interval {
        pilot: &pilot,
        probe: &probe,
        durable_base,
        durable: Default::default(),
        samples: Vec::with_capacity(8),
    };
    let (shapes, done, during) = audio::while_moving(
        &mut call.remote,
        &mut call.old,
        &mut target,
        async |target, span| {
            // Exclude the initial marked waveform from the original cost
            // interval, while continuously receiving it across the cut.
            let _ = probe.take();
            window.durable_base = probe.vm_progress();
            pilot.reset_after_calibration();
            let root = controller.http.transition(command.clone()).await.unwrap();
            window.checkpoint("submit");
            let prepared = wait_preparing(&mut controller, &command).await;
            assert_eq!(root.record_id, prepared.record_id);
            window.checkpoint("preparing");
            target
                .allocate_when_prepared(&mut controller, &command, &prepared)
                .await;
            window.checkpoint("allocated");
            target.begin_media(&command, &prepared).await;
            window.checkpoint("media");
            span.decode_private_audio(target).await;
            let observed = controller.status(&command).await.unwrap();
            assert_eq!(state_of(&observed), "preparing");
            window.checkpoint("decoded");
            span.confirm_ready(target).await;
            window.checkpoint("ready");
            let done = wait_terminal(&mut controller, &command).await;
            assert_eq!(done.record_id, root.record_id);
            let terminal = span.terminal();
            window.checkpoint("result");
            // Keep the original 200 ms post-reply budget interval. The live
            // audio proof continues independently for a full 1.2 second tail.
            tokio::time::sleep_until(terminal + std::time::Duration::from_millis(200)).await;
            window.checkpoint("tail");
            (pilot.report().all_shapes, done)
        },
    )
    .await;
    window.report();
    let tail = window.samples.last().unwrap();
    let reply = window.samples.iter().find(|s| s.phase == "result").unwrap();
    let total = tail.store.statements - tail.store_triggers + tail.durable.executed();
    let vm_progress = tail.store_vm_progress + tail.durable_vm_progress;
    eprintln!(
        "replace executed={total} heard={} max_gap={:?} vm_progress={vm_progress} reply_us={} elapsed_us={} Store shapes={:?}",
        during.heard, during.max_gap, reply.elapsed_us, tail.elapsed_us, shapes
    );
    assert_eq!(
        tail.durable.executed(),
        tail.durable.controls + tail.durable.reads + tail.durable.writes
    );
    assert!(
        (1..=2).contains(&tail.durable.journal_writes),
        "missing or excessive journal writes"
    );
    assert_eq!(state_of(&done), "completed");
    assert!(during.heard >= 10 && during.max_gap <= MAX_PRE_CUT_GAP);
    let current = target.connection_id();
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await);
    assert!(hears(&mut moved, &mut call.remote).await);
    assert_eq!(
        connection_state(&reader, &call.cid, &current).await,
        Some(("ready".into(), 2))
    );
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
    // Store writes, including any trigger programs behind a CTE, disqualify
    // the sample even when the total still fits the statement budget.
    assert_eq!(
        tail.store.dml, 0,
        "a legacy Store write invalidates the count"
    );
    assert_eq!(tail.store.other, 0, "unclassified Store SQL");
    assert_eq!(tail.store.nested, 0, "unexpected Store trigger work");
    assert_eq!(tail.store_triggers, 0);
    assert!(tail.store.statements == 0 || tail.store_vm_progress > 0);
    assert!(tail.durable_vm_progress > 0);
    assert!(reply.elapsed_us > 0 && tail.elapsed_us > reply.elapsed_us);
    assert!(
        window.durable.commits >= 3,
        "missing accept, begin or finish trace"
    );
    assert!(
        total < 100,
        "expected fewer than 100 statements, observed {total}"
    );
}
