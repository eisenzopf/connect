#![recursion_limit = "256"]
//! Run as a separate test binary. The probes are process-wide so background
//! work on the same installation is included, even on another thread.
#![allow(clippy::unwrap_used)]
#[path = "behaviour/replace_harness.rs"]
mod replace_harness;
use connect_store::native_handoff_pilot_for_test::{statement_probe, PilotRun};
use replace_harness::*;

struct Interval<'a> {
    pilot: &'a PilotRun,
    probe: &'a statement_probe::Probe,
    durable: statement_probe::Counts,
}

impl Interval<'_> {
    fn checkpoint(&mut self, phase: &str) {
        let delta = self.probe.take();
        self.durable.statements += delta.statements;
        self.durable.bodies += delta.bodies;
        self.durable.triggers += delta.triggers;
        self.durable.commits += delta.commits;
        eprintln!(
            "replace phase={phase} cumulative Store={:?} durable={:?}",
            self.pilot.report().sql,
            self.durable
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_device_move_counts_store_and_durable_statements_through_terminal_reply() {
    let pilot = PilotRun::start();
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
    pilot.reset_after_calibration();
    let mut window = Interval {
        pilot: &pilot,
        probe: &probe,
        durable: Default::default(),
    };
    let (done, during) = while_talking(&mut call.remote, &mut call.old, async {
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
        target.decode_private_audio().await;
        let observed = controller.status(&command).await.unwrap();
        assert_eq!(state_of(&observed), "preparing");
        window.checkpoint("decoded");
        target.confirm_ready().await.unwrap();
        window.checkpoint("ready");
        let done = wait_terminal(&mut controller, &command).await;
        assert_eq!(done.record_id, root.record_id);
        window.checkpoint("result");
        done
    })
    .await;
    // Include the post-reply tail and server-side retirement in the budget.
    window.checkpoint("tail");
    let report = pilot.report();
    let total = report.sql.statements + window.durable.executed();
    eprintln!(
        "replace executed={total} heard={} max_gap={:?} Store shapes={:?}",
        during.heard, during.max_gap, report.all_shapes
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
    // Store uses profile callbacks. A Store write could invoke hidden trigger
    // bodies, so a nonzero DML or unclassified count cannot qualify a budget.
    assert_eq!(
        report.sql.dml, 0,
        "a legacy Store write invalidates the count"
    );
    assert_eq!(report.sql.other, 0, "unclassified Store SQL");
    assert!(
        window.durable.commits >= 3,
        "missing accept, begin or finish trace"
    );
    assert!(
        total < 100,
        "expected fewer than 100 statements, observed {total}"
    );
}
