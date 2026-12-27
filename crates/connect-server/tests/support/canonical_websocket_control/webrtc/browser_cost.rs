//! What one browser offer, one subscribe and one network restart cost in
//! statements, writes and trigger work, whoever owns the connection.
use super::super::ice;
use super::*;
use connect_store::native_handoff_pilot_for_test::{
    snapshot, statement_probe, PilotRun, SqlCounts,
};

/// Everything the installation executed since the last reading.
struct Meter {
    pilot: PilotRun,
    probe: statement_probe::Probe,
    store: SqlCounts,
    triggers: u64,
}

impl Meter {
    fn start(f: &Fixture, pilot: PilotRun, probe: statement_probe::Probe) -> Self {
        f.server
            .store
            .check_native_handoff_pilot_sql_tracing_for_test()
            .unwrap();
        assert!(pilot.report().calibrated);
        assert!(probe.take().statements > 0, "durable worker missing");
        pilot.reset_after_calibration();
        let (_, triggers) = pilot.vm_progress_and_triggers();
        Self {
            pilot,
            probe,
            store: SqlCounts::default(),
            triggers,
        }
    }

    fn read(&mut self, phase: &str) -> (SqlCounts, statement_probe::Counts, u64) {
        let (store, durable) = (snapshot(), self.probe.take());
        let (_, triggers) = self.pilot.vm_progress_and_triggers();
        let cost = (store.since(self.store), durable, triggers - self.triggers);
        (self.store, self.triggers) = (store, triggers);
        eprintln!(
            "browser phase={phase} store={:?} store_triggers={} durable={:?}",
            cost.0, cost.2, cost.1
        );
        cost
    }
}

/// The counters cover the whole process, so nothing else may run beside this.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "counts every statement of this process; run it alone with --exact"]
async fn a_browser_offer_subscribe_and_restart_are_counted() {
    let pilot = PilotRun::start_with_progress();
    let probe = statement_probe::Probe::start();
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, _, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let b = Browser::join(&f, &mut second, &other, &cid, 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut meter = Meter::start(&f, pilot, probe);
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    meter.read("offer");
    listen(&f, &mut first, &f.client, &cid, 0, &recipient).await;
    let (_a, mut hears_a) = receiver(&a.peer, 0).await;
    audible(&mut hears_a, -1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    meter.read("subscribe");
    let sdp = a.peer.restart_ice_and_gather().await.unwrap();
    let request = ice::request(&cid, 2, 0, "rtc-metered-restart", &sdp);
    let answer = ice::answer(&mut first, request).await;
    a.peer.set_remote_answer(&answer).await.unwrap();
    completed(&f, &f.client, "rtc-metered-restart").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    meter.read("restart");
    // Background work of a quiet call, to be read beside the others.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    meter.read("idle");
    eprintln!("browser store shapes={:?}", meter.pilot.report().all_shapes);
    drop(meter);
    a.leave().await;
    b.leave().await;
    f.server.shutdown().await.unwrap();
}
