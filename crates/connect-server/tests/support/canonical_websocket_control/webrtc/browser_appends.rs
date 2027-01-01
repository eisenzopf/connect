//! What a browser's network restart writes to the journal, and that sound and
//! a repair without a command write nothing.
use super::super::ice;
use super::*;
use std::path::Path;
#[path = "../../transaction_meter.rs"]
#[allow(dead_code)]
mod transaction_meter;
use transaction_meter::Meter;

/// The counters cover the whole process, so nothing else may run beside this.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "counts every statement of this process; run it alone with --exact"]
async fn a_browser_network_restart_saves_its_attempt_its_answer_and_its_result() {
    let mut meter = Meter::start().await;
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, _, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let b = Browser::join(&f, &mut second, &other, &cid, 1).await;
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
    listen(&f, &mut first, &f.client, &cid, 0, &recipient).await;
    let (_a, mut hears_a) = receiver(&a.peer, 0).await;
    audible(&mut hears_a, -1).await;
    meter.calibrate(&f.server.store);
    tokio::time::sleep(Duration::from_secs(1)).await;

    meter
        .step("TX-007/JRN-015 sound and network checks", &[], async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            while hears_a.try_recv().is_ok() {}
            audible(&mut hears_a, -1).await;
        })
        .await;
    let sdp = a.peer.restart_ice_and_gather().await.unwrap();
    let request = ice::request(&cid, 2, 0, "rtc-measured-restart", &sdp);
    // The plan is three appends: the attempt, the answer, and the result told to
    // the owner. The server saves five, and addresses none of them. Asking again
    // before the result adds nothing.
    let answer = meter
        .step_beyond_plan(
            "TX-007/JRN-016 a network restart, asked twice",
            &[1, 1, 2],
            &[1, 1, 1, 1, 1],
            &[],
            async {
                let answer = ice::answer(&mut first, request.clone()).await;
                assert_eq!(ice::answer(&mut first, request.clone()).await, answer);
                a.peer.set_remote_answer(&answer).await.unwrap();
                tokio::time::sleep(Duration::from_secs(1)).await;
                answer
            },
        )
        .await;
    let done = completed(&f, &f.client, "rtc-measured-restart").await;
    assert_eq!(done.result.as_ref().unwrap()["ice_generation"], 1);
    let again = meter
        .step(
            "TX-007 replay of a finished restart",
            &[],
            ice::answer(&mut first, request),
        )
        .await;
    assert_eq!(again, answer);
    while hears_a.try_recv().is_ok() {}
    audible(&mut hears_a, -1).await;
    a.leave().await;
    b.leave().await;
    f.server.shutdown().await.unwrap();
}
