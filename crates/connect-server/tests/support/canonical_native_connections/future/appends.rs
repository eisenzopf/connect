//! What the server writes when it applies an earlier choice by itself: one
//! attempt and one result, of an operation of its own (TX-008/JRN-020). The
//! plan is two appends. The server saves the operation before its attempt.
use super::*;
#[path = "../../transaction_meter.rs"]
#[allow(dead_code)]
mod transaction_meter;
use transaction_meter::Meter;

/// The counters cover the whole process, so nothing else may run beside this.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "counts every statement of this process; run it alone with --exact"]
async fn a_choice_of_a_person_is_applied_once_to_a_camera_that_comes_later() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let media = vec!["audio".into(), "video".into()];
    let config = party_with_capabilities(&f, &f.peer.identity_id, 98, false, media);
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let codecs = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid = session_with_media(&f, &mut target, "voice+video", codecs).await;
    let voice = |id: &str| json!([{"id":id,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]);
    let own = voice("hearing");
    negotiate_av(&mut target, &cid, "hearing-offer", "future-target", own).await;
    let own = voice("speaking");
    let speaks = negotiate_av(&mut source, &cid, "speaking-offer", "speaker", own).await;
    wait_native_operation(&f, &f.client.credential, &cid, "hearing-offer").await;
    wait_native_operation(&f, &config.credential, &cid, "speaking-offer").await;
    let person = speaks.original()["payload"]["by_participant"].clone();
    let chosen = stream_control(
        &mut target,
        &cid,
        "future-target",
        "everything-of-one-person",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"from_participant":person}]}),
    );
    assert!(chosen.await.is_none());
    meter.calibrate(&f.server.store);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut camera = CanonicalClient::open(config.clone()).await.unwrap();
    let picture = json!([{"id":"later-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}]);
    // The camera's own offer, and then the choice on the other device.
    meter
        .step_beyond_plan(
            "TX-008/JRN-011+JRN-020 a later camera of a chosen person",
            &[2, 1, 2, 1, 2],
            &[2, 1, 2, 2, 1, 2],
            &[],
            async {
                negotiate_av(&mut camera, &cid, "camera-offer", "camera", picture).await;
                let offer = reoffer(&mut target).await;
                answer(&mut target, &offer, false).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            },
        )
        .await;
    f.server.shutdown().await.unwrap();
}
