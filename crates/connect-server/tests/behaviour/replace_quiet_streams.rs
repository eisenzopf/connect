//! A device may offer a camera and a data stream beside its audio. What it
//! receives of other people comes on their streams, so its own data stream
//! never carries anything back. The call starts all the same, and then a
//! device in it can be moved.
use super::*;
use serde_json::json;

const THIRD: &str = "quiet-third";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_with_a_quiet_camera_and_data_stream_starts_and_moves() {
    let host = Host::start("EdDSA").await;
    let identity = host.server().store.create_identity(THIRD).unwrap().id;
    let media = json!({"audio":["g.711-mu"],"video":["vp8"],"data":["reliable-ordered"]});
    let mut call = negotiate_call_with_media(&host, &[&identity], &[], media).await;
    let may = &["stream.subscribe", "stream.unsubscribe"];
    let media = &["audio", "video", "data"];
    let (config, _) = host.device_that_can(&identity, THIRD, may, 600, media);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let mut can = pcmu_capabilities();
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    can["data_protocols"] = json!(["binary"]);
    let offer = json!({"substrate":"quic","capabilities":can,"streams_offered":[
        {"id":"quiet-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
        {"id":"quiet-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]},
        {"id":"quiet-data","kind":"data","direction":"sendrecv","codec_preferences":["binary"]}
    ]});
    let to = (call.cid.as_str(), SESSION);
    let handle = offer_audio_with(&mut client, to, "quiet-offer", THIRD, offer).await;
    wait_completed(&host, &config.credential, &call.cid, "quiet-offer").await;
    let heard = json!([{"strm_id":"remote-voice"}]);
    let hears = "quiet-hears-remote";
    subscribe_to(&mut client, &call.cid, THIRD, hears, 1, &heard, &can).await;
    let mut third = Party::new(client, THIRD, handle, 0x7175_6901);
    // Asserts that the Session starts from everybody's audio.
    activate_call_with(&mut call, Some(&mut third)).await;
    // The device with the quiet streams is told that its connection is ready.
    tokio::time::timeout(Duration::from_secs(5), async {
        while third.client.receive().await.unwrap().kind() != "connection.ready" {}
    })
    .await
    .expect("the quiet device was never told that it is ready");

    let (reader, _) = host.device(&host.owner.identity_id, "quiet-reader", &[]);
    let new = device(&host, "quiet-new", &["stream.subscribe"]);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("quiet-move", &call.cid, revision, &new.endpoint);
    let mut target = Target::open(&new.config).await;
    prepare(&mut controller, &mut target, &command).await;
    target.confirm_ready().await.unwrap();
    let done = wait_terminal(&mut controller, &command).await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    for party in [moved, call.old, call.remote, third] {
        let _ = party.client.shutdown().await;
    }
    host.finish().await;
}
