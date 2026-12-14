use super::*;
use connect_protocol::{
    replacement_receiver_video_release as boundary, webrtc_video_receive_reservation as setup,
};
use serde_json::json;

#[test]
fn completed_video_replay_requires_the_original_record_writer_and_sealed_floor() {
    let record: OperationRecord = serde_json::from_value(json!({
        "operation_id":"move", "record_id":"record", "command_type":"connection.replace",
        "conversation_id":"conversation", "session_id":"session", "connection_id":"source",
        "expected_revision":1, "state":"completed", "revision":3, "expires_at":null,
        "created_at":1, "updated_at":2, "cancel_requested":false,
        "result":{"connection_id":"new","generation":2},
        "effects":[], "causal_event_ids":[], "events_omitted":0
    }))
    .unwrap();
    let intent: Intent = serde_json::from_value(json!({
        "profile":setup::PROFILE,"phase":"intent","reservation_id":"reserved","nonce":"first",
        "preview_stream_id":"a","preview_role":"receive","public_stream_id":"b"
    }))
    .unwrap();
    let writer = format!("{:032x}", 3);
    let phase = json!({
        "profile":video::PROFILE,"phase":"activated","reservation_id":"reserved","operation_record_id":"record",
        "operation_id":"move","target_connection_id":"new","target_generation":2,"source_cut_id":"cut",
        "binding":{"stream_id":"b","preview_stream_id":"a","mid":"2","stream_generation":4,
          "physical_writer_incarnation":writer,"connection_generation":3,"primary_ssrc":15,"payload_type":96,
          "clock_rate_hz":90000,"codec":"vp8"},
        "public_readiness":{"nonce":"fresh","decoder_startup":video::DECODER_STARTUP},
        "receiver_video_release":{
            "profile":boundary::PROFILE,"operation_record_id":"record","operation_id":"move","reservation_id":"reserved",
            "source_connection_id":"source","target_connection_id":"new","stream_id":"b","stream_generation":4,
            "connection_generation":3,"target_generation":2,"source_cut_id":"cut",
            "original_frame":{"realm":format!("{:032x}",1),"last_old_ordinal":"10","ordinal":"11"},
            "floor":{"carrier":"webrtc-rtp","physical_writer_incarnation":writer,
                "primary_ssrc":15,"first_public_rtp_timestamp":1000}
        }
    });
    let original: video::Phase = serde_json::from_value(phase.clone()).unwrap();
    original
        .validate(&video::Context {
            intent: &intent,
            operation_record_id: "record",
            operation_id: "move",
            target_connection_id: "new",
            target_generation: 2,
            private_readiness_nonce: "private",
            completed: true,
        })
        .unwrap();
    terminal(&record, &intent, &original, None).unwrap();
    for (path, changed) in [
        ("/operation_record_id", json!("foreign")),
        ("/receiver_video_release/source_cut_id", json!("previous")),
        (
            "/receiver_video_release/original_frame/ordinal",
            json!("10"),
        ),
        ("/receiver_video_release/floor/primary_ssrc", json!(16)),
        ("/binding/stream_generation", json!(5)),
        ("/receiver_video_release", serde_json::Value::Null),
    ] {
        let mut drift = phase.clone();
        *drift.pointer_mut(path).unwrap() = changed;
        let candidate: video::Phase = serde_json::from_value(drift).unwrap();
        assert!(
            terminal(&record, &intent, &candidate, None).is_err(),
            "{path}"
        );
    }
}
