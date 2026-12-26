use super::*;
use connect_protocol::{
    replacement_receiver_video_release as boundary, webrtc_video_receive_reservation as setup,
};
use serde_json::json;

fn video_fixture() -> (OperationRecord, Intent, serde_json::Value) {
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
    (record, intent, phase)
}

#[test]
fn completed_video_replay_requires_the_original_record_writer_and_sealed_floor() {
    let (record, intent, phase) = video_fixture();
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

fn movement(stopped: bool) -> serde_json::Value {
    let readiness =
        json!({"stream_revision": 3, "participant_revision": 2, "streams": ["audio", "a", "b"]});
    let mut result = json!({
        "activation_state":"ready", "readiness":readiness, "physical_readiness":readiness,
        "connection_id":"new", "generation":2, "replaces":"source",
        "participant_id":"actor", "membership_epoch":1, "endpoint_id":"endpoint", "device_id":"device",
        "retained_connection_ids":["peer"], "admitted_connection_ids":["new"],
        "retired_connection_ids":["source"], "session_revision":2, "conversation_revision":null,
        "native_activation":{
            "profile":connect_protocol::replacement_activation::PROFILE,
            "operation_record_id":"record","operation_id":"move",
            "source_connection_id":"source","target_connection_id":"new","target_generation":2,
            "stream_revision":3, "audience":{"scope":"unsupported","reason":"non-native-adapter"}
        }
    });
    if stopped {
        result["activation_state"] = json!("stopped");
        result["readiness"] = json!(null);
        result["retired_connection_ids"] = json!(["source", "new"]);
    }
    result
}

fn with_evidence(stopped: bool, bridge_enabled: bool) -> serde_json::Value {
    let (_, _, phase) = video_fixture();
    let mut result = movement(stopped);
    if bridge_enabled {
        result["webrtc_public_video_bridge"] = json!({
            "opt_in":{"profile":bridge::PROFILE,"carrier":"webrtc-rtp","presentation":"exclusive-public",
                "feed":"public-programme-private-decode"},
            "feeding":{"profile":bridge::PROFILE,"phase":"feeding","reservation_id":"reserved",
                "operation_record_id":"record","operation_id":"move","target_connection_id":"new",
                "target_generation":2,"binding":phase["binding"],"bridge_readiness":{
                    "nonce":"challenge","expires_at":100,"decoder_startup":bridge::DECODER_STARTUP}},
            "decoded_ready":{"profile":bridge::READY_PROFILE,"operation_record_id":"record",
                "bridge_readiness":{"reservation_id":"reserved","nonce":"challenge","binding":phase["binding"],
                    "decoded_rtp_timestamp":0,"decoded_frames":1,"decoder_startup":bridge::DECODER_STARTUP}}
        });
    }
    result["webrtc_public_video_phase"] = phase;
    result
}

#[test]
fn live_and_replayed_moves_keep_video_evidence_out_of_the_closed_sdk_result() {
    use crate::session_runtime::{
        durable_sink::{
            AcceptedRef, DurableKeys, DurableRecord, DurableState, Finish, OperationKey,
        },
        replace::{AcceptView, ReplaceStatus},
        replace_submit::{live_record, stored_record, Named},
    };
    for stopped in [false, true] {
        let sealed = with_evidence(stopped, true);
        let durable = DurableRecord {
            accepted: AcceptedRef {
                key: OperationKey {
                    tenant: "tenant".into(),
                    owner: "actor".into(),
                    operation: "move".into(),
                    keys: DurableKeys {
                        tenant: 1,
                        principal: 2,
                    },
                },
                record_id: "record".into(),
                created_at: 1,
                accepted_revision: 1,
            },
            conversation_id: Some("conversation".into()),
            session_id: Some("session".into()),
            connection_id: Some("source".into()),
            expected_revision: Some(1),
            authority: None,
            created_at: 1,
            updated_at: 2,
            expires_at: None,
            digest: "digest".into(),
            state: DurableState::Completed,
            outcome: Some(Finish::Completed {
                result_json: sealed.to_string(),
            }),
            attempts: vec![],
            effects: Vec::new(),
        };
        let live = live_record(
            "move",
            &Named::default(),
            &AcceptView {
                record_id: "record".into(),
                created_at: 1,
                expires_at: None,
                underlying: OperationState::Completed,
            },
            &ReplaceStatus::Finished(durable.clone()),
        );
        for record in [live, stored_record("move", &durable)] {
            assert_eq!(record.result.as_ref(), Some(&sealed));
            let mut payload = json!({});
            project_outcome(&mut payload, record);
            assert_eq!(payload, json!({"result": movement(stopped)}));
        }
        assert_eq!(stored_record("move", &durable).result, Some(sealed));
    }
}

fn get(result: serde_json::Value, precut_bridge: bool) -> Result<serde_json::Value> {
    let (mut record, intent, _) = video_fixture();
    record.result = Some(result);
    let mut response = OperationObservation {
        record,
        session_prepared: Some(false),
        intent: None,
        phase: None,
        bridge: None,
    };
    completed_video(&mut response, &intent, precut_bridge)?;
    response.intent = Some(intent);
    let mut payload = json!({});
    response.project_public_video(&mut payload);
    project_outcome(&mut payload, response.record);
    Ok(payload)
}

#[test]
fn specialized_get_validates_then_projects_video_only_above_the_movement_result() {
    for bridge_enabled in [false, true] {
        let sealed = with_evidence(false, bridge_enabled);
        let reply = get(sealed.clone(), bridge_enabled).unwrap();
        assert_eq!(reply["result"], movement(false));
        assert_eq!(
            reply["webrtc_video_receive_reservation"]["reservation_id"],
            "reserved"
        );
        assert_eq!(reply["webrtc_public_video_phase"]["phase"], "activated");
        assert!(reply["webrtc_public_video_phase"]
            .get("receiver_video_release")
            .is_none());
        assert_eq!(
            reply["receiver_video_release"],
            sealed["webrtc_public_video_phase"]["receiver_video_release"]
        );
        assert_eq!(
            reply.get("webrtc_public_video_bridge"),
            sealed.get("webrtc_public_video_bridge")
        );
        assert!(get(sealed, !bridge_enabled).is_err());
    }
    assert!(get(movement(false), false).is_err());
    let mut invalid = with_evidence(false, true);
    invalid["webrtc_public_video_bridge"]["feeding"]["operation_id"] = json!("foreign");
    assert!(get(invalid, true).is_err());
}

#[test]
fn stopped_get_never_advertises_activation_bridge_or_release() {
    for bridge_enabled in [false, true] {
        assert!(get(movement(true), bridge_enabled).is_err());
        let sealed = with_evidence(true, bridge_enabled);
        assert!(get(sealed.clone(), !bridge_enabled).is_err());
        let reply = get(sealed, bridge_enabled).unwrap();
        assert_eq!(reply["result"], movement(true));
        assert!(reply.get("webrtc_public_video_phase").is_none());
        assert!(reply.get("webrtc_public_video_bridge").is_none());
        assert!(reply.get("receiver_video_release").is_none());
    }
    for streams in [
        json!(["audio", "b"]),
        json!(["audio", "x", "b"]),
        json!(["audio", "a", "x"]),
        json!(["a", "a", "b"]),
        json!(["", "a", "b"]),
    ] {
        let mut invalid = with_evidence(true, true);
        invalid["physical_readiness"]["streams"] = streams;
        assert!(get(invalid, true).is_err());
    }
    let mut invalid = with_evidence(true, true);
    invalid["webrtc_public_video_phase"]["receiver_video_release"]["source_cut_id"] =
        json!("foreign");
    assert!(get(invalid, true).is_err());
    let mut invalid = movement(false);
    invalid["activation_state"] = json!("stopped");
    assert!(get(invalid, false).is_err());
}
