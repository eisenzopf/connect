//! The historical result can only describe the adapter selected before
//! admission. It never supplies a live media grant or a private nonce.
use super::*;
use connect_protocol::{webrtc_public_video_bridge as bridge, webrtc_public_video_phase as video};
use durable::ReplacementTransport::{Native, Telephone, Webrtc};
use serde_json::Value;

pub(super) fn verify(
    row: &durable::OperationRecord,
    record: &str,
    cid: &str,
    sid: &str,
    body: &Value,
) {
    let mut changed = row.clone();
    let mut proof = body.clone();
    proof["native_activation"]["audience"] =
        json!({"scope":"unsupported","reason":"non-native-adapter"});
    let read = |row: &durable::OperationRecord, body: &Value| {
        let mut sample = row.clone();
        sample.outcome = Some(serde_json::to_vec(body).unwrap());
        decode(&sample, record, cid, sid)
    };
    assert!(
        read(row, &proof).is_err(),
        "a native cut must carry real cursors"
    );
    let mut private = row.clone();
    scope(&mut private).candidate_connection_id = None;
    scope(&mut private).private_consultation = Some("consult".into());
    let mut receipt = body.clone();
    receipt["native_activation"]["audience"] =
        json!({"scope":"private-consultation","original_operation":"consult"});
    let mut slot = json!({
        "connection_id":"old","generation":1,"runtime_connection_id":"before",
        "participant_id":body["participant_id"],"membership_epoch":body["membership_epoch"],
        "physical_expires_at":777
    });
    let prior = slot.clone();
    slot["runtime_connection_id"] = json!("after");
    for name in ["connection_id", "generation", "endpoint_id", "device_id"] {
        slot[name] = body[name].clone();
    }
    receipt["private_successor"] = json!({
        "original_primary_connection_id":"old","consultation_record_id":"consult",
        "original_selection_sha256":"1".repeat(64),"predecessor_record_id":"old-offer",
        "private_expires_at":777,"predecessor":prior,"target":slot
    });
    assert!(
        read(&private, &receipt).is_ok(),
        "an expired private interval can only restore metadata"
    );
    assert!(
        read(row, &receipt).is_err(),
        "the original did not select that private audience"
    );
    assert!(
        read(&private, body).is_err(),
        "a private move cannot prove a public activation"
    );
    for (key, value) in [
        ("consultation_record_id", json!("foreign")),
        ("private_expires_at", json!(778)),
        ("predecessor_capture_sha256", json!("2".repeat(64))),
        ("target", json!({})),
    ] {
        let mut corrupt = receipt.clone();
        corrupt["private_successor"][key] = value;
        assert!(read(&private, &corrupt).is_err(), "{key}");
    }
    // An exact private admission may have been retired before it ever
    // acquired a public owner. It can restore only historical metadata.
    let stopped = super::stopped(&receipt);
    let history = read(&private, &stopped).unwrap();
    assert!(history.current_identity.is_none());
    assert_eq!(history.target.state, "stopped");
    assert_eq!(history.target.generation, 2);
    assert!(read(row, &stopped).is_err());
    let mut missing = stopped.clone();
    missing.as_object_mut().unwrap().remove("readiness");
    assert!(read(&private, &missing).is_err());
    for (field, value) in [
        ("activation_state", json!("ready")),
        ("admitted_connection_ids", json!(["old"])),
        ("retired_connection_ids", json!(["old"])),
        ("retired_connection_ids", json!(["old", "conn-retained"])),
        ("readiness", json!({"streams":["voice"]})),
        ("physical_readiness", Value::Null),
        (
            "physical_readiness",
            json!({"streams":["voice"],"stream_revision":5,"participant_revision":2}),
        ),
        ("private_successor", Value::Null),
    ] {
        let mut forged = stopped.clone();
        forged[field] = value;
        assert!(read(&private, &forged).is_err(), "{field}");
    }
    scope(&mut changed).transport = None;
    assert!(
        read(&changed, &proof).is_err(),
        "old rows cannot assume a non-native adapter"
    );
    scope(&mut changed).transport = Some(Telephone);
    assert!(
        read(&changed, &proof).is_err(),
        "no telephone candidate reuse"
    );
    scope(&mut changed).candidate_connection_id = None;
    for transport in [Telephone, Webrtc] {
        scope(&mut changed).transport = Some(transport);
        let history = read(&changed, &proof).unwrap();
        assert!(history.current_identity.is_none());
        assert_eq!(history.target.stream_revision, Some(4));
        assert!(
            read(&changed, body).is_err(),
            "native cursor on a non-native replacement"
        );
    }
    scope(&mut changed).video = Some(Arc::new(durable::VideoReservation {
        reservation_id: "reservation".into(),
        nonce: "nonce".into(),
        previous_publication: "camera".into(),
        previous_receiver: "ear".into(),
        preview_stream_id: "preview".into(),
        public_stream_id: "public".into(),
        precut_bridge: false,
    }));
    assert!(read(&changed, &proof).is_err(), "no active B observation");
    let physical = "1".repeat(32);
    let binding = json!({"stream_id":"public","preview_stream_id":"preview","mid":"2",
        "stream_generation":1,"physical_writer_incarnation":physical,"connection_generation":1,
        "primary_ssrc":809,"payload_type":96,"clock_rate_hz":90000,"codec":"vp8"});
    let release = json!({
        "profile":connect_protocol::replacement_receiver_video_release::PROFILE,
        "operation_record_id":record,"operation_id":"move","reservation_id":"reservation",
        "source_connection_id":"old","target_connection_id":"conn-target","target_generation":2,
        "stream_id":"public","stream_generation":1,"connection_generation":1,"source_cut_id":"cut",
        "original_frame":{"realm":"2".repeat(32),"last_old_ordinal":"77","ordinal":"80"},
        "floor":{"carrier":"webrtc-rtp","physical_writer_incarnation":physical,"primary_ssrc":809,
            "first_public_rtp_timestamp":159300}
    });
    proof["webrtc_public_video_phase"] = json!({
        "profile":video::PROFILE,"phase":"activated","operation_record_id":record,"operation_id":"move",
        "target_connection_id":"conn-target","target_generation":2,"reservation_id":"reservation",
        "binding":binding,"source_cut_id":"cut","receiver_video_release":release,
        "public_readiness":{"nonce":"post-cut","decoder_startup":video::DECODER_STARTUP}
    });
    proof["physical_readiness"] = json!({
        "streams":["voice", "preview", "public"], "stream_revision":4, "participant_revision":2
    });
    assert!(read(&changed, &proof).is_ok(), "original public B");
    let stopped_public = super::stopped(&proof);
    for streams in [
        json!(["voice"]),
        json!(["voice", "preview", "foreign"]),
        json!(["voice", "foreign", "public"]),
        json!(["public", "preview", "preview"]),
        json!([null, "preview", "public"]),
    ] {
        let mut invalid = stopped_public.clone();
        invalid["physical_readiness"]["streams"] = streams;
        assert!(read(&changed, &invalid).is_err());
    }
    let historical = read(&changed, &stopped_public).unwrap();
    assert_eq!(historical.target.state, "stopped");
    assert!(historical.current_identity.is_none());
    assert!(!historical.claimed_candidate);
    for (field, value) in [
        ("webrtc_public_video_phase", Value::Null),
        ("readiness", json!({"streams":["voice"]})),
        ("physical_readiness", Value::Null),
        ("retired_connection_ids", json!(["old", "conn-retained"])),
        ("admitted_connection_ids", json!(["conn-retained"])),
        ("retired_connection_ids", json!(["old"])),
    ] {
        let mut invalid = stopped_public.clone();
        invalid[field] = value;
        assert!(read(&changed, &invalid).is_err(), "{field}");
    }
    let mut wrong = changed.clone();
    scope(&mut wrong).retained_connection_id = "conn-target".into();
    let mut invalid = stopped_public.clone();
    invalid["retained_connection_ids"] = json!(["conn-target"]);
    assert!(read(&wrong, &invalid).is_err());
    for (path, wrong) in [
        ("/binding/primary_ssrc", json!(810)),
        ("/source_cut_id", json!("other")),
        (
            "/receiver_video_release/source_connection_id",
            json!("other"),
        ),
        (
            "/receiver_video_release/operation_record_id",
            json!("other"),
        ),
        (
            "/receiver_video_release/original_frame/ordinal",
            json!("77"),
        ),
        ("/receiver_video_release/stream_id", json!("preview")),
    ] {
        let mut altered = proof.clone();
        *altered["webrtc_public_video_phase"]
            .pointer_mut(path)
            .unwrap() = wrong;
        assert!(read(&changed, &altered).is_err(), "{path}");
        assert!(read(&changed, &super::stopped(&altered)).is_err(), "{path}");
    }
    Arc::make_mut(scope(&mut changed).video.as_mut().unwrap()).precut_bridge = true;
    assert!(read(&changed, &proof).is_err());
    assert!(read(&changed, &stopped_public).is_err());
    proof["webrtc_public_video_bridge"] = json!({
        "opt_in":{"profile":bridge::PROFILE,"carrier":"webrtc-rtp","presentation":"exclusive-public",
            "feed":"public-programme-private-decode"},
        "feeding":{"profile":bridge::PROFILE,"phase":"feeding","reservation_id":"reservation",
            "operation_record_id":record,"operation_id":"move","target_connection_id":"conn-target",
            "target_generation":2,"binding":binding,
            "bridge_readiness":{"nonce":"precut","expires_at":1234,"decoder_startup":bridge::DECODER_STARTUP}},
        "decoded_ready":{"profile":bridge::READY_PROFILE,"operation_record_id":record,
            "bridge_readiness":{"reservation_id":"reservation","nonce":"precut","binding":binding,
            "decoded_rtp_timestamp":97200,"decoded_frames":1,"decoder_startup":bridge::DECODER_STARTUP}}
    });
    assert!(read(&changed, &proof).is_ok(), "verified A and B history");
    let bridged = read(&changed, &super::stopped(&proof)).unwrap();
    assert!(bridged.current_identity.is_none());
    assert_eq!(bridged.target.state, "stopped");
    proof["webrtc_public_video_bridge"]["decoded_ready"]["bridge_readiness"]["nonce"] =
        json!("foreign");
    assert!(read(&changed, &proof).is_err());
    assert!(read(&changed, &super::stopped(&proof)).is_err());
    scope(&mut changed).transport = Some(Native);
    assert!(read(&changed, &proof).is_err());
}

fn scope(row: &mut durable::OperationRecord) -> &mut durable::ReplacementAuthority {
    let source = Arc::make_mut(row.source.as_mut().unwrap());
    let Some(durable::OperationAuthority::Replacement(a)) = source.authority.as_mut() else {
        panic!()
    };
    a
}
