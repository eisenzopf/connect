//! Read-only evidence for an ordinary, exact-target credential revocation while
//! the real receiver still has original publication acknowledgments queued.
use super::*;

pub(super) fn pending(observe: &(dyn Fn() -> Value + Send + Sync)) -> Value {
    let server = observe();
    assert_eq!(server["acknowledged"], false);
    assert!(server["receipt_id"].is_null() && server["reply_to"].is_null());
    assert!(server["attempts"]
        .as_u64()
        .is_some_and(|n| (1..=6).contains(&n)));
    server
}

pub(super) fn held(
    directory: &Path,
    rendered: &Value,
    server: &Value,
    record: &str,
    candidate: &str,
) {
    let held = &rendered["held_ack"];
    let binding = &held["binding"];
    assert_eq!(held["publications"], 1);
    assert!(held["notice"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(held["acknowledgment"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert_eq!(
        binding, &server["notice"],
        "the same original effect is pending at both peers"
    );
    assert_eq!(binding["target_connection_id"], candidate);
    assert_eq!(binding["target_generation"], 2);
    assert_eq!(binding["operation_id"], MIXED);
    assert_eq!(binding["profile"], "connect/publication-receipt/1");
    let release = &rendered["signed_receiver_video_release"];
    assert_eq!(binding["publication_id"], release["source_cut_id"]);
    assert_eq!(
        binding["owner_incarnation"],
        release["floor"]["physical_writer_incarnation"]
    );
    assert_eq!(release["operation_record_id"], record);
    publish_file(
        directory,
        "held-receiver-ack-before-revocation",
        &json!({
            "operation_id":MIXED, "record_id":record, "target":candidate, "first_signed_write":held,
            "server":server, "core_publications":1, "decoded_frames":rendered["video_frames"],
            "decoded_audio_samples":rendered["audio_samples"], "source_hz":rendered["public_destination"]["source_hz"]
        }),
    );
}

pub(super) fn result(
    directory: &Path,
    record: &str,
    candidate: &str,
    steps: &[Value],
    resumed: &Value,
    quiet: &Value,
    server: &Value,
    retained: &str,
    started: f64,
    committed: f64,
) {
    assert_eq!(quiet["operation_id"], MIXED);
    assert_eq!(quiet["record_id"], record);
    assert_eq!(quiet["target"], candidate);
    assert_eq!(quiet["before"], quiet["after"]);
    // A row of sound may arrive after the count at closure only if its
    // samples began before the browser's own disconnect request and within
    // the playout depth after the revocation started. `after` excludes them.
    const PLAYOUT_DEPTH_MS: f64 = 60.0;
    let late = &quiet["rows_begun_before_closure"];
    let disconnect = late["disconnect_context_s"].as_f64().unwrap();
    let rows = late["rows"].as_array().unwrap();
    assert!(rows.len() <= 3, "{late}");
    for row in rows {
        assert_eq!(row["identified"], true, "{late}");
        assert!(row["context_begin_s"].as_f64().unwrap() < disconnect, "{late}");
        assert!(
            row["delivered_ms"].as_f64().unwrap() - 20.0 <= started + PLAYOUT_DEPTH_MS,
            "{late} revocation started {started}"
        );
    }
    for field in ["draws", "frames", "samples"] {
        assert!(quiet["after"][field].as_u64().is_some_and(|n| n > 0));
    }
    let before = std::fs::read(directory.join("held-receiver-ack-before-revocation.json")).unwrap();
    let before: Value = serde_json::from_slice(&before).unwrap();
    for key in ["binding", "notice", "acknowledgment", "remaining_ms"] {
        assert_eq!(resumed[key], before["first_signed_write"][key]);
    }
    assert_eq!(server["notice"], before["server"]["notice"]);
    assert!(resumed["resumed_writes"]
        .as_u64()
        .is_some_and(|n| (1..=6).contains(&n)));
    assert!(resumed["age_ms"].as_f64().unwrap() < resumed["remaining_ms"].as_f64().unwrap());
    let state = resumed["socket_state"].as_u64().unwrap();
    assert!(matches!(state, 1..=3));
    assert_eq!(
        resumed["disposition"],
        if state == 1 {
            "submitted-on-original-wss"
        } else {
            "discarded-by-closing-or-closed-original-wss"
        }
    );
    assert_eq!(steps.len(), 2);
    for step in steps {
        assert!(step["decoded_frames"].as_u64().unwrap() >= 3);
        assert!(step["decoded_audio_packets"].as_u64().unwrap() >= 3);
        assert!(step["published_frames"].as_u64().unwrap() > 0);
        assert!(step["published_audio_packets"].as_u64().unwrap() > 0);
    }
    publish_file(
        directory,
        "revoked-pending-ack-result",
        &json!({
            "operation_id":MIXED,"record_id":record,"target":candidate,
            "revocation_started_ms":started,"revocation_committed_ms":committed,
            "original_receiver_write":resumed,"post_revocation_server_receipt":server,
            "revoked_receiver_output":quiet,"unaffected_duplex_peer_deltas":steps,
            "retained_native_session_peer":retained,"remaining_incoming_source_for_retained_peer":false,
            "original_completed":true,"core_publications":1
        }),
    );
}
