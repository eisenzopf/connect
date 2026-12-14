//! Signed activation and decoder evidence change the preparation marker,
//! never the SDP, capabilities, extensions or declared stream mapping.
use connect_protocol::connection_control::OfferIntent;

pub(in crate::canonical_media) fn same_offer(frozen: &OfferIntent, incoming: &OfferIntent) -> bool {
    let (Some(first), Some(next)) = (frozen.offer.as_object(), incoming.offer.as_object()) else {
        return false;
    };
    let (Some(original), Some(marker)) = (
        first.get("replacement_preparation"),
        next.get("replacement_preparation"),
    ) else {
        return false;
    };
    let track = next.contains_key("handoff_receipt_track");
    !first.contains_key("handoff_receipt_track")
        && (!track
            || marker["profile"] == connect_protocol::webrtc_public_video_phase::READY_PROFILE)
        && original["operation_record_id"].as_str().is_some()
        && original["operation_record_id"] == marker["operation_record_id"]
        && frozen.operation_id == incoming.operation_id
        && frozen.connection_id == incoming.connection_id
        && frozen.session_id == incoming.session_id
        && frozen.conversation_id == incoming.conversation_id
        && frozen.by_participant == incoming.by_participant
        && frozen.expected_revision == incoming.expected_revision
        && first.len() + usize::from(track) == next.len()
        && first
            .iter()
            .all(|(k, v)| k == "replacement_preparation" || next.get(k) == Some(v))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn a_fresh_decoder_marker_never_changes_the_original_offer() {
        let frozen = OfferIntent {
            operation_id: "move".into(),
            conversation_id: "c".into(),
            session_id: "s".into(),
            connection_id: "candidate".into(),
            by_participant: None,
            expected_revision: Some(0),
            offer: json!({"replacement_preparation":{"operation_record_id":"record","profile":"connect-replacement-preparation-v1"},
        "substrate_setup":{"sdp":"first"},"streams_offered":["audio","A","B"]}),
        };
        let mut ready = frozen.clone();
        ready.offer["replacement_preparation"]["profile"] =
            json!(connect_protocol::webrtc_public_video_phase::READY_PROFILE);
        assert!(same_offer(&frozen, &ready));
        ready.offer["handoff_receipt_track"] = json!({"stream_id":"B"});
        assert!(same_offer(&frozen, &ready));
        for field in [
            "substrate_setup",
            "streams_offered",
            "replacement_preparation",
            "unexpected",
        ] {
            let mut drift = ready.clone();
            drift.offer[field] = json!({"modified":true});
            assert!(!same_offer(&frozen, &drift));
        }
        ready.expected_revision = Some(1);
        assert!(!same_offer(&frozen, &ready));
    }
}
