//! A signed target command has exactly one handler. Unknown profiles
//! cannot fall through to ordinary allocation on any transport.
use connect_protocol::{Error, Result};
use serde_json::Value;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Step {
    Allocate,
    Media,
    Ready,
    VideoReady,
}

pub(super) fn classify(marker: &Value) -> Result<Step> {
    connect_protocol::replacement_readiness::validate_marker(marker)?;
    match marker["profile"].as_str() {
        Some("connect-replacement-preparation-v1") => Ok(Step::Allocate),
        // Only the server issues a media challenge.
        Some("connect-replacement-media-v1") if marker.get("readiness").is_none() => {
            Ok(Step::Media)
        }
        Some("connect-replacement-ready-v1") => Ok(Step::Ready),
        Some(
            connect_protocol::webrtc_public_video_bridge::READY_PROFILE
            | connect_protocol::webrtc_public_video_phase::READY_PROFILE,
        ) => Ok(Step::VideoReady),
        _ => Err(Error::forbidden()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_valid_server_challenge_cannot_start_media_as_a_target_command() {
        let mut marker = json!({
            "profile":"connect-replacement-media-v1",
            "operation_record_id":"original",
            "readiness":{"nonce":"nonce","source_generation":1,
                         "target_generation":2,"stream_revision":2}
        });
        connect_protocol::replacement_readiness::validate_marker(&marker).unwrap();
        assert_eq!(classify(&marker).unwrap_err().code, "forbidden");

        marker["profile"] = json!("connect-replacement-ready-v1");
        assert!(classify(&marker).is_err());
        marker["readiness"]["audio"] = json!({"stream_id":"private","decoded_samples":480});
        assert_eq!(classify(&marker).unwrap(), Step::Ready);
    }

    #[test]
    fn target_command_cannot_fall_back_to_ordinary_negotiation() {
        let marker = |name: &str| json!({"profile":name,"operation_record_id":"original"});
        assert_eq!(
            classify(&marker("connect-replacement-preparation-v1")).unwrap(),
            Step::Allocate
        );
        assert_eq!(
            classify(&marker("connect-replacement-media-v1")).unwrap(),
            Step::Media
        );
        for bad in [
            Value::Null,
            marker("unrecognized"),
            marker("connect-replacement-ready-v1"),
            json!({"profile":"connect-replacement-media-v1"}),
            json!({"profile":"connect-replacement-media-v1","operation_record_id":"original","readiness":{}}),
        ] {
            assert!(classify(&bad).is_err());
        }
    }
}
