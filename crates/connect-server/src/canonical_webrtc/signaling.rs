//! Protected canonical SDP host using the exact Core-reserved RTC context.
use super::*;
use async_trait::async_trait;
use connect_service::canonical_webrtc::{Attempt, Host, Preparation};
use rvoip_uctp::v2::payloads::ConnectionAnswer;
use serde_json::json;
mod reserved_video;

/// Bounded mono audio or mono audio plus one VP8 camera or screen signaling profile.
/// It is deliberately not installed or advertised by the default server config.
pub struct SignalingHost {
    config: WebRtcConfig,
    slots: Arc<tokio::sync::Semaphore>,
    #[cfg(feature = "test-support")]
    replacement_join: Arc<std::sync::atomic::AtomicU8>,
    io: std::sync::Mutex<Option<tokio::runtime::Runtime>>,
    io_handle: tokio::runtime::Handle,
    adapter: Arc<rvoip_webrtc::canonical::CanonicalWebRtcAdapter>,
}
impl SignalingHost {
    /// One exact mono audio codec; Opus retains its required SDP /2 mapping.
    /// The explicit AV flag admits one duplex VP8 camera or screen alongside audio.
    pub fn new(config: WebRtcConfig, capacity: usize) -> Result<Arc<Self>> {
        let audio = &config.capabilities.audio_codecs;
        let supported = audio.len() == 1
            && audio[0].channels == 1
            && audio[0].fmtp.as_ref().is_none_or(|p| p.is_empty())
            && match audio[0].name.as_str() {
                "g.711-mu" | "pcmu" | "g.711-a" | "pcma" => audio[0].clock_rate_hz == 8000,
                "opus" => {
                    audio[0].clock_rate_hz == 48000
                        && !config.opus_settings.stereo
                        && (1..=20).contains(&config.opus_settings.min_ptime_ms)
                        && (config.opus_settings.max_average_bitrate_bps == 0
                            || (32000..=510000)
                                .contains(&config.opus_settings.max_average_bitrate_bps))
                }
                _ => false,
            };
        let video = &config.capabilities.video_codecs;
        let supported_video = !config.require_vp8_audio_video_profile
            || (video.len() == 1
                && video[0].name.eq_ignore_ascii_case("vp8")
                && video[0].clock_rate_hz == 90000
                && video[0].channels == 0
                && video[0].fmtp.as_ref().is_none_or(|p| p.is_empty()));
        if capacity == 0 || capacity > 512 || !supported || config.trickle_ice || !supported_video {
            return Err(Error::new(
                "unsupported-media-profile",
                "Canonical WebRTC requires supported mono audio and an optional explicit VP8 camera or screen profile",
            ));
        }
        let io = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("connect-webrtc-io")
            .enable_all()
            .build()
            .map_err(|_| Error::storage())?;
        let io_handle = io.handle().clone();
        Ok(Arc::new(Self {
            config,
            adapter: rvoip_webrtc::canonical::CanonicalWebRtcAdapter::new(),
            slots: Arc::new(tokio::sync::Semaphore::new(capacity)),
            #[cfg(feature = "test-support")]
            replacement_join: Default::default(),
            io: std::sync::Mutex::new(Some(io)),
            io_handle,
        }))
    }
    /// One host, one already-joined replacement. Never skip physical cleanup.
    #[cfg(feature = "test-support")]
    pub fn lose_next_replacement_join_for_test(&self) {
        use std::sync::atomic::Ordering;
        assert_eq!(
            self.replacement_join
                .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire),
            Ok(0)
        );
    }

    #[cfg(feature = "test-support")]
    pub fn replacement_join_lost_for_test(&self) -> bool {
        self.replacement_join
            .load(std::sync::atomic::Ordering::Acquire)
            == 2
    }

    pub fn available_slots(&self) -> usize {
        self.slots.available_permits()
    }

    // Called after the original peers and adapter resources are drained. Only
    // ownership of the executor is synchronized here, outside media handling.
    pub(crate) async fn join_io(&self) -> Result<()> {
        let io = self.io.lock().map_err(|_| Error::storage())?.take();
        if let Some(io) = io {
            connect_service::runtime_join::join(io)
                .await
                .map_err(|_| Error::storage())?;
        }
        Ok(())
    }
}
impl Drop for SignalingHost {
    fn drop(&mut self) {
        if let Some(io) = self.io.get_mut().unwrap_or_else(|p| p.into_inner()).take() {
            io.shutdown_background();
        }
    }
}
struct Owned(Peer, bool);
#[cfg(test)]
pub(super) fn owned_for_test(peer: Peer) -> impl Attempt {
    Owned(peer, false)
}
impl Host for SignalingHost {
    fn adapter(&self) -> Arc<rvoip_webrtc::canonical::CanonicalWebRtcAdapter> {
        self.adapter.clone()
    }
    fn reserve_physical(
        &self,
        peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
        physical: CancellationToken,
    ) -> Result<Arc<WebRtcPhysicalBinding>> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::new("busy", "Canonical WebRTC peers at capacity"))?;
        WebRtcPhysicalBinding::with_capacity(peer, physical, permit)
            .with_io_runtime(self.io_handle.clone())
            .map_err(|_| engine_error())
    }
    fn reserve_replacement_public_video(
        &self,
        peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
        physical: CancellationToken,
        original: &connect_service::canonical_webrtc::ReservedReplacementVideo,
    ) -> Result<Arc<WebRtcPhysicalBinding>> {
        if !self.config.require_vp8_audio_video_profile {
            return Err(unsupported());
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::new("busy", "Canonical WebRTC peers at capacity"))?;
        WebRtcPhysicalBinding::with_capacity_and_reserved_video(
            peer,
            physical,
            permit,
            original.profile().clone(),
        )
        .with_io_runtime(self.io_handle.clone())
        .map_err(|_| engine_error())
    }
    fn start_replacement(
        &self,
        preparation: connect_service::canonical_webrtc::ReplacementPreparation,
    ) -> Result<Arc<dyn connect_service::canonical_webrtc::ReplacementAttempt>> {
        super::replacement::start(
            preparation,
            self.config.clone(),
            #[cfg(feature = "test-support")]
            self.replacement_join.clone(),
        )
    }
    fn start(&self, p: Preparation) -> Arc<dyn Attempt> {
        Arc::new(Owned(
            Peer::start_scoped(
                p.store,
                p.origin,
                p.attempt,
                self.config.clone(),
                &p.physical,
                p.binding,
                p.deadline,
                ReadContext::resource(p.source),
                #[cfg(test)]
                None,
            ),
            self.config.require_vp8_audio_video_profile,
        ))
    }
}
#[async_trait]
impl Attempt for Owned {
    fn original_attempt(&self) -> &OfferWitness {
        self.0.original_attempt()
    }
    fn release_invocation(&self) {
        self.0.release_invocation();
    }
    async fn answer(&self, deadline: Instant) -> Result<ConnectionAnswer> {
        let peer = &self.0;
        let source = peer
            .initial
            .resource
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let original = source.offer()?;
        validate_offer(&original.offer, self.1)?;
        let answer = peer.answer_sdp(deadline).await?;
        selected_answer(&original.participant_id, &original.offer, &answer, self.1)
    }
    async fn shutdown(&self) -> Result<()> {
        self.0.shutdown().await
    }
    async fn retirement_was_transport_loss(&self) -> bool {
        // Completion can race the notification between the two polls. The
        // driver always latches its evidence before completing the worker.
        tokio::select! {
            _ = self.0.transport_loss.cancelled() => true,
            _ = self.closed() => self.0.transport_loss.is_cancelled(),
        }
    }
    async fn closed(&self) -> Result<()> {
        self.0.completion.clone().await
    }
}

fn unsupported() -> Error {
    Error::new(
        "unsupported-media-profile",
        "Canonical WebRTC logical streams and negotiated SDP must match the configured duplex audio/VP8 profile",
    )
}

/// Validate the original logical/SDP shape before observing an engine answer.
/// SDP alone cannot opt an audio-only host into AV or admit extra Core media.
pub(super) fn validate_offer(offer: &serde_json::Value, av: bool) -> Result<()> {
    if offer.get("webrtc_video_receive_reservation").is_some() {
        return Err(unsupported());
    }
    let streams = offer["streams_offered"]
        .as_array()
        .ok_or_else(unsupported)?;
    let replacement = matches!(
        offer["replacement_preparation"]["profile"].as_str(),
        Some(
            "connect-replacement-preparation-v1"
                | "connect-replacement-media-v1"
                | "connect-replacement-ready-v1"
        )
    );
    let split = av && replacement && streams.len() == 3;
    if streams.len()
        != if av {
            if split {
                3
            } else {
                2
            }
        } else {
            1
        }
    {
        return Err(unsupported());
    }
    let mut kinds = std::collections::BTreeSet::new();
    let mut ids = std::collections::BTreeSet::new();
    let mut audio = 0;
    let mut video_directions = std::collections::BTreeSet::new();
    for stream in streams {
        let kind = stream["kind"].as_str().ok_or_else(unsupported)?;
        let id = stream["id"].as_str().ok_or_else(unsupported)?;
        let direction = stream["direction"].as_str().ok_or_else(unsupported)?;
        if id.is_empty() || !ids.insert(id) || (replacement && kind == "screen") {
            return Err(unsupported());
        }
        match kind {
            "audio" if direction == "sendrecv" => {
                audio += 1;
            }
            "video" | "screen" if av => {
                if (split && !matches!(direction, "sendonly" | "recvonly"))
                    || (!split && direction != "sendrecv")
                    || !video_directions.insert(direction)
                {
                    return Err(unsupported());
                }
            }
            _ => return Err(unsupported()),
        }
        kinds.insert(kind);
    }
    if audio != 1
        || !kinds.contains("audio")
        || (av && kinds.contains("video") == kinds.contains("screen"))
        || (split && video_directions != std::collections::BTreeSet::from(["sendonly", "recvonly"]))
    {
        return Err(unsupported());
    }
    let physical = kinds
        .iter()
        .map(|kind| if *kind == "screen" { "video" } else { *kind })
        .collect::<std::collections::BTreeSet<_>>();
    let sdp = offer["substrate_setup"]["sdp"]
        .as_str()
        .ok_or_else(unsupported)?;
    let parsed =
        rvoip_sip_core::types::sdp::SdpSession::from_str(sdp).map_err(|_| unsupported())?;
    let mut actual = std::collections::BTreeSet::new();
    let mut mids = std::collections::BTreeSet::new();
    for m in parsed.media_descriptions.iter().filter(|m| m.port != 0) {
        if !actual.insert(m.media.as_str())
            || !physical.contains(m.media.as_str())
            || direction(m, &parsed) != "sendrecv"
        {
            return Err(unsupported());
        }
        if av && !mids.insert(media_mid(m)?.ok_or_else(unsupported)?) {
            return Err(unsupported());
        }
    }
    if parsed.media_descriptions.len() > 32 || actual != physical {
        return Err(unsupported());
    }
    Ok(())
}
fn media_mid(media: &rvoip_sip_core::types::sdp::MediaDescription) -> Result<Option<&str>> {
    use rvoip_sip_core::types::sdp::ParsedAttribute;
    let mut values = media.generic_attributes.iter().filter_map(|a| match a {
        ParsedAttribute::Mid(v) => Some(v.as_str()),
        _ => None,
    });
    let mid = values.next();
    if values.next().is_some()
        || mid.is_some_and(|v| {
            v.is_empty() || v.len() > 16 || !v.bytes().all(|b| b.is_ascii_graphic())
        })
    {
        return Err(unsupported());
    }
    Ok(mid)
}
fn direction(
    media: &rvoip_sip_core::types::sdp::MediaDescription,
    session: &rvoip_sip_core::types::sdp::SdpSession,
) -> String {
    media
        .direction
        .as_ref()
        .or(session.direction.as_ref())
        .map(ToString::to_string)
        .unwrap_or_else(|| "sendrecv".into())
}

/// The response carries original logical IDs and the exact actual negotiated PT,
/// codec and local SDP. It grants no media readiness or implicit subscription.
pub(super) fn selected_answer(
    participant: &str,
    offer: &serde_json::Value,
    answer: &str,
    av: bool,
) -> Result<ConnectionAnswer> {
    use rvoip_webrtc::media::{core_audio_profile, core_video_profile};
    validate_offer(offer, av)?;
    let original = offer["substrate_setup"]["sdp"]
        .as_str()
        .ok_or_else(unsupported)?;
    let o =
        rvoip_sip_core::types::sdp::SdpSession::from_str(original).map_err(|_| unsupported())?;
    let a = rvoip_sip_core::types::sdp::SdpSession::from_str(answer).map_err(|_| unsupported())?;
    if o.media_descriptions.len() != a.media_descriptions.len() {
        return Err(unsupported());
    }
    for (original, selected) in o.media_descriptions.iter().zip(&a.media_descriptions) {
        if original.media != selected.media
            || original.protocol != selected.protocol
            || (original.port == 0) != (selected.port == 0)
            || media_mid(original)? != media_mid(selected)?
            || (selected.port != 0 && direction(selected, &a) != "sendrecv")
        {
            return Err(unsupported());
        }
    }
    let (audio, codec) =
        core_audio_profile::negotiated_profile(original, answer).map_err(|_| unsupported())?;
    let video = av
        .then(|| core_video_profile::negotiated_profile(original, answer))
        .transpose()
        .map_err(|_| unsupported())?;
    let mut selected = Vec::new();
    for stream in offer["streams_offered"]
        .as_array()
        .ok_or_else(unsupported)?
    {
        let codec = match stream["kind"].as_str() {
            Some("audio") => {
                json!({"name":codec.name,"params":{"sample_rate":codec.clock_rate_hz,"channels":codec.channels,"payload_type":audio.payload_type}})
            }
            Some("video" | "screen") => {
                json!({"name":"vp8","params":{"sample_rate":90000,"channels":0,"payload_type":video.as_ref().ok_or_else(unsupported)?.payload_type}})
            }
            _ => return Err(unsupported()),
        };
        let direction = match stream["direction"].as_str() {
            Some("sendonly") => "recvonly",
            Some("recvonly") => "sendonly",
            Some("sendrecv") => "sendrecv",
            _ => return Err(unsupported()),
        };
        selected.push(
            json!({"id":stream["id"],"kind":stream["kind"],"direction":direction,"codec":codec}),
        );
    }
    let mut capabilities = json!({"audio_codecs":[{"name":codec.name,"params":{"sample_rate":codec.clock_rate_hz,"channels":codec.channels}}],"max_streams_per_connection":selected.len()});
    if av {
        capabilities["video_codecs"] =
            json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    }
    serde_json::from_value(
        json!({"by_participant":participant,"substrate":"websocket+webrtc",
        "capabilities":capabilities,"streams_answered":selected,
        "substrate_setup":{"kind":"websocket+webrtc","sdp":answer}}),
    )
    .map_err(|_| engine_error())
}

#[cfg(test)]
mod screen_profile_tests {
    use super::*;
    fn offer() -> serde_json::Value {
        json!({"streams_offered":[
            {"id":"audio-original","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]},
            {"id":"screen-original","kind":"screen","direction":"sendrecv","codec_preferences":["vp8"]}
        ],"substrate_setup":{"sdp":"v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=Owned screen fixture\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:audio\r\na=sendrecv\r\na=rtpmap:111 opus/48000/2\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:screen\r\na=sendrecv\r\na=rtpmap:96 VP8/90000\r\n"}})
    }
    #[test]
    fn screen_keeps_its_original_logical_kind_and_ids_in_the_answer() {
        let original = offer();
        rvoip_sip_core::types::sdp::SdpSession::from_str(
            original["substrate_setup"]["sdp"].as_str().unwrap(),
        )
        .expect("valid owned SDP fixture");
        validate_offer(&original, true).unwrap();
        let answer = selected_answer(
            "actor",
            &original,
            original["substrate_setup"]["sdp"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let answer = serde_json::to_value(answer).unwrap();
        assert_eq!(answer["streams_answered"][1]["id"], "screen-original");
        assert_eq!(answer["streams_answered"][1]["kind"], "screen");
        assert_eq!(
            answer["streams_answered"][1]["codec"]["params"]["payload_type"],
            96
        );
    }
    #[test]
    fn replacement_maps_two_directional_video_ids_to_one_actual_sdp_mline() {
        let mut original = offer();
        original["replacement_preparation"] = json!({"profile":"connect-replacement-media-v1","operation_record_id":"replacement-original"});
        original["streams_offered"][1] = json!({"id":"new-camera-send","kind":"video","direction":"sendonly","codec_preferences":["vp8"]});
        original["streams_offered"].as_array_mut().unwrap().push(json!({"id":"new-camera-receive","kind":"video","direction":"recvonly","codec_preferences":["vp8"]}));
        validate_offer(&original, true).unwrap();
        let answer = selected_answer(
            "actor",
            &original,
            original["substrate_setup"]["sdp"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let answer = serde_json::to_value(answer).unwrap();
        assert_eq!(answer["streams_answered"][1]["id"], "new-camera-send");
        assert_eq!(answer["streams_answered"][1]["direction"], "recvonly");
        assert_eq!(answer["streams_answered"][2]["id"], "new-camera-receive");
        assert_eq!(answer["streams_answered"][2]["direction"], "sendonly");
        assert_eq!(answer["capabilities"]["max_streams_per_connection"], 3);
        assert_eq!(
            answer["streams_answered"][1]["codec"],
            answer["streams_answered"][2]["codec"]
        );
        let mut duplicate = original.clone();
        duplicate["streams_offered"][2]["direction"] = json!("sendonly");
        assert!(validate_offer(&duplicate, true).is_err());
        let mut unscoped = original.clone();
        unscoped
            .as_object_mut()
            .unwrap()
            .remove("replacement_preparation");
        assert!(validate_offer(&unscoped, true).is_err());
        let mut crossed = original.clone();
        crossed["streams_offered"][2]["kind"] = json!("screen");
        assert!(validate_offer(&crossed, true).is_err());
        // Ordinary Screen negotiation remains available, but staged RTC
        // replacement currently has decoded Video readiness and mapping only.
        let screen = offer();
        validate_offer(&screen, true).unwrap();
        let mut replacement_screen = screen;
        replacement_screen["replacement_preparation"] = original["replacement_preparation"].clone();
        assert!(validate_offer(&replacement_screen, true).is_err());
        let mut directional_screen = original;
        directional_screen["streams_offered"][1]["kind"] = json!("screen");
        directional_screen["streams_offered"][2]["kind"] = json!("screen");
        assert!(validate_offer(&directional_screen, true).is_err());
    }
    #[test]
    fn screen_does_not_admit_camera_plus_screen_or_an_audio_only_host() {
        let mut original = offer();
        assert!(validate_offer(&original, false).is_err());
        original["streams_offered"][0]["kind"] = json!("video");
        assert!(validate_offer(&original, true).is_err());
        original["streams_offered"][0]["kind"] = json!("audio");
        original["streams_offered"][1]["direction"] = json!("sendonly");
        assert!(validate_offer(&original, true).is_err());
    }
}

pub(super) fn validate_offer_with_reserved(
    offer: &serde_json::Value,
    av: bool,
    original: Option<&connect_service::canonical_webrtc::ReservedReplacementVideo>,
) -> Result<()> {
    match original {
        Some(original) => reserved_video::validate_offer(offer, av, original),
        None => validate_offer(offer, av),
    }
}
pub(super) fn selected_answer_with_reserved(
    participant: &str,
    offer: &serde_json::Value,
    answer: &str,
    av: bool,
    original: Option<&connect_service::canonical_webrtc::ReservedReplacementVideo>,
) -> Result<ConnectionAnswer> {
    match original {
        Some(original) => reserved_video::selected_answer(participant, offer, answer, av, original),
        None => selected_answer(participant, offer, answer, av),
    }
}
