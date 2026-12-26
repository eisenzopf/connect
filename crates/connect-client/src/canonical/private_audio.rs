//! Signed audio negotiation and its owned physical QUIC peer.
use super::*;
use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};

/// Owns the exact client that negotiated the server-confirmed audio purpose.
/// It cannot be constructed from a Connection ID, answer, or another peer's
/// operation result. This profile carries mono PCMU at8kHz in20ms frames.
pub(crate) struct NativeAudioPeer {
    pub(super) client: CanonicalClient,
    pub(super) handle: u16,
    pub(super) stream_revision: u64,
    sequence: u32,
    started: tokio::time::Instant,
    clock: crate::audio_clock::AudioClock,
    pub(crate) scope: CommandScope,
}
impl NativeAudioPeer {
    // Controlled post-auth QUIC tests isolate subscription response custody;
    // production peers still come only from the actual signed negotiation.
    #[cfg(test)]
    pub(in crate::canonical) fn for_controlled_subscription_test(
        client: CanonicalClient,
        scope: CommandScope,
    ) -> Self {
        Self {
            client,
            handle: 7,
            stream_revision: 4,
            sequence: 0,
            started: tokio::time::Instant::now(),
            clock: Default::default(),
            scope,
        }
    }
    pub(super) async fn send_dtmf(
        &mut self,
        operation_id: &str,
        expected_revision: Option<u64>,
        digits: &str,
        duration_ms: u32,
        method: &str,
    ) -> Result<payloads::OperationUpdated> {
        let mut scope = self.scope.clone();
        scope.operation_id = Some(operation_id.into());
        // Retry identity is caller-owned. Never substitute a newer local
        // stream revision into an earlier logical signal.
        scope.expected_revision = expected_revision;
        self.client
            .send_native_dtmf(scope, digits, duration_ms, method)
            .await
    }
    pub fn connection_id(&self) -> &str {
        self.scope.connection_id.as_deref().unwrap_or("")
    }
    pub fn send_pcmu(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() != 160 {
            return Err(ClientError::Protocol);
        }
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: self.handle,
            seq: self.sequence,
            rtp: RtpMediaPayload {
                payload: bytes.to_vec().into(),
                payload_type: 0,
                sequence_number: self.sequence as u16,
                timestamp: self.clock.stamp(self.started.elapsed()),
                ssrc: 0x6370_7601,
            },
        })
        .map_err(|_| ClientError::Protocol)?;
        self.client.send_native_media_datagram(&packet)?;
        self.sequence = self.sequence.wrapping_add(1);
        Ok(())
    }
    /// Atomic datagram reception remains cancellation-safe. The bridge never
    /// cancels a partially read signed signaling frame to service audio.
    pub async fn receive_pcmu(&mut self) -> Result<Vec<u8>> {
        // Clock-only metadata cannot restart the caller's original read deadline.
        let until = tokio::time::Instant::now() + self.client.deadline;
        loop {
            if tokio::time::Instant::now() >= until {
                return Err(ClientError::Timeout);
            }
            let bytes = tokio::time::timeout_at(until, self.client.receive_native_media_datagram())
                .await
                .map_err(|_| ClientError::Timeout)??;
            match observe_native_media_datagram(&bytes).map_err(|_| ClientError::Protocol)? {
                ObservedNativeMediaDatagram::Clock(clock) => {
                    if clock.stream_local_id != self.handle {
                        return Err(ClientError::Protocol);
                    }
                    // This audio-only profile does not use AV presentation clocks.
                    // A report is metadata, never a PCM frame or readiness signal.
                }
                ObservedNativeMediaDatagram::Rtp(packet) => {
                    let rtp = packet.rtp.packet();
                    if packet.stream_local_id != self.handle
                        || rtp.header.payload_type != 0
                        || rtp.payload.len() != 160
                    {
                        return Err(ClientError::Protocol);
                    }
                    return Ok(rtp.payload.to_vec());
                }
            }
        }
    }
    pub fn close(&self) {
        self.client.close();
    }
    pub async fn shutdown(self) -> Result<()> {
        self.client.shutdown().await
    }
}
pub struct PrivateNativeAudio {
    peer: NativeAudioPeer,
    context_record: String,
}
impl PrivateNativeAudio {
    pub fn step_up_required(&self) -> Option<&str> {
        self.peer.client.step_up_required()
    }

    /// Complete this peer's pending signed challenge with explicit consent or
    /// task authority. The server resumes its original logical mutation.
    pub async fn complete_step_up(&mut self, credential: String) -> Result<StepUpCompletion> {
        self.peer.client.complete_step_up(credential).await
    }
    pub async fn complete_step_up_with_cancel(
        &mut self,
        credential: String,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<StepUpCompletion> {
        self.peer
            .client
            .complete_step_up_with_cancel(credential, cancellation)
            .await
    }

    /// Refresh this physical peer with an explicit successor credential. The
    /// original signaling reader and its queued observations remain owned.
    pub async fn refresh_credential(
        &mut self,
        credential: String,
    ) -> Result<CanonicalAuthentication> {
        self.peer.client.refresh_credential(credential).await
    }
    pub async fn refresh_credential_with_cancel(
        &mut self,
        credential: String,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<CanonicalAuthentication> {
        self.peer
            .client
            .refresh_credential_with_cancel(credential, cancellation)
            .await
    }

    /// Submit on this exact physical peer. Preserve the original operation ID
    /// and optional revision after uncertainty; reconcile local writer outcomes.
    pub async fn send_dtmf(
        &mut self,
        operation_id: &str,
        expected_revision: Option<u64>,
        digits: &str,
        duration_ms: u32,
        method: &str,
    ) -> Result<payloads::OperationUpdated> {
        self.peer
            .send_dtmf(operation_id, expected_revision, digits, duration_ms, method)
            .await
    }
    pub fn context_record_id(&self) -> &str {
        &self.context_record
    }
    pub fn connection_id(&self) -> &str {
        self.peer.connection_id()
    }
    pub fn send_pcmu(&mut self, bytes: &[u8]) -> Result<()> {
        self.peer.send_pcmu(bytes)
    }
    pub async fn receive_pcmu(&mut self) -> Result<Vec<u8>> {
        self.peer.receive_pcmu().await
    }
    /// Receive verified retained signaling without taking over its wire reader.
    pub async fn receive_signaling(&mut self) -> Result<Envelope> {
        self.peer.client.receive().await
    }
    pub fn close(&self) {
        self.peer.close();
    }
    pub async fn shutdown(self) -> Result<()> {
        self.peer.shutdown().await
    }
}
/// The signed operation hint carries no readiness authority. Latch its
/// revision even if it arrived while the original status reply was in flight.
pub(super) struct Progress {
    operation: String,
    conversation: String,
    session: String,
    connection: String,
    revision: u64,
    consumed: u64,
    original: Option<String>,
}

impl Progress {
    pub(super) fn observe(&mut self, frame: &Envelope) {
        let payload = &frame.original()["payload"];
        if frame.kind() == "operation.updated"
            && frame.scope(Scope::Reply).is_none()
            && frame.scope(Scope::Operation) == Some(self.operation.as_str())
            && payload["operation_id"].as_str() == Some(self.operation.as_str())
            && payload
                .get("command_type")
                .is_none_or(|v| v == "connection.offer")
            && payload.get("expected_revision").is_none_or(|v| v == 0)
            && self.original.as_deref().is_none_or(|id| {
                payload
                    .get("record_id")
                    .is_none_or(|v| v.as_str() == Some(id))
            })
            && frame
                .scope(Scope::Conversation)
                .is_none_or(|v| v == self.conversation)
            && frame
                .scope(Scope::Session)
                .is_none_or(|v| v == self.session)
            && frame
                .scope(Scope::Connection)
                .is_none_or(|v| v == self.connection)
        {
            self.revision = self.revision.max(payload["revision"].as_u64().unwrap_or(0));
        }
    }
    fn pending(&self, revision: u64) -> bool {
        self.revision > revision.max(self.consumed)
    }
    fn consume(&mut self) {
        self.consumed = self.revision;
    }
}

pub(crate) enum AudioPreparation {
    Public,
    Consultation(String),
    Handoff,
}
impl AudioPreparation {
    fn matches(&self, value: &Value, muted: bool) -> bool {
        let (field, mut marker) = match self {
            Self::Public => {
                return value.get("private_consultation").is_none()
                    && value.get("handoff_preparation").is_none()
            }
            Self::Consultation(record) => (
                "private_consultation",
                json!({"profile":"connect-private-audio-v1","operation_record_id":record}),
            ),
            Self::Handoff => (
                "handoff_preparation",
                json!({"profile":"connect-handoff-preparation-v1"}),
            ),
        };
        if muted {
            marker["prepared_muted"] = json!(true);
        }
        value[field] == marker
            && value
                .get(if field == "private_consultation" {
                    "handoff_preparation"
                } else {
                    "private_consultation"
                })
                .is_none()
    }

    fn confirms(&self, result: &Value, stream: &Value) -> bool {
        self.matches(result, true)
            && result["streams"] == json!([stream])
            && result["stream_revision"].as_u64().is_some_and(|r| r > 0)
            && result.get("replacement_preparation").is_none()
    }
}
impl CanonicalClient {
    /// This consumes a fresh physical peer. The caller first registers the full
    /// invitation with its server coordinator. A signed final result confirming
    /// muted/quarantined preparation is mandatory before returning any audio IO.
    pub async fn prepare_private_native_audio(
        self,
        scope: CommandScope,
        context_record: &str,
        offer: Value,
    ) -> Result<PrivateNativeAudio> {
        let (peer, _) = self
            .prepare_owned_native_audio(
                scope,
                AudioPreparation::Consultation(context_record.into()),
                offer,
            )
            .await?;
        Ok(PrivateNativeAudio {
            peer,
            context_record: context_record.into(),
        })
    }
    /// The next frame of this audio offer: a reply to it, or the server's own
    /// offer for the same operation and Connection. Everything else is news for
    /// the application, such as the answer to an invitation. It stays readable
    /// and cannot prolong the wait.
    async fn receive_audio_reply(&mut self, id: &str, scope: &CommandScope) -> Result<Envelope> {
        let deadline = tokio::time::Instant::now() + self.deadline;
        loop {
            let frame = tokio::time::timeout_at(deadline, self.receive_wire())
                .await
                .map_err(|_| ClientError::Timeout)??;
            if matches!(frame.kind(), "auth.bye" | "identity.assurance-changed") {
                self.queue_event(frame)?;
                return Err(ClientError::Transport);
            }
            let callback = frame.kind() == "connection.offer"
                && frame.scope(Scope::Operation) == scope.operation_id.as_deref()
                && frame.scope(Scope::Connection) == scope.connection_id.as_deref();
            if callback || super::exchange::reply_to(&frame) == Some(id) {
                return Ok(frame);
            }
            self.queue_event(frame)?;
        }
    }
    pub(crate) async fn prepare_owned_native_audio(
        mut self,
        scope: CommandScope,
        preparation: AudioPreparation,
        offer: Value,
    ) -> Result<(NativeAudioPeer, String)> {
        if !preparation.matches(&offer, false)
            || offer["substrate"] != "quic"
            || [
                "replacement_preparation",
                "replacement_media",
                "handoff_receipt_track",
                "webrtc_video_receive_reservation",
                "substrate_setup",
            ]
            .iter()
            .any(|field| offer.get(*field).is_some())
            || scope.conversation_id.is_none()
            || scope.session_id.is_none()
            || scope.expected_revision != Some(0)
            || scope.connection_id.is_none()
            || scope.operation_id.is_none()
            || offer["streams_offered"].as_array().is_none_or(|s| {
                s.len() != 1
                    || s[0]["kind"] != "audio"
                    || s[0]["direction"] != "sendrecv"
                    || s[0]["codec_preferences"] != json!(["g.711-mu"])
            })
        {
            return Err(ClientError::Protocol);
        }
        let id = self
            .send_value("connection.offer", offer.clone(), scope.clone())
            .await?;
        let mut handle = None;
        let mut prepared_setup = None;
        loop {
            let response = self.receive_audio_reply(&id, &scope).await?;
            for (key, expected) in [
                ("cid", scope.conversation_id.as_deref()),
                ("sid", scope.session_id.as_deref()),
                ("connid", scope.connection_id.as_deref()),
                ("operation_id", scope.operation_id.as_deref()),
            ] {
                if response.original().get(key).and_then(Value::as_str) != expected {
                    return Err(ClientError::Protocol);
                }
            }
            let p = &response.original()["payload"];
            match response.kind() {
                "connection.answer"
                    if response.original()["in_reply_to"] == id && handle.is_none() =>
                {
                    let streams = p["substrate_setup"]["streams"]
                        .as_array()
                        .ok_or(ClientError::Protocol)?;
                    if streams.len() != 1
                        || streams[0]["kind"] != "audio"
                        || streams[0]["codec"]["name"] != "pcmu"
                        || streams[0]["codec"]["params"]["payload_type"] != 0
                        || streams[0]["codec"]["params"]["sample_rate"] != 8000
                        || streams[0]["codec"]["params"]["channels"] != 1
                        || streams[0]["direction"] != "sendrecv"
                        || streams[0]["strm_id"] != offer["streams_offered"][0]["id"]
                    {
                        return Err(ClientError::Protocol);
                    }
                    prepared_setup = Some(p["substrate_setup"].clone());
                    handle = Some(
                        u16::try_from(
                            streams[0]["stream_local_id"]
                                .as_u64()
                                .ok_or(ClientError::Protocol)?,
                        )
                        .map_err(|_| ClientError::Protocol)?,
                    );
                }
                "connection.offer" if handle.is_some() => {
                    let streams = p["substrate_setup"]["streams"]
                        .as_array()
                        .ok_or(ClientError::Protocol)?;
                    if streams.len() != 1
                        || prepared_setup.as_ref() != Some(&p["substrate_setup"])
                        || streams[0]["stream_local_id"].as_u64() != handle.map(u64::from)
                    {
                        return Err(ClientError::Protocol);
                    }
                    let answered=streams.iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":"sendrecv","codec":s["codec"]})).collect::<Vec<_>>();
                    let answer=serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":offer["capabilities"],"streams_answered":answered,"substrate_setup":p["substrate_setup"]})).map_err(|_|ClientError::Protocol)?;
                    self.answer_connection_offer(&response, answer, &scope)
                        .await?;
                    break;
                }
                _ => return Err(ClientError::Protocol),
            }
        }
        // A native offer ends with its actual answer, without an invented final
        // ACK. Query the signed durable result separately after confirmation.
        self.own_signaling()?;
        let deadline = tokio::time::Instant::now() + self.deadline;
        self.offer_progress = Some(Progress {
            operation: scope.operation_id.clone().ok_or(ClientError::Protocol)?,
            conversation: scope.conversation_id.clone().ok_or(ClientError::Protocol)?,
            session: scope.session_id.clone().ok_or(ClientError::Protocol)?,
            connection: scope.connection_id.clone().ok_or(ClientError::Protocol)?,
            revision: 0,
            consumed: 0,
            original: None,
        });
        let mut observed = 0;
        let mut final_read = false;
        loop {
            let status = self
                .operation_get(
                    scope.operation_id.as_deref().ok_or(ClientError::Protocol)?,
                    CommandScope {
                        conversation_id: scope.conversation_id.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            let revision = status.revision;
            let value = serde_json::to_value(status).map_err(|_| ClientError::Protocol)?;
            if revision < observed
                || value["operation_id"].as_str() != scope.operation_id.as_deref()
                || value["command_type"] != "connection.offer"
                || value["expected_revision"].as_u64() != scope.expected_revision
                || value["conversation_id"]
                    .as_str()
                    .is_some_and(|v| Some(v) != scope.conversation_id.as_deref())
                || value["session_id"]
                    .as_str()
                    .is_some_and(|v| Some(v) != scope.session_id.as_deref())
                || value["connection_id"]
                    .as_str()
                    .is_some_and(|v| Some(v) != scope.connection_id.as_deref())
            {
                return Err(ClientError::Protocol);
            }
            let record = value["record_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or(ClientError::Protocol)?;
            let progress = self.offer_progress.as_mut().ok_or(ClientError::Protocol)?;
            if progress.original.as_deref().is_some_and(|v| v != record) {
                return Err(ClientError::Protocol);
            }
            progress.original.get_or_insert_with(|| record.to_owned());
            observed = revision;
            if value["state"] == "completed" {
                if !preparation.confirms(&value["result"], &offer["streams_offered"][0]["id"])
                    || !value["problem"].is_null()
                    || revision == 0
                {
                    return Err(ClientError::Protocol);
                }
                let policy_record = record.to_owned();
                self.offer_progress = None;
                return Ok((
                    NativeAudioPeer {
                        client: self,
                        handle: handle.filter(|h| *h != 0).ok_or(ClientError::Protocol)?,
                        stream_revision: value["result"]["stream_revision"]
                            .as_u64()
                            .filter(|r| *r > 0)
                            .ok_or(ClientError::Protocol)?,
                        sequence: 0,
                        started: tokio::time::Instant::now(),
                        clock: Default::default(),
                        scope,
                    },
                    policy_record,
                ));
            }
            if !matches!(
                value["state"].as_str(),
                Some("accepted" | "preparing" | "ready" | "committing")
            ) || final_read
            {
                return Err(ClientError::Protocol);
            }
            // Only the owned reader consumes raw frames. Timing out this
            // inbox wait leaves the verified stream intact for one final
            // authoritative read if an advisory notice was lost.
            while self
                .offer_progress
                .as_ref()
                .is_some_and(|p| !p.pending(revision))
            {
                if tokio::time::Instant::now() >= deadline {
                    final_read = true;
                    break;
                }
                let reader = self.owned_signaling.as_ref().ok_or(ClientError::Protocol)?;
                match tokio::time::timeout_at(deadline, reader.receive()).await {
                    Ok(Ok(frame)) => self.queue_event(frame)?,
                    Ok(Err(error)) => return Err(error),
                    Err(_) => {
                        final_read = true;
                        break;
                    }
                }
            }
            if let Some(progress) = self.offer_progress.as_mut() {
                progress.consume();
            }
            final_read |= tokio::time::Instant::now() >= deadline;
        }
    }
}

#[cfg(test)]
mod clock_read_tests {
    use super::*;
    use crate::canonical::tests::{controlled, native_media::Traffic, Fault};
    #[test]
    fn private_and_handoff_confirmation_require_the_original_muted_stream_only() {
        let stream = json!("voice");
        for (purpose, field, marker, other) in [
            (
                AudioPreparation::Handoff,
                "handoff_preparation",
                json!({"profile":"connect-handoff-preparation-v1"}),
                "private_consultation",
            ),
            (
                AudioPreparation::Consultation("consult".into()),
                "private_consultation",
                json!({"profile":"connect-private-audio-v1","operation_record_id":"consult"}),
                "handoff_preparation",
            ),
        ] {
            let mut value = json!({(field):marker,"stream_revision":1,"streams":["voice"]});
            assert!(purpose.matches(&value, false));
            assert!(!purpose.confirms(&value, &stream));
            value[field]["prepared_muted"] = json!(true);
            assert!(!purpose.matches(&value, false));
            assert!(purpose.confirms(&value, &stream));
            assert!(!purpose.confirms(&value, &json!("other")));
            assert!(!AudioPreparation::Public.confirms(&value, &stream));
            let mut crossed = value.clone();
            crossed[field]["operation_record_id"] = json!("other");
            assert!(!purpose.confirms(&crossed, &stream));
            for extra in [other, "replacement_preparation"] {
                let mut mixed = value.clone();
                mixed[extra] = json!({});
                assert!(!purpose.confirms(&mixed, &stream));
            }
        }
    }

    #[test]
    fn only_a_correlated_unsolicited_notice_can_advance_the_preparation_wait() {
        let notice = |operation: &str, revision: u64, reply: bool| {
            let mut value = json!({
                "v":2, "type":"operation.updated", "id":"notice", "ts":chrono::Utc::now(),
                "operation_id":operation,
                "payload":{"operation_id":operation, "state":"preparing","revision":revision}
            });
            if reply {
                value["in_reply_to"] = json!("query");
            }
            Envelope::from_value(value).unwrap()
        };
        let mut progress = Progress {
            operation: "prepare".into(),
            conversation: "room".into(),
            session: "session".into(),
            connection: "candidate".into(),
            revision: 0,
            consumed: 0,
            original: None,
        };
        progress.observe(&notice("foreign", 10, false));
        progress.observe(&notice("prepare", 2, true));
        assert_eq!(progress.revision, 0);
        progress.observe(&notice("prepare", 4, false));
        progress.observe(&notice("prepare", 3, false));
        assert_eq!(progress.revision, 4);
        assert!(progress.pending(3));
        progress.consume();
        progress.observe(&notice("prepare", 4, false));
        assert!(
            !progress.pending(3),
            "a repeated hint must not spin the status reader"
        );
        progress.original = Some("original".into());
        // Cross one field at a time on a schema-valid notice. A replacement
        // notice requires both the original record and expected revision.
        let mut correlated = notice("prepare", 5, false).original().clone();
        correlated["payload"]["record_id"] = json!("original");
        correlated["payload"]["command_type"] = json!("connection.offer");
        correlated["payload"]["expected_revision"] = json!(0);
        for (field, invalid) in [
            ("record_id", json!("other")),
            ("command_type", json!("connection.replace")),
            ("expected_revision", json!(1)),
        ] {
            let mut crossed = correlated.clone();
            crossed["payload"][field] = invalid;
            progress.observe(&Envelope::from_value(crossed).unwrap());
            assert!(!progress.pending(4), "{field}");
        }
        for field in ["cid", "sid", "connid"] {
            let mut crossed = notice("prepare", 5, false).original().clone();
            crossed["cid"] = json!("room");
            crossed["sid"] = json!("session");
            crossed["connid"] = json!("candidate");
            crossed[field] = json!("elsewhere");
            progress.observe(&Envelope::from_value(crossed).unwrap());
            assert!(!progress.pending(3), "crossed {field}");
        }
        progress.observe(&Envelope::from_value(correlated).unwrap());
        assert!(progress.pending(4));
        assert!(!progress.pending(5));
        progress.consume();
        progress.observe(&notice("prepare", 6, false));
        assert!(progress.pending(5));
    }

    async fn peer(traffic: Traffic) -> (NativeAudioPeer, tokio::task::JoinHandle<()>) {
        let (mut client, server, ready) = controlled(Fault::NativeDatagrams(traffic)).await;
        client
            .operation_get(
                "op_probe",
                CommandScope {
                    conversation_id: Some("conv_one".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), ready.notified())
            .await
            .unwrap();
        client.deadline = Duration::from_millis(80);
        (
            NativeAudioPeer {
                client,
                handle: 7,
                stream_revision: 1,
                sequence: 0,
                started: tokio::time::Instant::now(),
                clock: Default::default(),
                scope: CommandScope::default(),
            },
            server,
        )
    }
    #[tokio::test]
    async fn native_pcmu_clock_metadata_is_separate_and_foreign_handles_still_refuse() {
        for traffic in [Traffic::ClockThenPcm, Traffic::ForeignClock] {
            let (mut peer, server) = peer(traffic).await;
            let result = peer.receive_pcmu().await;
            let still_open = !peer.client.closed.load(Ordering::Acquire)
                && peer.client.connection.close_reason().is_none();
            peer.close();
            tokio::time::timeout(Duration::from_secs(3), server)
                .await
                .unwrap()
                .unwrap();
            assert!(still_open);
            if matches!(traffic, Traffic::ClockThenPcm) {
                assert_eq!(result.unwrap(), vec![0x7f; 160]);
            } else {
                assert!(matches!(result, Err(ClientError::Protocol)));
            }
        }
    }
    #[tokio::test]
    async fn continuing_clock_only_traffic_cannot_extend_the_original_pcmu_read_deadline() {
        let (mut peer, server) = peer(Traffic::ClockOnly).await;
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_millis(300), peer.receive_pcmu()).await;
        let elapsed = started.elapsed();
        let still_open = !peer.client.closed.load(Ordering::Acquire)
            && peer.client.connection.close_reason().is_none();
        peer.close();
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Ok(Err(ClientError::Timeout))));
        assert!(elapsed < Duration::from_millis(250));
        assert!(still_open);
    }
}
