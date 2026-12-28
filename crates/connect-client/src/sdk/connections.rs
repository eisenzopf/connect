//! Native Connection operations and scoped observations never grant media authority.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    Inactive,
    Sendonly,
    Recvonly,
    Sendrecv,
}
impl Direction {
    pub(super) fn reverse(self) -> Self {
        match self {
            Self::Sendonly => Self::Recvonly,
            Self::Recvonly => Self::Sendonly,
            other => other,
        }
    }
}
#[derive(Clone, Debug)]
pub struct OfferedStream {
    pub id: StreamId,
    pub kind: Medium,
    pub direction: Direction,
    pub codecs: NonEmpty<String>,
}
/// Parameters confirmed on this physical peer; neither readiness nor a receipt.
#[derive(Clone, Debug)]
pub struct NegotiatedStream {
    pub id: StreamId,
    pub medium: Medium,
    /// Direction at this client, independently of the server's direction.
    pub direction: Direction,
    pub codec: Value,
    pub stream_local_id: Option<u16>,
}
#[derive(Clone, Debug)]
pub struct NativeNegotiation {
    /// Authenticated allocation provenance for explicitly selected video feedback.
    /// Absent entries have no feedback profile; capabilities alone do not select it.
    pub video_feedback: std::collections::BTreeMap<StreamId, NativeVideoFeedback>,
    pub source_clock: bool,
    pub stream_revision: StreamRevision,
    pub streams: Vec<NegotiatedStream>,
}
#[derive(Clone, Debug)]
pub struct ConnectionSnapshot {
    pub id: ConnectionId,
    pub conversation_id: ConversationId,
    pub session_id: SessionId,
    pub participant_id: ParticipantId,
    pub membership_epoch: u64,
    pub endpoint_id: EndpointId,
    pub device_id: DeviceId,
    pub generation: u64,
    pub revision: ConnectionRevision,
    /// Server-recorded committed control observation; never inferred from the
    /// resource revision and never a local physical media grant.
    pub stream_revision: Option<StreamRevision>,
    pub state: String,
    pub replaces: Option<ConnectionId>,
}
impl ConnectionSnapshot {
    pub(super) fn from_wire(
        v: connect_protocol::events::ConnectionState,
        cid: &ConversationId,
    ) -> Result<Self> {
        let fail = || Error::request(ErrorKind::Protocol, None, false);
        if v.generation == 0 || v.membership_epoch == 0 || v.stream_revision == Some(0) {
            return Err(fail());
        }
        Ok(Self {
            id: v.connection_id.parse().map_err(|_| fail())?,
            conversation_id: cid.clone(),
            session_id: v.session_id.parse().map_err(|_| fail())?,
            participant_id: v.participant_id.parse().map_err(|_| fail())?,
            membership_epoch: v.membership_epoch,
            endpoint_id: v.endpoint_id.parse().map_err(|_| fail())?,
            device_id: v.device_id.parse().map_err(|_| fail())?,
            generation: v.generation,
            revision: ConnectionRevision::try_from(v.revision).map_err(|_| fail())?,
            stream_revision: v
                .stream_revision
                .map(StreamRevision::try_from)
                .transpose()
                .map_err(|_| fail())?,
            state: v.state,
            replaces: v
                .replaces
                .map(|v| v.parse())
                .transpose()
                .map_err(|_| fail())?,
        })
    }
}
#[cfg(test)]
mod snapshot_tests {
    use super::*;
    #[test]
    fn current_control_revision_is_an_independent_bounded_server_observation() {
        let base = serde_json::json!({"connection_id":"connection","session_id":"session","participant_id":"participant","membership_epoch":1,"endpoint_id":"endpoint","device_id":"device","generation":1,"revision":9,"stream_revision":3,"state":"ready","replaces":null});
        let conversation = "room".parse().unwrap();
        let read = |value| {
            ConnectionSnapshot::from_wire(serde_json::from_value(value).unwrap(), &conversation)
        };
        let value = read(base.clone()).unwrap();
        assert_eq!(
            value.stream_revision,
            Some(StreamRevision::try_from(3_u64).unwrap())
        );
        assert_eq!(value.revision, ConnectionRevision::try_from(9_u64).unwrap());
        for revision in [
            serde_json::Value::Null,
            serde_json::json!(0),
            serde_json::json!(9007199254740992_u64),
        ] {
            let mut input = base.clone();
            input["stream_revision"] = revision.clone();
            let result = read(input);
            if revision.is_null() {
                assert_eq!(result.unwrap().stream_revision, None);
            } else {
                assert!(result.is_err());
            }
        }
    }
}
#[derive(Clone)]
pub struct Connection {
    client: Client,
    id: ConnectionId,
    session_id: SessionId,
    conversation_id: ConversationId,
    receipt_stream_revision: Option<StreamRevision>,
    prepared_consultation: Option<OperationRecordId>,
}
impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("id", &self.id)
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}
impl Connection {
    pub(super) fn client(&self) -> &Client {
        &self.client
    }
    pub(super) fn new(
        client: Client,
        id: ConnectionId,
        session_id: SessionId,
        conversation_id: ConversationId,
    ) -> Self {
        Self {
            client,
            id,
            session_id,
            conversation_id,
            receipt_stream_revision: None,
            prepared_consultation: None,
        }
    }
    pub fn id(&self) -> &ConnectionId {
        &self.id
    }
    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }
    pub fn conversation_id(&self) -> &ConversationId {
        &self.conversation_id
    }
    pub fn receipt_stream_revision(&self) -> Option<StreamRevision> {
        self.receipt_stream_revision
    }
    /// The private consultation that this device is ready for, still muted.
    /// Only the server's signed result of
    /// [`Session::answer_consultation`] sets it.
    pub fn prepared_consultation(&self) -> Option<&OperationRecordId> {
        self.prepared_consultation.as_ref()
    }
    pub async fn refresh(&self, options: RequestOptions) -> Result<ConnectionSnapshot> {
        let current = snapshot::read(&self.client, &self.conversation_id, options)
            .await?
            .connections
            .remove(&self.id)
            .ok_or_else(|| Error::request(ErrorKind::ReceiptUnavailable, None, false))?;
        if current.session_id != self.session_id {
            return Err(Error::request(ErrorKind::Protocol, None, false));
        }
        Ok(current)
    }
    /// Local confirmed parameters on this exact physical peer. Restored handles
    /// do not acquire another peer's hop handles or media permission.
    pub fn native_negotiation(&self) -> Result<Option<NativeNegotiation>> {
        self.client
            .shared
            .native_negotiation(&self.id, &self.session_id, &self.conversation_id)
    }
}
const PRIVATE_AUDIO: &str = "connect-private-audio-v1";
impl Session {
    pub fn connection_by_id(&self, id: ConnectionId) -> Connection {
        Connection::new(
            self.client().clone(),
            id,
            self.id().clone(),
            self.conversation_id().clone(),
        )
    }
    pub async fn offer_connection(
        &self,
        connection_id: ConnectionId,
        streams: NonEmpty<OfferedStream>,
        options: MutationOptions,
    ) -> Result<Operation<Connection>> {
        self.submit_offer(connection_id, streams, None, options)
            .await
    }
    /// Join the private consultation that names you, with a device of your own.
    ///
    /// `consultation` is the record of the agent's `session.consult`. It is a
    /// name, not a permission: the server lets only the consulted person in,
    /// and only while the consultation waits for them. `audio` is the one
    /// `Sendrecv` audio stream. The device stays muted until the server
    /// switches the call; see [`Connection::prepared_consultation`]. There is
    /// one answer to a consultation. If it fails, the consultation ends and the
    /// agent asks again.
    pub async fn answer_consultation(
        &self,
        connection_id: ConnectionId,
        consultation: OperationRecordId,
        audio: OfferedStream,
        options: MutationOptions,
    ) -> Result<Operation<Connection>> {
        if audio.kind != Medium::Audio || audio.direction != Direction::Sendrecv {
            return Err(Error::local(ErrorKind::Validation));
        }
        let streams = NonEmpty {
            first: audio,
            rest: Vec::new(),
        };
        self.submit_offer(connection_id, streams, Some(consultation), options)
            .await
    }
    async fn submit_offer(
        &self,
        connection_id: ConnectionId,
        streams: NonEmpty<OfferedStream>,
        consultation: Option<OperationRecordId>,
        options: MutationOptions,
    ) -> Result<Operation<Connection>> {
        let kind = self.client().operation_kinds().connection_offer;
        let key = OperationKey {
            operation_id: options.operation_id.clone(),
            command: kind.command.into(),
            scope: OperationScope {
                conversation_id: Some(self.conversation_id().clone()),
                session_id: Some(self.id().clone()),
                connection_id: Some(connection_id),
            },
        };
        let fail = |kind| Error::request(kind, Some(&key), false);
        let payload = offer_payload(streams, self.client().native_video_feedback)
            .map_err(|e| fail(e.kind))?;
        let mut payload =
            conversations::extend(payload, options.extensions).map_err(|e| fail(e.kind))?;
        // Markers belong to distinct, separately authorized transition workflows.
        if [
            "private_consultation",
            "handoff_preparation",
            "replacement_preparation",
            "replacement_media",
            "handoff_receipt_track",
            "webrtc_video_receive_reservation",
            "substrate_setup",
        ]
        .iter()
        .any(|p| payload.get(*p).is_some())
        {
            return Err(fail(ErrorKind::Validation));
        }
        if let Some(record) = consultation {
            payload["private_consultation"] =
                serde_json::json!({"profile": PRIVATE_AUDIO, "operation_record_id": record});
        }
        let mut scope = key.scope.command(Some(&key.operation_id));
        scope.expected_revision = Some(0);
        let batch = self
            .client()
            .shared
            .native_offer(payload, scope, Some(&key), options.request)
            .await?;
        if !matches!(
            batch.frames.last().map(|f| f.payload()),
            Some(crate::canonical::Payload::ConnectionAnswer(_))
        ) {
            check_batch(&batch, Some(&key))?;
        }
        Ok(Operation::new(
            self.client().clone(),
            OperationReference {
                key,
                kind,
                continuation: None,
            },
        ))
    }
}
pub(super) fn valid_scope(scope: &OperationScope) -> bool {
    scope.conversation_id.is_some() && scope.session_id.is_some() && scope.connection_id.is_some()
}
pub(super) fn decode(value: Value, client: &Client, key: &OperationKey) -> Result<Connection> {
    let fail = || Error::request(ErrorKind::Protocol, Some(key), true);
    let streams = value["streams"]
        .as_array()
        .filter(|s| !s.is_empty() && s.len() <= 32)
        .ok_or_else(fail)?;
    let mut ids = BTreeSet::new();
    for stream in streams {
        let id: StreamId = serde_json::from_value(stream.clone()).map_err(|_| fail())?;
        if !ids.insert(id) {
            return Err(fail());
        }
    }
    let revision = StreamRevision::try_from(
        value["stream_revision"]
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(fail)?,
    )
    .map_err(|_| fail())?;
    let mut result = Connection::new(
        client.clone(),
        key.scope.connection_id.clone().ok_or_else(fail)?,
        key.scope.session_id.clone().ok_or_else(fail)?,
        key.scope.conversation_id.clone().ok_or_else(fail)?,
    );
    result.receipt_stream_revision = Some(revision);
    if let Some(private) = value.get("private_consultation") {
        if private["profile"] != PRIVATE_AUDIO || private["prepared_muted"] != true {
            return Err(fail());
        }
        let record = private["operation_record_id"].as_str().ok_or_else(fail)?;
        result.prepared_consultation = Some(record.parse().map_err(|_| fail())?);
    }
    Ok(result)
}
pub(super) fn codec_name(value: &str) -> String {
    match value.to_ascii_lowercase().as_str() {
        "g.711-mu" => "pcmu".into(),
        "g.711-a" => "pcma".into(),
        other => other.into(),
    }
}
pub(super) fn codec_parameters(medium: Medium, name: &str) -> Option<Value> {
    use serde_json::json;
    let (rate, channels) = match (medium, name) {
        (Medium::Audio, "pcmu" | "pcma") => (8000, 1),
        (Medium::Audio, "opus") => (48000, 1),
        (Medium::Video | Medium::Screen, "vp8") => (90000, 0),
        (Medium::Data, "json" | "text" | "binary") => {
            return Some(json!({"reliability":"reliable_ordered"}))
        }
        _ => return None,
    };
    Some(json!({"sample_rate":rate,"channels":channels}))
}
fn offer_payload(streams: NonEmpty<OfferedStream>, video_feedback: bool) -> Result<Value> {
    use serde_json::json;
    let streams = streams.into_vec();
    let fail = |kind| Error::local(kind);
    if streams.len() > 32 {
        return Err(fail(ErrorKind::Validation));
    }
    let mut ids = BTreeSet::new();
    let (mut audio, mut video, mut data) = (Vec::new(), Vec::new(), Vec::new());
    let mut offered = Vec::new();
    for stream in streams {
        if !ids.insert(stream.id.clone()) || stream.direction == Direction::Inactive {
            return Err(fail(ErrorKind::Validation));
        }
        let codecs = stream.codecs.into_vec();
        if codecs.len() > 32 {
            return Err(fail(ErrorKind::Validation));
        }
        let mut names = BTreeSet::new();
        let mut supported = false;
        for codec in &codecs {
            if codec.is_empty()
                || codec.len() > 64
                || !codec
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._/".contains(&b))
                || !names.insert(codec_name(codec))
            {
                return Err(fail(ErrorKind::Validation));
            }
            let name = codec_name(codec);
            if let Some(params) = codec_parameters(stream.kind, &name) {
                supported = true;
                let entry = json!({"name":name,"params":params});
                let list = match stream.kind {
                    Medium::Audio => &mut audio,
                    Medium::Video | Medium::Screen => &mut video,
                    Medium::Data => {
                        if !data.contains(&json!(name)) {
                            data.push(json!(name));
                        }
                        continue;
                    }
                };
                if !list.contains(&entry) {
                    list.push(entry);
                }
            }
        }
        if !supported {
            return Err(fail(ErrorKind::Unsupported));
        }
        offered.push(json!({"id":stream.id,"kind":stream.kind,"direction":stream.direction,"codec_preferences":codecs}));
    }
    let mut payload = json!({"substrate":"quic","capabilities":{"audio_codecs":audio,"video_codecs":video,"data_protocols":data,"max_streams_per_connection":32,"identity_assurance_offered":"identified","source_clock":"rtcp-sr-sdes/1"},"streams_offered":offered});
    if video_feedback {
        payload["capabilities"]["video_feedback"] = json!(video_feedback::PROFILE);
    }
    Ok(payload)
}

#[cfg(test)]
mod feedback_offer_tests {
    use super::*;
    #[test]
    fn video_feedback_offer_is_explicit_and_preserves_the_source_clock_and_streams() {
        let streams = || NonEmpty {
            first: OfferedStream {
                id: "camera".parse().unwrap(),
                kind: Medium::Video,
                direction: Direction::Sendonly,
                codecs: NonEmpty {
                    first: "vp8".into(),
                    rest: vec![],
                },
            },
            rest: vec![],
        };
        let ordinary = offer_payload(streams(), false).unwrap();
        assert!(ordinary["capabilities"].get("video_feedback").is_none());
        let selected = offer_payload(streams(), true).unwrap();
        assert_eq!(
            selected["capabilities"]["video_feedback"],
            video_feedback::PROFILE
        );
        assert_eq!(selected["capabilities"]["source_clock"], "rtcp-sr-sdes/1");
        assert_eq!(selected["streams_offered"], ordinary["streams_offered"]);
    }
}
