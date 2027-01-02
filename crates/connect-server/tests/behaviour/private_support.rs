//! One consulted person, and the private consultation and handoff commands that
//! two ordinary QUIC callers give a real server.
use super::canonical_listener_fixture::*;
use super::replace_support::{
    self, control, http_as, pcmu_capabilities, wait_state, Call, SESSION,
};
use super::*;

pub(crate) const PRIMARY: &str = "codec-target";
pub(crate) const REMOTE: &str = "codec-source";

pub(crate) type Arrivals = Arc<Mutex<Vec<(Instant, u8)>>>;

pub(crate) fn listen(client: &CanonicalClient) -> Arrivals {
    let heard = Arrivals::default();
    let mut reader = client.claim_native_datagrams().unwrap();
    let sink = heard.clone();
    tokio::spawn(async move {
        loop {
            let bytes = match reader.receive().await {
                Ok(bytes) => bytes,
                Err(connect_client::ClientError::Timeout) => continue,
                Err(_) => return,
            };
            if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) =
                observe_native_media_datagram(&bytes)
            {
                let payload = packet.rtp.into_packet().payload;
                if let Some(mark) = payload.first() {
                    sink.lock().unwrap().push((Instant::now(), *mark));
                }
            }
        }
    });
    heard
}
pub(crate) fn of(heard: &Arrivals, mark: u8) -> Vec<Instant> {
    let all = heard.lock().unwrap();
    all.iter().filter(|a| a.1 == mark).map(|a| a.0).collect()
}
pub(crate) fn packet(handle: u16, sequence: u32, mark: u8) -> Vec<u8> {
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: sequence,
        rtp: RtpMediaPayload {
            payload: vec![mark; 160].into(),
            payload_type: 0,
            sequence_number: sequence as u16,
            timestamp: sequence.wrapping_mul(160),
            ssrc: u32::from(mark & 0x0f) + 0x0500_0000,
        },
    })
    .unwrap()
    .to_vec()
}
/// One sender every 20 ms until dropped. A refused send is not a failure: a
/// demoted speaker may lose its sending side at any moment.
pub(crate) async fn speaker(
    client: &CanonicalClient,
    handle: u16,
    mark: &AtomicU8,
    epoch: Instant,
) {
    counted_speaker(client, handle, mark, epoch, &Default::default()).await;
}
/// The same, and counts the packets that were handed to the connection.
pub(crate) async fn counted_speaker(
    client: &CanonicalClient,
    handle: u16,
    mark: &AtomicU8,
    epoch: Instant,
    sent: &std::sync::atomic::AtomicU64,
) {
    let mut tick = tokio::time::interval_at(epoch, Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let at = tick.tick().await;
        let sequence = (at.duration_since(epoch).as_millis() / 20) as u32 + 1;
        let packet = packet(handle, sequence, mark.load(Ordering::Acquire));
        if client.send_native_media_datagram(&packet).is_ok() {
            sent.fetch_add(1, Ordering::AcqRel);
        }
    }
}
/// The longest silence in a window, counting silence up to its end.
pub(crate) fn longest_gap(heard: &[Instant], from: Instant, until: Instant) -> Duration {
    let inside = heard.iter().copied().filter(|at| *at > from && *at < until);
    let (mut last, mut longest) = (from, Duration::ZERO);
    for at in inside.chain([until]) {
        longest = longest.max(at.duration_since(last));
        last = at;
    }
    longest
}
pub(crate) async fn heard_at_least(
    heard: &Arrivals,
    mark: u8,
    count: usize,
    within: Duration,
    what: &str,
) {
    let until = Instant::now() + within;
    while of(heard, mark).len() < count {
        assert!(Instant::now() < until, "{what}: {}", of(heard, mark).len());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
pub(crate) fn request(cid: &str, operation: &str, revision: u64, action: Action) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    }
}

/// What the agent (primary) needs to consult a person who has joined the
/// Session without any media of their own.
pub(crate) struct Desk {
    pub(crate) primary: String,
    pub(crate) target: String,
    pub(crate) identity: String,
    pub(crate) config: CanonicalClientConfig,
    pub(crate) endpoint: String,
    pub(crate) key: String,
    pub(crate) controller: connect_client::canonical::CanonicalHttpClient,
    /// The agent's own connection, from which they ask.
    pub(crate) from: String,
}
/// A consulted person's leg that the server has answered, and that the person
/// has not. It is muted, and the consultation waits for it.
pub(crate) struct Offered {
    consult: TransitionCommand,
    pub(crate) record: String,
    pub(crate) connection: String,
    handle: u16,
    operation: String,
    callback: rvoip_uctp::v2::Envelope,
    scope: connect_client::canonical::CommandScope,
}
/// A private consultation that waits for the person it names.
#[allow(dead_code)]
pub(crate) struct Asked {
    pub(crate) consult: TransitionCommand,
    pub(crate) record: String,
}
/// One private connection admitted for one consultation.
pub(crate) struct Leg {
    pub(crate) consult: TransitionCommand,
    pub(crate) record: String,
    pub(crate) connection: String,
    pub(crate) handle: u16,
    pub(crate) policy: Value,
}

/// One duplex audio stream for the consultation that `record` names.
pub(crate) fn private_offer(record: &str) -> Value {
    json!({"substrate":"quic","capabilities":pcmu_capabilities(),
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":record},
        "streams_offered":[{"id":"private-voice","kind":"audio","direction":"sendrecv",
            "codec_preferences":["g.711-mu"]}]})
}
/// Send an offer for a new connection, and read the first word about it.
pub(crate) async fn send_offer(
    cid: &str,
    client: &mut CanonicalClient,
    connection: &str,
    offer: Value,
) -> rvoip_uctp::v2::Envelope {
    let operation = format!("offer-{connection}");
    let mut scope = replace_support::scope(cid, Some(connection), Some(&operation));
    scope.expected_revision = Some(0);
    client
        .send_value("connection.offer", offer, scope)
        .await
        .unwrap();
    control(client).await.unwrap()
}

impl Offered {
    /// The consulted person's device accepts, whatever became of the request.
    pub(crate) async fn answer(
        &self,
        candidate: &mut CanonicalClient,
    ) -> connect_client::Result<String> {
        let reply = replace_support::answer_for(&self.callback, &pcmu_capabilities());
        let reply = serde_json::from_value(reply).unwrap();
        candidate
            .answer_connection_offer(&self.callback, reply, &self.scope)
            .await
    }
}

impl Desk {
    /// The desk, and the consulted person's own connected device.
    pub(crate) async fn new(call: &mut Call) -> (Self, CanonicalClient) {
        Self::with(call, IdentityKind::Human).await
    }
    /// The same with a consultant of another kind.
    pub(crate) async fn with(call: &mut Call, kind: IdentityKind) -> (Self, CanonicalClient) {
        Self::invited(call, kind, "voice").await
    }
    /// The same in a Session of another medium, such as one with pictures.
    pub(crate) async fn invited(
        call: &mut Call,
        kind: IdentityKind,
        medium: &str,
    ) -> (Self, CanonicalClient) {
        let member_kind = kind.as_str();
        let (media, capabilities) = if medium == "voice" {
            (vec!["audio".to_owned()], json!({"audio":["g.711-mu"]}))
        } else {
            let both = json!({"audio":["g.711-mu"],"video":["vp8"]});
            (vec!["audio".to_owned(), "video".to_owned()], both)
        };
        let cid = call.cid.clone();
        let store = call.f.server.store.clone();
        let admin = store.authenticate(&call.f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Identity { identity_id, .. } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: "consultant-identity".into(),
                    alias: "consultant".into(),
                    kind: kind,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("identity outcome")
        };
        let before = call
            .old
            .list_conversations(Default::default())
            .await
            .unwrap()
            .conversations
            .into_iter()
            .find(|room| room.id == cid)
            .unwrap();
        let member = |identity: &str| {
            before
                .participants
                .iter()
                .find(|p| p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        };
        let primary = member(&call.f.client.identity_id);
        let added = call
            .old
            .participant_change(
                &cid,
                "add-consultant",
                Some(before.revision),
                serde_json::from_value(json!({"type":"conversation.participant.add",
                    "payload":{"identity_id":identity_id,"kind":member_kind,"role":"consultant"}}))
                .unwrap(),
            )
            .await
            .unwrap();
        let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
        else {
            panic!("membership outcome")
        };
        let target = participant.participant_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "session.handoff".into(),
            "connection.end".into(),
        ]);
        let (config, endpoint) = canonical_native_connections::provision_native_party(
            &call.f,
            &identity_id,
            221,
            media,
            scope,
            chrono::Utc::now().timestamp() + 600,
        );
        let mut candidate = CanonicalClient::open(config.clone()).await.unwrap();
        let revision = replace_support::topology_revision(call).await;
        call.old
            .session_command(request(
                &cid,
                "invite-consultant",
                revision,
                Action::Invite {
                    participants: vec![target.clone()],
                    medium: medium.into(),
                    intent: "conference".into(),
                    capabilities: capabilities.clone(),
                },
            ))
            .await
            .unwrap();
        let revision = replace_support::topology_revision(call).await;
        candidate
            .session_command(request(
                &cid,
                "accept-consultant",
                revision,
                Action::Accept { capabilities },
            ))
            .await
            .unwrap();

        let key = Self::own_key(call);
        let controller = http_as(&call.f, &key.token).await;
        let desk = Self {
            primary,
            target,
            identity: identity_id,
            config,
            endpoint,
            key: key.id,
            controller,
            from: PRIMARY.into(),
        };
        (desk, candidate)
    }
    /// A key of the agent that may only ask for private talks and end them.
    pub(crate) fn own_key(call: &Call) -> connect_store::IssuedCredential {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "session.consult".into(),
            "session.consult.return".into(),
            "session.handoff".into(),
            "operation.cancel".into(),
        ]);
        let until = chrono::Utc::now().timestamp() + 600;
        let store = &call.f.server.store;
        store
            .issue(&call.f.client.identity_id, scope, until)
            .unwrap()
    }
    /// Remove the consulted person from the Conversation.
    #[allow(dead_code)]
    pub(crate) async fn remove_consulted(&mut self, call: &Call) {
        let snapshot = self
            .controller
            .conversation_snapshot(&call.cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        self.controller
            .participant_change(
                &call.cid,
                "remove-consultant",
                Some(snapshot.revision),
                serde_json::from_value(json!({"type":"conversation.participant.remove",
                    "payload":{"participant_id":self.target,"reason":"removed mid-call"}}))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    /// Ask for a private consultation and admit the consulted person's leg.
    pub(crate) async fn consult(
        &mut self,
        call: &Call,
        candidate: &mut CanonicalClient,
        operation: &str,
        connection: &str,
    ) -> Leg {
        let offered = self.offer(call, candidate, operation, connection).await;
        self.join(call, candidate, offered).await
    }
    pub(crate) async fn request(&self, call: &Call, operation: &str) -> TransitionCommand {
        TransitionCommand {
            operation_id: operation.into(),
            conversation_id: call.cid.clone(),
            session_id: SESSION.into(),
            connection_id: Some(self.from.clone()),
            expected_revision: replace_support::topology_revision(call).await,
            intent: TransitionIntent::Consult {
                retained_connid: REMOTE.into(),
                private_participants: vec![self.primary.clone(), self.target.clone()],
                hold_treatment: HoldTreatment::Silence,
            },
            payload_extensions: Default::default(),
        }
    }
    /// Ask first with a deadline in `seconds`. The HTTP request that follows
    /// repeats this one and keeps its deadline.
    pub(crate) async fn limit(&self, call: &Call, operation: &str, seconds: i64) {
        let until = chrono::Utc::now().timestamp() + seconds;
        let request = self.request(call, operation).await.with_expiry(until);
        let store = &call.f.server.store;
        store.admit_transition(&self.key, request).unwrap();
    }
    /// Ask for a private consultation, and stop before the consulted person's
    /// leg is ready.
    pub(crate) async fn offer(
        &mut self,
        call: &Call,
        candidate: &mut CanonicalClient,
        operation: &str,
        connection: &str,
    ) -> Offered {
        let cid = call.cid.clone();
        let store = call.f.server.store.clone();
        let consult = self.request(call, operation).await;
        self.controller.transition(consult.clone()).await.unwrap();
        let origin = store
            .native_consultation_origin(&self.key, consult.clone())
            .unwrap();
        let offer_operation = format!("offer-{connection}");
        let offer = private_offer(origin.record_id());
        store
            .register_native_consultation_leg(
                &origin,
                OfferIntent {
                    operation_id: offer_operation.clone(),
                    conversation_id: cid.clone(),
                    session_id: SESSION.into(),
                    connection_id: connection.into(),
                    by_participant: None,
                    expected_revision: Some(0),
                    offer: offer.clone(),
                },
                &self.endpoint,
            )
            .unwrap();
        let answer = send_offer(&cid, candidate, connection, offer).await;
        Self::offered(
            call,
            candidate,
            answer,
            connection,
            origin.record_id(),
            consult,
        )
        .await
    }
    /// Read the server's answer to a private offer, and its own offer.
    async fn offered(
        call: &Call,
        candidate: &mut CanonicalClient,
        answer: rvoip_uctp::v2::Envelope,
        connection: &str,
        record: &str,
        consult: TransitionCommand,
    ) -> Offered {
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]
            ["stream_local_id"]
            .as_u64()
            .unwrap() as u16;
        let callback = control(candidate).await.unwrap();
        assert_eq!(callback.kind(), "connection.offer");
        let operation = format!("offer-{connection}");
        let mut scope = replace_support::scope(&call.cid, Some(connection), Some(&operation));
        scope.expected_revision = Some(0);
        Offered {
            record: record.into(),
            consult,
            connection: connection.into(),
            handle,
            operation,
            callback,
            scope,
        }
    }
    /// The agent asks, over the public interface only. Returns the record ID
    /// that the application tells the consulted person.
    #[allow(dead_code)]
    pub(crate) async fn ask(&mut self, call: &Call, operation: &str) -> Asked {
        let consult = self.request(call, operation).await;
        self.controller.transition(consult.clone()).await.unwrap();
        let scope = replace_support::scope(&call.cid, Some(PRIMARY), None);
        let policy = self.controller.operation_get(operation, scope).await;
        let policy = serde_json::to_value(policy.unwrap()).unwrap();
        let record = policy["record_id"].as_str().unwrap().to_owned();
        Asked { consult, record }
    }
    /// The consulted person's device joins by itself, up to its own answer.
    #[allow(dead_code)]
    pub(crate) async fn claim(
        call: &Call,
        candidate: &mut CanonicalClient,
        asked: &Asked,
        connection: &str,
    ) -> Offered {
        let offer = private_offer(&asked.record);
        let answer = send_offer(&call.cid, candidate, connection, offer).await;
        let consult = asked.consult.clone();
        Self::offered(call, candidate, answer, connection, &asked.record, consult).await
    }
    /// The consulted person accepts, and the agent's request goes on.
    pub(crate) async fn join(
        &mut self,
        call: &Call,
        candidate: &mut CanonicalClient,
        offered: Offered,
    ) -> Leg {
        let cid = call.cid.clone();
        offered.answer(candidate).await.unwrap();
        let mut own = http_as(&call.f, &self.config.credential).await;
        wait_state(
            (&call.f, &self.identity),
            &mut own,
            &cid,
            None,
            &offered.operation,
            &["completed"],
            Duration::from_secs(10),
        )
        .await;
        let policy = own
            .operation_get(&offered.operation, replace_support::scope(&cid, None, None))
            .await
            .unwrap();
        let policy = serde_json::to_value(policy).unwrap()["record_id"].clone();
        self.controller
            .transition(offered.consult.clone())
            .await
            .unwrap();
        self.leg(offered, policy)
    }
    /// The server went on by itself once the device was ready.
    #[allow(dead_code)]
    pub(crate) fn leg(&self, offered: Offered, policy: Value) -> Leg {
        Leg {
            record: offered.record,
            consult: offered.consult,
            connection: offered.connection,
            handle: offered.handle,
            policy,
        }
    }
    pub(crate) async fn settled(&mut self, call: &Call, operation: &str) {
        self.ended(call, operation, "completed").await;
    }
    /// Wait until `operation` ends in exactly `state`.
    pub(crate) async fn ended(&mut self, call: &Call, operation: &str, state: &str) -> Value {
        let owner = call.f.client.identity_id.clone();
        wait_state(
            (&call.f, &owner),
            &mut self.controller,
            &call.cid,
            Some(&self.from),
            operation,
            &[state],
            Duration::from_secs(20),
        )
        .await
    }
    /// The agent cancels `operation`, off the threads that carry audio.
    pub(crate) async fn cancel(&self, call: &Call, operation: &str) {
        let (store, key, operation) = (
            call.f.server.store.clone(),
            self.key.clone(),
            operation.to_owned(),
        );
        tokio::task::spawn_blocking(move || {
            let action = connect_protocol::transitions::OperationAction::Cancel {
                operation_id: format!("cancel-{operation}"),
                target_operation_id: operation,
                reason: None,
            };
            store.execute_operation_action(&key, action).unwrap();
        })
        .await
        .unwrap();
    }
    pub(crate) async fn give_back(&mut self, call: &Call, leg: &Leg, operation: &str) {
        self.ask_back(call, leg, operation).await;
        self.settled(call, operation).await;
    }
    pub(crate) async fn ask_back(&mut self, call: &Call, leg: &Leg, operation: &str) {
        self.try_back(call, leg, operation).await.unwrap();
    }
    /// Ask for the call back, which may be refused.
    pub(crate) async fn try_back(
        &mut self,
        call: &Call,
        leg: &Leg,
        operation: &str,
    ) -> Result<(), String> {
        let command = self.return_command(call, leg, operation).await;
        let asked = self.controller.transition(command).await;
        asked.map(drop).map_err(|error| format!("{error:?}"))
    }
    pub(crate) async fn return_command(
        &self,
        call: &Call,
        leg: &Leg,
        operation: &str,
    ) -> TransitionCommand {
        TransitionCommand {
            operation_id: operation.into(),
            expected_revision: replace_support::topology_revision(call).await,
            intent: TransitionIntent::ConsultReturn {
                consultation_record_id: leg.record.clone(),
                retained_connid: REMOTE.into(),
            },
            ..leg.consult.clone()
        }
    }
    pub(crate) async fn hand_off(&mut self, call: &Call, leg: &Leg, operation: &str) {
        self.ask_hand_off(call, leg, operation).await;
        self.settled(call, operation).await;
    }
    pub(crate) async fn ask_hand_off(&mut self, call: &Call, leg: &Leg, operation: &str) {
        self.try_hand_off(call, leg, operation).await.unwrap();
    }
    /// Ask to hand the call to the consulted person, which may be refused.
    pub(crate) async fn try_hand_off(
        &mut self,
        call: &Call,
        leg: &Leg,
        operation: &str,
    ) -> Result<(), String> {
        let command = self.handoff_command(call, leg, operation).await;
        let asked = self.controller.transition(command).await;
        asked.map(drop).map_err(|error| format!("{error:?}"))
    }
    pub(crate) async fn handoff_command(
        &self,
        call: &Call,
        leg: &Leg,
        operation: &str,
    ) -> TransitionCommand {
        TransitionCommand {
            operation_id: operation.into(),
            expected_revision: replace_support::topology_revision(call).await,
            intent: TransitionIntent::Handoff {
                source_participant: self.primary.clone(),
                target_participant: self.target.clone(),
                retained_connid: REMOTE.into(),
                candidate_connid: Some(leg.connection.clone()),
                outgoing: OutgoingDisposition::Observe,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            },
            payload_extensions: std::collections::BTreeMap::from([
                ("policy_ref".into(), leg.policy.clone()),
                ("consultation_record_id".into(), json!(leg.record)),
            ]),
            ..leg.consult.clone()
        }
    }
}
