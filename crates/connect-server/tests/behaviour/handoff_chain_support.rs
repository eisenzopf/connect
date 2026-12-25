//! Agents who join a call through a prepared handoff, over ordinary QUIC.
use super::canonical_listener_fixture::*;
use super::private_support::{request, REMOTE};
use super::replace_support::{
    self, control, http_as, pcmu_capabilities, wait_state, Call, SESSION,
};
use super::*;

/// Who gives a call away: identity, participant and connection.
#[derive(Clone)]
pub(crate) struct Side {
    pub(crate) identity: String,
    pub(crate) participant: String,
    pub(crate) connection: String,
}
pub(crate) struct Prepared {
    pub(crate) side: Side,
    pub(crate) policy: Value,
}
pub(crate) const FIRST: &Option<Side> = &None;

pub(crate) struct Floor {
    first: Side,
}
pub(crate) struct Agent {
    pub(crate) client: CanonicalClient,
    config: CanonicalClientConfig,
    identity: String,
    participant: String,
    endpoint: String,
    prepared: Option<(String, Value)>,
}

impl Agent {
    pub(crate) fn side(&self) -> Option<Side> {
        Some(self.leg().side)
    }
    pub(crate) fn leg(&self) -> Prepared {
        let (connection, policy) = self.prepared.clone().unwrap();
        Prepared {
            side: Side {
                identity: self.identity.clone(),
                participant: self.participant.clone(),
                connection,
            },
            policy,
        }
    }
    /// Go on with a new login on the same connection. The old one ends.
    pub(crate) async fn renew_login(&mut self, call: &Call) -> connect_client::Result<()> {
        let store = &call.f.server.store;
        let old = store.authenticate(&self.config.credential).unwrap();
        let until = chrono::Utc::now().timestamp() + 600;
        let next = store
            .issue(&old.identity_id, old.scope.clone(), until)
            .unwrap();
        let (key, algorithm) = (&self.config.signing_key_id, &self.config.signing_algorithm);
        let bound = store
            .resolve_peer_signing_key(&old.credential_id, "tnt_default", key, algorithm)
            .unwrap();
        let admin = store.authenticate(&call.f.admin).unwrap();
        let revision = store
            .signing_key_revision_for_test(&admin.credential_id, key)
            .unwrap();
        store
            .execute_provisioning(
                &admin.credential_id,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("{}-renews", self.participant),
                    identity_id: old.identity_id.clone(),
                    credential_id: next.id.clone(),
                    device_id: self.config.device_id.clone(),
                    key_id: key.clone(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(bound.public_key),
                    not_before: bound.not_before,
                    expires_at: bound.expires_at,
                    expected_revision: Some(revision),
                },
            )
            .unwrap();
        self.client.refresh_credential(next.token.clone()).await?;
        store.revoke(&admin, &old.credential_id).unwrap();
        self.config.credential = next.token;
        Ok(())
    }
    /// Open an isolated audio connection that may later take the call.
    pub(crate) async fn prepare(&mut self, call: &Call, connection: &str) -> u16 {
        let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),
            "handoff_preparation":{"profile":"connect-handoff-preparation-v1"},
            "streams_offered":[{"id":format!("{connection}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
        self.offer(call, connection, offer).await
    }
    async fn offer(&mut self, call: &Call, connection: &str, offer: Value) -> u16 {
        let cid = &call.cid;
        let operation = format!("offer-{connection}");
        let mut scope = replace_support::scope(cid, Some(connection), Some(&operation));
        scope.expected_revision = Some(0);
        self.client
            .send_value("connection.offer", offer, scope.clone())
            .await
            .unwrap();
        let answer = control(&mut self.client).await.unwrap();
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
        let callback = control(&mut self.client).await.unwrap();
        assert_eq!(
            callback.kind(),
            "connection.offer",
            "{:?}",
            callback.original()
        );
        let reply = replace_support::answer_for(&callback, &pcmu_capabilities());
        self.client
            .answer_connection_offer(&callback, serde_json::from_value(reply).unwrap(), &scope)
            .await
            .unwrap();
        let mut own = http_as(&call.f, &self.config.credential).await;
        let record = wait_state(
            (&call.f, &self.identity),
            &mut own,
            cid,
            None,
            &operation,
            &["completed"],
            Duration::from_secs(10),
        )
        .await;
        self.prepared = Some((connection.into(), record["record_id"].clone()));
        handle
    }
}

/// Speaks privately with `asked` while the caller is on hold.
pub(crate) async fn consult(
    call: &Call,
    from: &Side,
    asked: &mut Agent,
    operation: &str,
) -> (u16, String) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult", "session.handoff"].map(str::to_owned));
    let store = call.f.server.store.clone();
    let key = store
        .issue(&from.identity, scope, chrono::Utc::now().timestamp() + 600)
        .unwrap();
    let mut controller: CanonicalHttpClient = http_as(&call.f, &key.token).await;
    let own = from.connection.clone();
    let command = TransitionCommand {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(own.clone()),
        expected_revision: replace_support::topology_revision(call).await,
        intent: TransitionIntent::Consult {
            retained_connid: REMOTE.into(),
            private_participants: vec![from.participant.clone(), asked.participant.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command.clone()).await.unwrap();
    let origin = store
        .native_consultation_origin(&key.id, command.clone())
        .unwrap();
    let connection = format!("{operation}-leg");
    let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()},
        "streams_offered":[{"id":"private-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    store
        .register_native_consultation_leg(
            &origin,
            OfferIntent {
                operation_id: format!("offer-{connection}"),
                conversation_id: call.cid.clone(),
                session_id: SESSION.into(),
                connection_id: connection.clone(),
                by_participant: None,
                expected_revision: Some(0),
                offer: offer.clone(),
            },
            &asked.endpoint,
        )
        .unwrap();
    let handle = asked.offer(call, &connection, offer).await;
    controller.transition(command).await.unwrap();
    (handle, origin.record_id().to_owned())
}
/// End the private part. The caller comes back to the agent who asked.
pub(crate) async fn give_back(call: &Call, from: &Side, record: &str, operation: &str) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult", "session.consult.return"].map(str::to_owned));
    let store = &call.f.server.store;
    let until = chrono::Utc::now().timestamp() + 600;
    let key = store.issue(&from.identity, scope, until).unwrap();
    let mut controller: CanonicalHttpClient = http_as(&call.f, &key.token).await;
    let command = TransitionCommand {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(from.connection.clone()),
        expected_revision: replace_support::topology_revision(call).await,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: record.into(),
            retained_connid: REMOTE.into(),
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command).await.unwrap();
    wait_state(
        (&call.f, &from.identity),
        &mut controller,
        &call.cid,
        Some(&from.connection),
        operation,
        &["completed"],
        Duration::from_secs(20),
    )
    .await;
}
/// Wait until the private consultation is recorded as completed.
pub(crate) async fn consulting(call: &Call, from: &Side, operation: &str) {
    outcome(call, from, operation, &["completed"]).await;
}
/// The record of one consultation once it reached one of these states.
pub(crate) async fn outcome(call: &Call, from: &Side, operation: &str, states: &[&str]) -> Value {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.consult".into());
    let key = call
        .f
        .server
        .store
        .issue(&from.identity, scope, chrono::Utc::now().timestamp() + 600)
        .unwrap();
    let mut own = http_as(&call.f, &key.token).await;
    wait_state(
        (&call.f, &from.identity),
        &mut own,
        &call.cid,
        Some(&from.connection),
        operation,
        states,
        Duration::from_secs(20),
    )
    .await
}

impl Floor {
    pub(crate) async fn new(call: &mut Call) -> Self {
        let rooms = call
            .old
            .list_conversations(Default::default())
            .await
            .unwrap();
        let room = rooms
            .conversations
            .into_iter()
            .find(|r| r.id == call.cid)
            .unwrap();
        let identity = call.f.client.identity_id.clone();
        let own = room
            .participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap();
        Self {
            first: Side {
                participant: own.participant_id.clone(),
                identity,
                connection: "codec-target".into(),
            },
        }
    }
    /// A member who joined the Session and has no media yet.
    pub(crate) async fn agent(&self, call: &mut Call, name: &str, index: usize) -> Agent {
        let may = ["stream.subscribe", "stream.unsubscribe", "session.handoff"];
        self.agent_who_may(call, name, index, &may).await
    }
    pub(crate) async fn agent_who_may(
        &self,
        call: &mut Call,
        name: &str,
        index: usize,
        may: &[&str],
    ) -> Agent {
        let cid = call.cid.clone();
        let store = call.f.server.store.clone();
        let admin = store.authenticate(&call.f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Identity { identity_id, .. } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: format!("{name}-identity"),
                    alias: name.into(),
                    kind: IdentityKind::Human,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("identity outcome")
        };
        let rooms = call
            .old
            .list_conversations(Default::default())
            .await
            .unwrap();
        let room = rooms
            .conversations
            .into_iter()
            .find(|r| r.id == cid)
            .unwrap();
        let added = call
            .old
            .participant_change(
                &cid,
                &format!("add-{name}"),
                Some(room.revision),
                serde_json::from_value(json!({"type":"conversation.participant.add",
                    "payload":{"identity_id":identity_id,"kind":"human","role":"consultant"}}))
                .unwrap(),
            )
            .await
            .unwrap();
        let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
        else {
            panic!("membership outcome")
        };
        let participant = participant.participant_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(may.iter().map(|name| (*name).to_owned()));
        let (config, endpoint) = canonical_native_connections::provision_native_party(
            &call.f,
            &identity_id,
            index,
            vec!["audio".into()],
            scope,
            chrono::Utc::now().timestamp() + 600,
        );
        let mut client = CanonicalClient::open(config.clone()).await.unwrap();
        let capabilities = json!({"audio":["g.711-mu"]});
        let revision = replace_support::topology_revision(call).await;
        call.old
            .session_command(request(
                &cid,
                &format!("invite-{name}"),
                revision,
                Action::Invite {
                    participants: vec![participant.clone()],
                    medium: "voice".into(),
                    intent: "conference".into(),
                    capabilities: capabilities.clone(),
                },
            ))
            .await
            .unwrap();
        let revision = replace_support::topology_revision(call).await;
        client
            .session_command(request(
                &cid,
                &format!("accept-{name}"),
                revision,
                Action::Accept { capabilities },
            ))
            .await
            .unwrap();
        Agent {
            client,
            config,
            identity: identity_id,
            participant,
            endpoint,
            prepared: None,
        }
    }
    /// Give the call from `from` (agent 1 when none) to a prepared agent. The
    /// result is the server time at which the handoff was created.
    pub(crate) async fn hand_off(
        &self,
        call: &Call,
        from: &Option<Side>,
        to: &Prepared,
        outgoing: OutgoingDisposition,
        operation: &str,
    ) -> Value {
        self.hand_off_after(call, from, to, outgoing, operation, None)
            .await
    }
    pub(crate) fn first(&self) -> &Side {
        &self.first
    }
    /// `consultation` names the private consultation that the handoff ends.
    pub(crate) async fn hand_off_after(
        &self,
        call: &Call,
        from: &Option<Side>,
        to: &Prepared,
        outgoing: OutgoingDisposition,
        operation: &str,
        consultation: Option<&str>,
    ) -> Value {
        let from = from.as_ref().unwrap_or(&self.first);
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("session.handoff".into());
        let key = call
            .f
            .server
            .store
            .issue(&from.identity, scope, chrono::Utc::now().timestamp() + 600)
            .unwrap();
        let mut controller: CanonicalHttpClient = http_as(&call.f, &key.token).await;
        let command = TransitionCommand {
            operation_id: operation.into(),
            conversation_id: call.cid.clone(),
            session_id: SESSION.into(),
            connection_id: Some(from.connection.clone()),
            expected_revision: replace_support::topology_revision(call).await,
            intent: TransitionIntent::Handoff {
                source_participant: from.participant.clone(),
                target_participant: to.side.participant.clone(),
                retained_connid: REMOTE.into(),
                candidate_connid: Some(to.side.connection.clone()),
                outgoing,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            },
            payload_extensions: std::iter::once(("policy_ref".to_owned(), to.policy.clone()))
                .chain(consultation.map(|id| ("consultation_record_id".to_owned(), json!(id))))
                .collect(),
        };
        controller.transition(command).await.unwrap();
        let record = wait_state(
            (&call.f, &from.identity),
            &mut controller,
            &call.cid,
            Some(&from.connection),
            operation,
            &["completed"],
            Duration::from_secs(20),
        )
        .await;
        record
    }
}

/// One person goes on with the call on another device of their own. `own` is
/// the connection they leave and `other` the one they are talking to.
pub(crate) async fn change_device(
    call: &Call,
    identity: &str,
    index: usize,
    [own, other]: [&str; 2],
    operation: &str,
) -> replace_support::Prepared {
    let (device, mut controller, command) =
        device_change(call, identity, index, [own, other], operation).await;
    let (_, mut prepared) =
        replace_support::prepare_for(&call.f, identity, &mut controller, device, &command).await;
    replace_support::confirm(&mut prepared, call.audio_epoch).await;
    let ends = ["completed", "failed", "cancelled", "unknown"];
    let within = Duration::from_secs(15);
    let from = (&call.f, identity);
    let done = wait_state(
        from,
        &mut controller,
        &call.cid,
        Some(own),
        operation,
        &ends,
        within,
    );
    let done = done.await;
    assert_eq!(done["state"], "completed", "{done}");
    prepared
}

/// The same request for a device that may not move. Returns the refusal
/// that its new device gets when it asks for its place.
pub(crate) async fn device_change_refused(
    call: &Call,
    identity: &str,
    index: usize,
    pair: [&str; 2],
    operation: &str,
) -> String {
    let (device, mut controller, command) =
        device_change(call, identity, index, pair, operation).await;
    let refused =
        replace_support::allocation_refused(&call.f, identity, &mut controller, device, &command);
    match refused.await {
        connect_client::ClientError::Application(problem) => problem.code,
        other => panic!("{other:?}"),
    }
}

/// A second device of this person, somebody who may move their call to it,
/// and the request to do so.
async fn device_change(
    call: &Call,
    identity: &str,
    index: usize,
    [own, other]: [&str; 2],
    operation: &str,
) -> (
    CanonicalClientConfig,
    CanonicalHttpClient,
    TransitionCommand,
) {
    let until = chrono::Utc::now().timestamp() + 600;
    let mut listens = Scope::collaboration(vec!["*".into()]);
    listens.operations.push("stream.subscribe".into());
    let (device, endpoint) = super::canonical_native_connections::provision_native_party(
        &call.f,
        identity,
        index,
        vec!["audio".into()],
        listens,
        until,
    );
    let mut moves = Scope::collaboration(vec!["*".into()]);
    let may = ["operation.cancel", "connection.replace"];
    moves.operations.extend(may.map(str::to_owned));
    let key = call.f.server.store.issue(identity, moves, until).unwrap();
    let controller = http_as(&call.f, &key.token).await;
    let command = TransitionCommand {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(own.into()),
        expected_revision: replace_support::topology_revision(call).await,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: other.into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    (device, controller, command)
}
