//! Prepare a real three-party private consultation through signed native clients.
use super::*;

pub(super) struct Consultation {
    pub conversation: String,
    pub control_config: CanonicalClientConfig,
    pub owner: CanonicalClient,
    pub incoming_control: CanonicalClient,
    pub candidate: CanonicalClientConfig,
    pub outgoing_pid: String,
    pub incoming_pid: String,
    pub original: String,
    pub offer_record: String,
    pub credential: String,
    pub admin: connect_store::Actor,
    pub programme: Programme,
}

fn offer(connection: &str) -> Value {
    json!({"substrate":"quic","capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},
           "streams_offered":[{"id":format!("{connection}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})
}
fn offer_scope(cid: &str, connection: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SID.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(format!("offer-{connection}")),
        expected_revision: Some(0),
    }
}
async fn signed(config: &CanonicalClientConfig) -> CanonicalClient {
    CanonicalClient::open(config.clone()).await.unwrap()
}
async fn establish_public(
    config: &CanonicalClientConfig,
    cid: &str,
    conn: &str,
) -> connect_client::canonical::PublicNativeAudio {
    signed(config)
        .await
        .prepare_public_native_audio(offer_scope(cid, conn), offer(conn))
        .await
        .unwrap()
}
async fn invite(
    owner: &mut CanonicalClient,
    peer: &mut CanonicalClient,
    cid: &str,
    pid: &str,
    expected_revision: Option<u64>,
) -> u64 {
    let capabilities = json!({"audio":["g.711-mu","g.711-a"]});
    let connect_client::Outcome::SessionControl(invited) = owner
        .session_command(Request {
            operation_id: format!("invite-{pid}"),
            conversation_id: cid.into(),
            session_id: SID.into(),
            by_participant: None,
            expected_revision,
            action: Action::Invite {
                participants: vec![pid.into()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: capabilities.clone(),
            },
        })
        .await
        .unwrap()
    else {
        panic!("invite topology receipt")
    };
    let connect_client::Outcome::SessionControl(accepted) = peer
        .session_command(Request {
            operation_id: format!("accept-{pid}"),
            conversation_id: cid.into(),
            session_id: SID.into(),
            by_participant: None,
            expected_revision: Some(invited.session.topology_revision),
            action: Action::Accept { capabilities },
        })
        .await
        .unwrap()
    else {
        panic!("accept topology receipt")
    };
    accepted.session.topology_revision
}

pub(super) async fn open(f: &Fixture, stamp: Instant) -> Consultation {
    identities::ready_endpoint_with_capabilities(f, vec!["audio".into()]).await;
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "session.handoff".into(),
    ]);
    let retained = identities::party_with_scope(
        f,
        &f.peer.identity_id,
        99,
        vec!["audio".into()],
        grant.clone(),
    );
    let mut control_grant = grant.clone();
    control_grant.operations.extend([
        "session.consult".into(),
        "session.consult.return".into(),
        "operation.cancel".into(),
    ]);
    let control_config = identities::party_with_scope(
        f,
        &f.client.identity_id,
        911,
        vec!["audio".into()],
        control_grant,
    );
    let mut owner = signed(&control_config).await;
    let mut create = connect_client::conversations::CreateRequest::persistent(vec![retained
        .identity_id
        .clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = owner
        .create_conversation("qualification-room", create)
        .await
        .unwrap();
    let cid = &room.id;
    let member = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let outgoing_pid = member(&f.client.identity_id);
    invite(
        &mut owner,
        &mut signed(&retained).await,
        cid,
        &member(&retained.identity_id),
        None,
    )
    .await;
    let mut outgoing_audio = establish_public(&f.client, cid, CONNECTIONS[1]).await;
    let mut retained_audio = establish_public(&retained, cid, CONNECTIONS[0]).await;
    for (peer, source) in [
        (&mut outgoing_audio, CONNECTIONS[0]),
        (&mut retained_audio, CONNECTIONS[1]),
    ] {
        peer.subscribe_audio(
            &format!("select-{source}"),
            peer.stream_revision(),
            serde_json::from_value(json!([{"strm_id":format!("{source}-voice")}])).unwrap(),
        )
        .await
        .unwrap();
    }
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: identity,
        ..
    } = f
        .server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: "create-incoming-human".into(),
                alias: "incoming-human".into(),
                kind: IdentityKind::Human,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("incoming identity")
    };
    let current_room = owner
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|current| current.id == *cid)
        .unwrap();
    let addition = json!({"type":"conversation.participant.add","payload":{"identity_id":identity,"kind":"human","role":"consultant"}});
    let added = owner
        .participant_change(
            cid,
            "add-incoming",
            Some(current_room.revision),
            serde_json::from_value(addition).unwrap(),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("incoming Participant")
    };
    let (candidate, endpoint) = identities::provision_native_party(
        f,
        &identity,
        221,
        vec!["audio".into()],
        grant,
        chrono::Utc::now().timestamp() + 600,
    );
    let mut incoming_control = signed(&candidate).await;
    let observer = Client::connect(control_config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let current = observer
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SID.parse().unwrap())
        .refresh(options())
        .await
        .unwrap();
    observer.close(options()).await.unwrap();
    let accepted_topology = invite(
        &mut owner,
        &mut incoming_control,
        cid,
        &participant.participant_id,
        Some(current.topology_revision.get()),
    )
    .await;
    let command = TransitionCommand {
        operation_id: CONSULT.into(),
        conversation_id: cid.clone(),
        session_id: SID.into(),
        connection_id: Some(CONNECTIONS[1].into()),
        expected_revision: accepted_topology,
        intent: TransitionIntent::Consult {
            retained_connid: CONNECTIONS[0].into(),
            private_participants: vec![outgoing_pid.clone(), participant.participant_id.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    owner.transition(command.clone()).await.unwrap();
    let credential = f
        .server
        .store
        .authenticate(&control_config.credential)
        .unwrap()
        .credential_id;
    let origin = f
        .server
        .store
        .native_consultation_origin(&credential, command.clone())
        .unwrap();
    let private = CONNECTIONS[2];
    let scope = offer_scope(cid, private);
    let mut private_offer = offer(private);
    private_offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    // A trusted connector registers the invitation. Admission and all media below go through signed network peers.
    f.server
        .store
        .register_native_consultation_leg(
            &origin,
            OfferIntent {
                operation_id: scope.operation_id.clone().unwrap(),
                conversation_id: cid.clone(),
                session_id: SID.into(),
                connection_id: private.into(),
                by_participant: None,
                expected_revision: Some(0),
                offer: private_offer.clone(),
            },
            &endpoint,
        )
        .unwrap();
    let candidate_audio = signed(&candidate)
        .await
        .prepare_private_native_audio(scope, origin.record_id(), private_offer)
        .await
        .unwrap();
    owner.transition(command).await.unwrap();
    let programme = Programme::new(
        [
            Audio::Public(retained_audio),
            Audio::Public(outgoing_audio),
            Audio::Private(candidate_audio),
        ],
        stamp,
    );
    let offer_record = incoming_control
        .operation_get(
            &format!("offer-{private}"),
            CommandScope {
                conversation_id: Some(cid.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .record_id
        .unwrap();
    Consultation {
        conversation: cid.clone(),
        control_config,
        owner,
        incoming_control,
        candidate,
        outgoing_pid,
        incoming_pid: participant.participant_id,
        original: origin.record_id().into(),
        offer_record: offer_record.as_str().into(),
        credential,
        admin,
        programme,
    }
}
