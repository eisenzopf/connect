//! Prepare a real three-party private consultation through signed native clients.
use super::*;

#[derive(Clone, Copy)]
pub(super) struct Scene {
    pub session: &'static str,
    pub consult: &'static str,
    pub handoff: &'static str,
    pub connections: [&'static str; 3],
    prefix: &'static str,
}
pub(super) const FIRST: Scene = Scene {
    session: SID,
    consult: CONSULT,
    handoff: HANDOFF,
    connections: CONNECTIONS,
    prefix: "",
};
pub(super) const SECOND: Scene = Scene {
    session: "native-session-b",
    consult: "qualification-consult-b",
    handoff: "qualification-handoff-b",
    connections: ["retained-b", "outgoing-b", "candidate-b"],
    prefix: "b-",
};
pub(super) const SUCCESSOR: Scene = Scene {
    session: SID,
    consult: "qualification-consult-successor",
    handoff: "qualification-handoff-successor",
    connections: ["retained", "candidate", "successor"],
    prefix: "successor-",
};
pub(super) struct Consultation {
    pub(super) retained: CanonicalClientConfig,
    pub(super) retained_pid: String,
    candidate_endpoint: String,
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
fn offer_scope(scene: Scene, cid: &str, connection: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(scene.session.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(format!("offer-{connection}")),
        expected_revision: Some(0),
    }
}
async fn signed(config: &CanonicalClientConfig) -> CanonicalClient {
    CanonicalClient::open(config.clone()).await.unwrap()
}
async fn establish_public(
    scene: Scene,
    config: &CanonicalClientConfig,
    cid: &str,
    conn: &str,
) -> connect_client::canonical::PublicNativeAudio {
    signed(config)
        .await
        .prepare_public_native_audio(offer_scope(scene, cid, conn), offer(conn))
        .await
        .unwrap()
}
pub(super) async fn invite(
    scene: Scene,
    owner: &mut CanonicalClient,
    peer: &mut CanonicalClient,
    cid: &str,
    pid: &str,
    expected_revision: Option<u64>,
) -> u64 {
    let capabilities = json!({"audio":["g.711-mu","g.711-a"]});
    let connect_client::Outcome::SessionControl(invited) = owner
        .session_command(Request {
            operation_id: format!("{}invite-{pid}", scene.prefix),
            conversation_id: cid.into(),
            session_id: scene.session.into(),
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
            operation_id: format!("{}accept-{pid}", scene.prefix),
            conversation_id: cid.into(),
            session_id: scene.session.into(),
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
    open_scene(f, stamp, FIRST, None, false).await
}

pub(super) async fn open_second(f: &Fixture, stamp: Instant, first: &Consultation) -> Consultation {
    open_scene(f, stamp, SECOND, Some(first), false).await
}

pub(super) async fn open_journey(f: &Fixture, send_first: bool) -> Consultation {
    open_scene(f, Instant::now(), FIRST, None, send_first).await
}

async fn open_scene(
    f: &Fixture,
    stamp: Instant,
    scene: Scene,
    existing: Option<&Consultation>,
    send_first: bool,
) -> Consultation {
    let grant = media_grant();
    let (retained, control_config) = if let Some(first) = existing {
        (first.retained.clone(), first.control_config.clone())
    } else {
        identities::ready_endpoint_with_capabilities(f, vec!["audio".into()]).await;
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
        (retained, control_config)
    };
    let mut owner = signed(&control_config).await;
    let (conversation, outgoing_pid, retained_pid) = if let Some(first) = existing {
        (
            first.conversation.clone(),
            first.outgoing_pid.clone(),
            first.retained_pid.clone(),
        )
    } else {
        let mut create = connect_client::conversations::CreateRequest::persistent(vec![retained
            .identity_id
            .clone()]);
        create.tenant_id = Some("tnt_default".into());
        let room = owner
            .create_conversation("qualification-room", create)
            .await
            .unwrap();
        let member = |identity: &str| {
            room.participants
                .iter()
                .find(|p| p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        };
        let parties = (member(&f.client.identity_id), member(&retained.identity_id));
        (room.id, parties.0, parties.1)
    };
    let cid = &conversation;
    if send_first {
        let receipt = owner
            .send_message(
                "journey-initial",
                cid,
                "journey-m1",
                connect_client::MessageDraft::text(
                    connect_client::MessageAudience::Participants(vec![retained_pid.clone()]),
                    "Review requested",
                ),
            )
            .await
            .unwrap();
        assert_eq!(receipt.conversation_id, conversation);
        assert_eq!(receipt.message_id, "journey-m1");
    }
    invite(
        scene,
        &mut owner,
        &mut signed(&retained).await,
        cid,
        &retained_pid,
        None,
    )
    .await;
    let mut outgoing_audio = establish_public(scene, &f.client, cid, scene.connections[1]).await;
    let mut retained_audio = establish_public(scene, &retained, cid, scene.connections[0]).await;
    for (peer, source) in [
        (&mut outgoing_audio, scene.connections[0]),
        (&mut retained_audio, scene.connections[1]),
    ] {
        peer.subscribe_audio(
            &format!("select-{source}"),
            peer.stream_revision(),
            serde_json::from_value(json!([{"strm_id":format!("{source}-voice")}])).unwrap(),
        )
        .await
        .unwrap();
    }
    // Establish the public pair before changing the conversation or moving
    // either endpoint into a private consultation. Subscriptions alone are
    // not proof of a started Session.
    tokio::time::timeout(Duration::from_secs(5), async {
        let started = async {
            loop {
                let event = owner.receive().await.unwrap();
                if event.kind() == "session.started" && event.original()["sid"] == scene.session {
                    let body = &event.original()["payload"];
                    assert_eq!(body["active_connections"].as_array().unwrap().len(), 2);
                    let present = body["participants_present"].as_array().unwrap();
                    assert_eq!(present.len(), 2);
                    for id in [&outgoing_pid, &retained_pid] {
                        assert!(present.iter().any(|v| v == id));
                    }
                    break;
                }
            }
        };
        let audio = async {
            let mut cadence = tokio::time::interval(Duration::from_millis(20));
            cadence.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                cadence.tick().await;
                outgoing_audio.send_pcmu(&[0xff; 160]).unwrap();
                retained_audio.send_pcmu(&[0xff; 160]).unwrap();
            }
        };
        tokio::select! { () = started => (), _ = audio => unreachable!() }
    })
    .await
    .expect("signed public pair must start before consultation");
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let (candidate, endpoint, incoming_pid) = if let Some(first) = existing {
        (
            first.candidate.clone(),
            first.candidate_endpoint.clone(),
            first.incoming_pid.clone(),
        )
    } else {
        consultant(f, &admin, &mut owner, cid, "incoming", 221).await
    };
    let mut incoming_control = signed(&candidate).await;
    let observer = Client::connect(control_config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let current = observer
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(scene.session.parse().unwrap())
        .refresh(options())
        .await
        .unwrap();
    observer.close(options()).await.unwrap();
    let accepted_topology = invite(
        scene,
        &mut owner,
        &mut incoming_control,
        cid,
        &incoming_pid,
        Some(current.topology_revision.get()),
    )
    .await;
    let command = start_consultation(
        scene,
        cid,
        &mut owner,
        &outgoing_pid,
        &incoming_pid,
        accepted_topology,
    )
    .await;
    let (candidate_audio, original, offer_record, credential) = attach_consultant(
        f,
        scene,
        &control_config,
        &mut owner,
        &candidate,
        &mut incoming_control,
        &endpoint,
        command,
    )
    .await;
    let programme = Programme::new(
        [
            Audio::Public(retained_audio),
            Audio::Public(outgoing_audio),
            candidate_audio,
        ],
        stamp,
    );
    Consultation {
        conversation: cid.clone(),
        control_config,
        owner,
        incoming_control,
        candidate,
        outgoing_pid,
        incoming_pid,
        retained,
        retained_pid,
        candidate_endpoint: endpoint,
        original,
        offer_record,
        credential,
        admin,
        programme,
    }
}

pub(super) fn media_grant() -> Scope {
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "session.handoff".into(),
    ]);
    grant
}

pub(super) async fn consultant(
    f: &Fixture,
    admin: &connect_store::Actor,
    owner: &mut CanonicalClient,
    cid: &str,
    alias: &str,
    device: usize,
) -> (CanonicalClientConfig, String, String) {
    let ProvisioningOutcome::Identity {
        identity_id: identity,
        ..
    } = f
        .server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: format!("create-{alias}-human"),
                alias: format!("{alias}-human"),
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
        .find(|current| current.id == cid)
        .unwrap();
    let addition = json!({"type":"conversation.participant.add","payload":{"identity_id":identity,"kind":"human","role":"consultant"}});
    let added = owner
        .participant_change(
            cid,
            &format!("add-{alias}"),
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
        device,
        vec!["audio".into()],
        media_grant(),
        chrono::Utc::now().timestamp() + 600,
    );
    (candidate, endpoint, participant.participant_id)
}

pub(super) async fn start_consultation(
    scene: Scene,
    cid: &str,
    owner: &mut CanonicalClient,
    outgoing_pid: &str,
    incoming_pid: &str,
    accepted_topology: u64,
) -> TransitionCommand {
    let command = TransitionCommand {
        operation_id: scene.consult.into(),
        conversation_id: cid.into(),
        session_id: scene.session.into(),
        connection_id: Some(scene.connections[1].into()),
        expected_revision: accepted_topology,
        intent: TransitionIntent::Consult {
            retained_connid: scene.connections[0].into(),
            private_participants: vec![outgoing_pid.into(), incoming_pid.into()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    owner.transition(command.clone()).await.unwrap();
    command
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn attach_consultant(
    f: &Fixture,
    scene: Scene,
    controller: &CanonicalClientConfig,
    owner: &mut CanonicalClient,
    candidate: &CanonicalClientConfig,
    incoming_control: &mut CanonicalClient,
    endpoint: &str,
    command: TransitionCommand,
) -> (Audio, String, String, String) {
    let cid = command.conversation_id.clone();
    let credential = f
        .server
        .store
        .authenticate(&controller.credential)
        .unwrap()
        .credential_id;
    let origin = f
        .server
        .store
        .native_consultation_origin(&credential, command.clone())
        .unwrap();
    let private = scene.connections[2];
    let scope = offer_scope(scene, &cid, private);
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
                session_id: scene.session.into(),
                connection_id: private.into(),
                by_participant: None,
                expected_revision: Some(0),
                offer: private_offer.clone(),
            },
            endpoint,
        )
        .unwrap();
    let candidate_audio = if let Some(directory) = super::successive_interruption::child_directory()
    {
        Audio::External(
            super::successive_interruption::ExternalAudio::attach(
                &directory,
                candidate,
                scope,
                origin.record_id(),
                private_offer,
            )
            .await,
        )
    } else {
        Audio::Private(
            signed(candidate)
                .await
                .prepare_private_native_audio(scope, origin.record_id(), private_offer)
                .await
                .unwrap(),
        )
    };
    owner.transition(command).await.unwrap();
    let offer_record = incoming_control
        .operation_get(
            &format!("offer-{private}"),
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .record_id
        .unwrap();
    (
        candidate_audio,
        origin.record_id().into(),
        offer_record.as_str().into(),
        credential,
    )
}
