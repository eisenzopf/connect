//! Somebody moves to another device, that device leaves the call, and the same
//! person joins again. The end of the moved device frees whoever stayed.
use super::*;

/// Who a device belongs to.
pub(super) fn person(peer: &Peer) -> (String, String) {
    (peer.identity.clone(), peer.participant.clone())
}

/// Wait until no device of this person is in the call any more.
#[cfg(feature = "test-support")]
pub(super) async fn gone(f: &Fixture, key: &str, cid: &str, participant: &str) {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let seen = try_current_connections(f, key, cid, participant);
        if let Ok((_, devices)) = &seen {
            if devices.iter().all(|c| c.participant_id != participant) {
                return;
            }
        }
        assert!(
            tokio::time::Instant::now() < until,
            "the last device never left: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Join as the person who left, on a device the call has not seen before, and
/// choose to hear each other with `other`.
pub(super) async fn joins(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    (identity, participant): (String, String),
    other: usize,
    device: usize,
) -> usize {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let config = party_with_scope(f, &identity, device, vec!["audio".into()], scope);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let id = format!("returned-{device}");
    let operation = format!("offer-{id}");
    let answer = negotiate_media(
        &mut client,
        cid,
        &operation,
        &id,
        json!([{"id":format!("voice-{id}"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]),
        capabilities(),
    )
    .await;
    wait_native_operation(f, &config.credential, cid, &operation).await;
    peers.push(Peer {
        client,
        config: Some(config),
        identity,
        participant: participant.clone(),
        id: id.clone(),
        handle: handle(&answer),
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    });
    let returned = peers.len() - 1;
    let stayed = peers[other].participant.clone();
    for (peer, wanted) in [(other, participant), (returned, stayed)] {
        let connection = peers[peer].id.clone();
        stream_control(
            &mut peers[peer].client,
            cid,
            &connection,
            &format!("hear-{peer}-{device}"),
            stream_revision(f, &connection),
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":wanted,"kinds":["audio"]}]}),
        )
        .await;
    }
    returned
}

/// Both hear each other, and nobody hears a device that already left.
pub(super) async fn both_ways(peers: &mut [Peer], returned: usize, other: usize, name: &str) {
    probe(peers, other, &[returned], &format!("{name}-hears")).await;
    probe(peers, returned, &[other], &format!("{name}-is-heard")).await;
}

/// One of the two may only listen: that person hears the other and is not heard.
pub(super) async fn listens_only(peers: &mut [Peer], listener: usize, other: usize, name: &str) {
    probe(peers, other, &[listener], &format!("{name}-hears")).await;
    probe(peers, listener, &[], &format!("{name}-is-not-heard")).await;
}

/// Renew the sign-in on the same connection. `config` is the one it opened with.
pub(super) async fn renews_sign_in(f: &Fixture, peer: &mut Peer, config: &CanonicalClientConfig) {
    let store = &f.server.store;
    let previous = store.authenticate(&config.credential).unwrap();
    let next = store
        .issue(
            &previous.identity_id,
            previous.scope.clone(),
            previous.expires_at,
        )
        .unwrap();
    crate::canonical_native_connections::dtmf::bind_fixture_successor(
        f,
        config,
        &next.id,
        "bind-sign-in-after-rejoin",
    );
    peer.client.refresh_credential(next.token).await.unwrap();
}

/// The right to speak is checked anew for the person who came back.
pub(super) async fn keeps_its_role(
    f: &Fixture,
    cid: &str,
    peers: &mut [Peer],
    returned: usize,
    role: &str,
) {
    let person = peers[returned].participant.clone();
    for (role, heard) in [("observer", &[][..]), (role, &[0][..])] {
        let operation = format!("returned-role-{role}");
        let client = &mut peers[returned].client;
        change_role(f, client, cid, &person, (role, &operation)).await;
        probe(peers, returned, heard, &operation).await;
        probe(peers, 0, &[returned], &format!("{operation}-hears")).await;
    }
}

/// The returned device can move on like any other. Returns its successor.
pub(super) async fn moves_on(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    source: usize,
    device: usize,
    controller: &mut CanonicalHttpClient,
    key: &str,
) -> usize {
    let beside = ("codec-source", None);
    moves_beside(f, cid, peers, (source, device), beside, controller, key)
        .await
        .0
}

/// A person moves with the voice alone, beside the named connection. The new
/// device may bring a camera, which stays off. Returns the new device and the
/// handle of its camera.
pub(super) async fn moves_beside(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    (source, device): (usize, usize),
    (beside, camera): (&str, Option<&str>),
    controller: &mut CanonicalHttpClient,
    key: &str,
) -> (usize, Option<u16>) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let identity = peers[source].identity.clone();
    let mut media = vec!["audio".into()];
    media.extend(camera.map(|_| "video".into()));
    let target = party_with_scope(f, &identity, device, media, scope);
    let command = TransitionCommand {
        operation_id: format!("move-returned-{device}"),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(peers[source].id.clone()),
        expected_revision: f
            .server
            .store
            .session_view(key, cid, "native-session")
            .unwrap()
            .topology_revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint_of(f, &target.device_id)),
            candidate_connid: None,
            retained_connid: beside.into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let root = controller.transition(command.clone()).await.unwrap();
    let prepared = wait_prepared(f, key, &command.operation_id).await;
    let cutoff = decoded_readiness::original_cutoff(&prepared);
    let voice = format!("voice-moved-{device}");
    let mut offer = json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id}});
    if let Some(camera) = camera {
        offer["capabilities"] = av_capabilities();
        let camera =
            json!({"id":camera,"kind":"video","direction":"sendrecv","codec_preferences":["vp8"]});
        offer["streams_offered"]
            .as_array_mut()
            .unwrap()
            .push(camera);
    }
    let mut client = CanonicalClient::open(target).await.unwrap();
    client
        .allocate_native_replacement_target(
            &command,
            &root,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
    let (_, scope) = client
        .begin_native_replacement_media(&command, &root, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer = client.receive_control().await.unwrap();
    assert_eq!(answer.kind(), "connection.answer");
    let callback = client.receive_control().await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    let preparation = decoded_readiness::answer(&mut client, &callback, &scope, cutoff).await;
    peers.push(Peer {
        client,
        config: None,
        identity,
        participant: peers[source].participant.clone(),
        id: format!("replacement_{}", prepared.record_id),
        handle: av::stream_handle(&answer, &voice),
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    });
    let moved = peers.len() - 1;
    let _ready = decoded_readiness::confirm(
        &mut peers[moved],
        preparation,
        None,
        controller,
        &command,
        &prepared,
    )
    .await;
    operation_watch::observe(
        f,
        key,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    peers[source].live = false;
    (moved, camera.map(|id| av::stream_handle(&answer, id)))
}
