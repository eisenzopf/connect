//! Somebody changes device beside a person who may only listen.
use super::*;

const GUEST: usize = 2;

async fn hear(f: &Fixture, peers: &mut [Peer], cid: &str, receiver: usize, sources: &[usize]) {
    let chosen = sources
        .iter()
        .map(|&source| json!({"from_participant":peers[source].participant,"kinds":["audio"]}))
        .collect::<Vec<_>>();
    let id = peers[receiver].id.clone();
    stream_control(
        &mut peers[receiver].client,
        cid,
        &id,
        &format!("hear-beside-a-listener-{receiver}"),
        stream_revision(f, &id),
        "stream.subscribe",
        json!({"subscriptions":chosen}),
    )
    .await;
}

async fn mover(f: &Fixture, peer: &Peer) -> (CanonicalHttpClient, connect_store::IssuedCredential) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let key = f.server.store.issue(&peer.identity, scope, until).unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    (CanonicalHttpClient::open(config).await.unwrap(), key)
}

/// Talks for as long as somebody else moves. Nobody may hear it, which the
/// next probe of each device finds out: it reads what was queued meanwhile.
async fn talks(peer: &mut Peer) -> std::convert::Infallible {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    for frame in 0.. {
        tick.tick().await;
        peer.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: peer.handle,
            seq: peer.sequence,
            rtp: RtpMediaPayload {
                payload: numbered_frame(frame % 100).into(),
                payload_type: 0,
                sequence_number: peer.sequence as u16,
                timestamp: (peer.clock.elapsed().as_millis() / 20) as u32 * 160,
                ssrc: audio_probe_ssrc(9),
            },
        })
        .unwrap();
        peer.client.send_native_media_datagram(&packet).unwrap();
    }
    unreachable!("more frames than a move can take")
}

/// The same while `listener` talks all the time and may not be heard.
async fn try_move_beside_talk(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    (who, listener): (usize, usize),
    device: usize,
    beside: usize,
) -> Option<usize> {
    let beside = peers[beside].id.clone();
    let mut listening = peers.remove(listener);
    let who = who - usize::from(who > listener);
    let moved = tokio::select! {
        moved = try_move(f, cid, peers, who, device, &beside) => moved,
        never = talks(&mut listening) => match never {},
    };
    peers.insert(listener, listening);
    moved.map(|at| at + usize::from(at >= listener))
}

/// The new device, or nothing when the move ended without it.
async fn try_move(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    who: usize,
    device: usize,
    beside: &str,
) -> Option<usize> {
    let by = mover(f, &peers[who]).await;
    try_move_by(f, cid, peers, (who, device), beside, by).await
}

async fn try_move_by(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    (who, device): (usize, usize),
    beside: &str,
    (mut controller, key): (CanonicalHttpClient, connect_store::IssuedCredential),
) -> Option<usize> {
    use futures_util::FutureExt;
    let before = peers.len();
    let operation = format!("move-returned-{device}");
    let ends = async {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let action = OperationAction::Get {
                operation_id: operation.clone(),
            };
            let read = f.server.service.replace_operation_for_test(&key.id, action);
            let Ok(Some(record)) = read.await else {
                continue;
            };
            if matches!(
                record.state,
                OperationState::Failed | OperationState::Cancelled | OperationState::Unknown
            ) {
                break record;
            }
        }
    };
    let moved = tokio::time::timeout(Duration::from_secs(40), async {
        tokio::select! {
            moved = std::panic::AssertUnwindSafe(rejoin::moves_beside(
                f, cid, peers, (who, device), (beside, None), &mut controller, &key.id,
            )).catch_unwind() => moved.ok().map(|moved| moved.0),
            record = ends => {
                eprintln!("MOVE {device} ended {:?} {:?}", record.state, record.problem);
                None
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        eprintln!("MOVE {device} neither ended nor finished in 40 s");
        None
    });
    eprintln!("MOVE {device} works={}", moved.is_some());
    if moved.is_none() {
        for candidate in peers.drain(before..) {
            let _ = candidate.client.shutdown().await;
        }
    }
    moved
}

async fn moves_beside_a_listener(third: bool, listener_moved: bool, beside_guest: bool) {
    let (f, mut peers, cid) = public_call().await;
    // Sound in both directions starts the call. One who listens never could.
    rejoin::both_ways(&mut peers, PA, RA, "call-starts").await;
    session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    let mut others = Vec::new();
    if third {
        let guest = enroll(&f, &mut peers[PA].client, &cid, "speaking-guest", 231, true).await;
        peers.push(guest);
        hear(&f, &mut peers, &cid, GUEST, &[RA, PA]).await;
        hear(&f, &mut peers, &cid, RA, &[PA, GUEST]).await;
        hear(&f, &mut peers, &cid, PA, &[RA, GUEST]).await;
        others.push(GUEST);
    }
    let mut listener = RA;
    if listener_moved {
        let beside = peers[PA].id.clone();
        listener = try_move(&f, &cid, &mut peers, RA, 300, &beside)
            .await
            .unwrap();
        rejoin::both_ways(&mut peers, listener, PA, "listener-moved").await;
    }
    let person = peers[listener].participant.clone();
    let change = ("observer", "only-listens");
    change_role(&f, &mut peers[PA].client, &cid, &person, change).await;
    let with = |first: usize| [&[first][..], &others].concat();
    probe(&mut peers, PA, &with(listener), "before-the-move").await;
    probe(&mut peers, listener, &[], "listener-before-the-move").await;

    let beside = if beside_guest { GUEST } else { listener };
    let first = try_move_beside_talk(&f, &cid, &mut peers, (PA, listener), 301, beside).await;
    let device = first.unwrap_or(PA);
    probe(&mut peers, device, &with(listener), "after-the-move").await;
    probe(&mut peers, listener, &[], "listener-after-the-move").await;
    for &guest in &others {
        probe(
            &mut peers,
            guest,
            &[listener, device],
            "guest-after-the-move",
        )
        .await;
    }
    let change = ("agent", "may-speak");
    change_role(&f, &mut peers[device].client, &cid, &person, change).await;
    probe(&mut peers, listener, &with(device), "listener-speaks").await;
    let beside = peers[listener].id.clone();
    let second = try_move(&f, &cid, &mut peers, device, 302, &beside).await;
    let device = second.unwrap_or(device);
    probe(&mut peers, device, &with(listener), "after-the-second-move").await;
    probe(
        &mut peers,
        listener,
        &with(device),
        "listener-after-the-second-move",
    )
    .await;
    for peer in peers {
        let _ = peer.client.shutdown().await;
    }
    f.server.shutdown().await.unwrap();
    assert!(
        second.is_some(),
        "no move beside a person who may speak again"
    );
    assert!(
        first.is_some(),
        "no move beside a person who may only listen"
    );
}

#[tokio::test]
async fn production_a_person_moves_beside_one_who_only_listens() {
    moves_beside_a_listener(false, false, false).await;
}

#[tokio::test]
async fn production_a_person_moves_beside_one_who_only_listens_and_one_who_speaks() {
    moves_beside_a_listener(true, false, false).await;
}

#[tokio::test]
async fn production_a_person_moves_beside_one_who_moved_and_only_listens() {
    moves_beside_a_listener(false, true, false).await;
}

/// The same call, and the mover names the one who speaks as the one who stays.
#[tokio::test]
async fn production_a_person_moves_beside_one_who_speaks_and_one_who_only_listens() {
    moves_beside_a_listener(true, false, true).await;
}

/// For comparison: the same choice while everybody may speak.
#[tokio::test]
async fn control_a_person_moves_beside_the_guest_while_all_speak() {
    let (f, mut peers, cid) = public_call().await;
    rejoin::both_ways(&mut peers, PA, RA, "call-starts").await;
    session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    let guest = enroll(&f, &mut peers[PA].client, &cid, "speaking-guest", 231, true).await;
    peers.push(guest);
    hear(&f, &mut peers, &cid, GUEST, &[RA, PA]).await;
    hear(&f, &mut peers, &cid, RA, &[PA, GUEST]).await;
    hear(&f, &mut peers, &cid, PA, &[RA, GUEST]).await;
    probe(&mut peers, PA, &[RA, GUEST], "before-the-move").await;
    probe(&mut peers, GUEST, &[RA, PA], "guest-before-the-move").await;
    let beside = peers[GUEST].id.clone();
    let moved = try_move(&f, &cid, &mut peers, PA, 301, &beside)
        .await
        .unwrap();
    probe(&mut peers, moved, &[RA, GUEST], "after-the-move").await;
}

/// Two may only listen and one of them moves, beside the one who speaks.
#[tokio::test]
async fn production_one_who_only_listens_moves_while_another_only_listens() {
    let (f, mut peers, cid) = public_call().await;
    rejoin::both_ways(&mut peers, PA, RA, "call-starts").await;
    session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    let guest = enroll(&f, &mut peers[PA].client, &cid, "speaking-guest", 231, true).await;
    peers.push(guest);
    hear(&f, &mut peers, &cid, GUEST, &[RA, PA]).await;
    hear(&f, &mut peers, &cid, RA, &[PA, GUEST]).await;
    hear(&f, &mut peers, &cid, PA, &[RA, GUEST]).await;
    for (who, operation) in [(RA, "first-listens"), (PA, "mover-listens")] {
        let person = peers[who].participant.clone();
        let change = ("observer", operation);
        change_role(&f, &mut peers[PA].client, &cid, &person, change).await;
    }
    probe(&mut peers, GUEST, &[RA, PA], "guest-before-the-move").await;
    let moved = try_move_beside_talk(&f, &cid, &mut peers, (PA, RA), 301, GUEST).await;
    let device = moved.unwrap_or(PA);
    probe(&mut peers, GUEST, &[RA, device], "guest-after-the-move").await;
    probe(&mut peers, RA, &[], "listener-after-the-move").await;
    probe(&mut peers, device, &[], "mover-after-the-move").await;
    for peer in peers {
        let _ = peer.client.shutdown().await;
    }
    f.server.shutdown().await.unwrap();
    assert!(moved.is_some(), "no move of one who may only listen");
}

async fn mutes(
    f: &Fixture,
    peer: &mut Peer,
    cid: &str,
    (action, stream): (&str, &str),
    operation: &str,
) {
    let id = peer.id.clone();
    av::control(
        &mut peer.client,
        cid,
        &id,
        operation,
        stream_revision(f, &id),
        "connection.update",
        json!({"action":action,"streams":[stream]}),
    )
    .await;
}

/// The one who stays has muted and goes on talking. The move works, nobody
/// hears them until they switch their own sound on, and then the new device
/// does without another choice.
#[tokio::test]
async fn production_a_person_moves_beside_one_who_is_muted() {
    let (f, mut peers, cid) = public_call().await;
    rejoin::both_ways(&mut peers, PA, RA, "call-starts").await;
    session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    let voice = "codec-voice";
    mutes(&f, &mut peers[RA], &cid, ("mute", voice), "stays-muted").await;
    probe(&mut peers, RA, &[], "muted-before-the-move").await;
    let moved = try_move_beside_talk(&f, &cid, &mut peers, (PA, RA), 301, RA).await;
    let device = moved.unwrap_or(PA);
    probe(&mut peers, device, &[RA], "mover-after-the-move").await;
    probe(&mut peers, RA, &[], "muted-after-the-move").await;
    mutes(&f, &mut peers[RA], &cid, ("unmute", voice), "speaks-again").await;
    probe(&mut peers, RA, &[device], "heard-after-the-move").await;
    for peer in peers {
        let _ = peer.client.shutdown().await;
    }
    f.server.shutdown().await.unwrap();
    assert!(moved.is_some(), "no move beside a person who is muted");
}

/// The one who only listened may speak from the middle of the move on. The move
/// either works or leaves the old device in the call, and in both cases the two
/// hear each other: a voice that came in between is never lost.
#[tokio::test]
async fn production_a_listener_who_may_speak_during_the_move_is_heard() {
    let (f, mut peers, cid) = public_call().await;
    rejoin::both_ways(&mut peers, PA, RA, "call-starts").await;
    session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    let person = peers[RA].participant.clone();
    let change = ("observer", "only-listens");
    change_role(&f, &mut peers[PA].client, &cid, &person, change).await;
    probe(&mut peers, RA, &[], "listener-before-the-move").await;

    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.update".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let identity = peers[PA].identity.clone();
    let key = f.server.store.issue(&identity, scope, until).unwrap();
    let mut config = canonical_http_config(&f);
    config.credential = key.token;
    let mut manager = CanonicalHttpClient::open(config).await.unwrap();
    let by = mover(&f, &peers[PA]).await;
    let mover_key = by.1.id.clone();
    let speaks = async {
        let started = || {
            let operation_id = "move-returned-301".into();
            let action = OperationAction::Get { operation_id };
            let read = f
                .server
                .service
                .replace_operation_for_test(&mover_key, action);
            async move { matches!(read.await, Ok(Some(_))) }
        };
        while !started().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // From here on the new device prepares its sound.
        wait_prepared(&f, &mover_key, "move-returned-301").await;
        let revision = session_beside(&f).await.topology_revision;
        manager
            .session_command(Request {
                operation_id: "may-speak-meanwhile".into(),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::Role {
                    participant_id: person.clone(),
                    role: "agent".into(),
                },
            })
            .await
            .unwrap();
    };
    let beside = peers[RA].id.clone();
    let (moved, ()) = tokio::join!(
        try_move_by(&f, &cid, &mut peers, (PA, 301), &beside, by),
        speaks
    );
    let device = moved.unwrap_or(PA);
    probe(&mut peers, RA, &[device], "heard-after-the-move").await;
    probe(&mut peers, device, &[RA], "mover-after-the-move").await;
    for peer in peers {
        let _ = peer.client.shutdown().await;
    }
    f.server.shutdown().await.unwrap();
}
