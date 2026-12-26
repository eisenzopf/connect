//! People in a call choose to hear a guest who joined after their own offers.
//!
//! Which first offer is the later one only differs for a private leg, which
//! a second check refuses too; that comparison has a unit test in
//! connect-store (`joined_later`). Whether each offer still addresses its own
//! member can't be shown by a call: a removal ends the removed person's
//! connection before anybody could select through it.
use super::*;

const GUEST: usize = 2;
const PRIVATE: usize = 3;

fn choice(peers: &[Peer], sources: &[usize]) -> Value {
    let chosen = sources
        .iter()
        .map(|&source| json!({"from_participant":peers[source].participant,"kinds":["audio"]}))
        .collect::<Vec<_>>();
    json!({"subscriptions":chosen})
}
async fn hear(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    receiver: usize,
    sources: &[usize],
    operation: &str,
) {
    let (id, chosen) = (peers[receiver].id.clone(), choice(peers, sources));
    let revision = stream_revision(f, &id);
    let client = &mut peers[receiver].client;
    let kind = "stream.subscribe";
    stream_control(client, cid, &id, operation, revision, kind, chosen).await;
}
/// Choosing `source` fails for good and as `forbidden`.
async fn refused(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    receiver: usize,
    source: usize,
    operation: &str,
) {
    let (id, chosen) = (peers[receiver].id.clone(), choice(peers, &[source]));
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(id.clone()),
        operation_id: Some(operation.into()),
        expected_revision: Some(stream_revision(f, &id)),
    };
    let client = &mut peers[receiver].client;
    let answered = async {
        let request = client.send_value("stream.subscribe", chosen, scope).await;
        let request = request.unwrap();
        loop {
            let frame = client.receive_control().await.unwrap();
            let payload = &frame.original()["payload"];
            if frame.original()["in_reply_to"] == json!(request)
                && frame.kind() == "operation.updated"
            {
                // The acknowledgement follows the result.
                let ack = client.receive_control().await.unwrap();
                assert_eq!(ack.kind(), "ack", "{:?}", ack.original());
                break payload.clone();
            }
        }
    };
    let payload = tokio::time::timeout(Duration::from_secs(5), answered)
        .await
        .expect("an answer to the choice");
    assert_eq!(payload["state"], "failed", "{payload}");
    assert_eq!(payload["problem"]["code"], "forbidden", "{payload}");
}
/// Choosing `source` is turned away at once, before any operation exists.
async fn turned_away(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    receiver: usize,
    source: usize,
    operation: &str,
) {
    let (id, chosen) = (peers[receiver].id.clone(), choice(peers, &[source]));
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(id.clone()),
        operation_id: Some(operation.into()),
        expected_revision: Some(stream_revision(f, &id)),
    };
    let client = &mut peers[receiver].client;
    let request = client.send_value("stream.subscribe", chosen, scope).await;
    let request = request.unwrap();
    let answer = client.receive_control().await.unwrap();
    let answer = answer.original();
    assert_eq!(answer["in_reply_to"], json!(request), "{answer}");
    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["payload"]["reason"], "forbidden", "{answer}");
}
/// The call, a guest who joined later and hears both, and nobody hearing them.
async fn call_with_guest() -> (Fixture, Vec<Peer>, String) {
    let (f, mut peers, cid) = public_call().await;
    probe(&mut peers, RA, &[PA], "call-before-the-guest").await;
    let guest = enroll(&f, &mut peers[PA].client, &cid, "later-guest", 231, true).await;
    peers.push(guest);
    hear(&f, &mut peers, &cid, GUEST, &[RA, PA], "guest-hears").await;
    probe(&mut peers, RA, &[PA, GUEST], "guest-listens").await;
    probe(&mut peers, GUEST, &[], "guest-not-chosen-yet").await;
    (f, peers, cid)
}
async fn both_hear_the_guest(f: &Fixture, peers: &mut [Peer], cid: &str) {
    for (receiver, name) in [(RA, "first-hears-guest"), (PA, "second-hears-guest")] {
        let other = RA + PA - receiver;
        hear(f, peers, cid, receiver, &[other, GUEST], name).await;
    }
}

#[tokio::test]
async fn production_people_in_a_call_choose_to_hear_a_guest_who_joined_later() {
    let (f, mut peers, cid) = call_with_guest().await;
    both_hear_the_guest(&f, &mut peers, &cid).await;
    probe(&mut peers, GUEST, &[RA, PA], "guest-heard").await;
    probe(&mut peers, RA, &[PA, GUEST], "first-still-heard").await;
    probe(&mut peers, PA, &[RA, GUEST], "second-still-heard").await;
    // Dropping one source keeps the other, whoever of the two joined later.
    for (receiver, name, dropped) in [
        (RA, "first-drops-second", "codec-monitor"),
        (GUEST, "guest-drops-first", "codec-voice"),
    ] {
        let id = peers[receiver].id.clone();
        stream_control(
            &mut peers[receiver].client,
            &cid,
            &id,
            name,
            stream_revision(&f, &id),
            "stream.unsubscribe",
            json!({"strm_ids":[dropped]}),
        )
        .await;
    }
    probe(&mut peers, GUEST, &[RA, PA], "guest-heard-after-a-drop").await;
    probe(&mut peers, RA, &[PA], "first-heard-after-a-drop").await;
    probe(&mut peers, PA, &[GUEST], "second-heard-after-a-drop").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

/// A private leg is offered later too, but addresses only the two who talk.
#[tokio::test]
async fn production_a_later_guest_and_a_private_consultation_hear_nothing_of_each_other() {
    let (f, mut peers, cid) = call_with_guest().await;
    both_hear_the_guest(&f, &mut peers, &cid).await;
    let private = enroll(&f, &mut peers[PA].client, &cid, "later-private", 232, false).await;
    peers.push(private);
    let group = begin(
        &f,
        &mut peers,
        &cid,
        "consult-beside-guest",
        PA,
        RA,
        PRIVATE,
    )
    .await;
    probe(&mut peers, PA, &[PRIVATE], "private-asks").await;
    probe(&mut peers, PRIVATE, &[PA], "private-answers").await;
    wait_state(&f, &group.key.id, &group.command.operation_id, true).await;
    refused(
        &f,
        &mut peers,
        &cid,
        GUEST,
        PRIVATE,
        "guest-wants-the-private-leg",
    )
    .await;
    // The person on hold hears silence.
    probe(&mut peers, GUEST, &[], "guest-beside-the-private-talk").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

/// Somebody who joins while the two others talk privately can choose neither
/// the private leg, whose offer addresses only the two, nor the other of the
/// two, and neither of them can choose the guest. After the return everybody can choose everybody.
#[tokio::test]
async fn production_a_guest_who_joins_during_a_private_consultation_is_chosen_after_the_return() {
    const PRIVATE: usize = 2;
    const GUEST: usize = 3;
    let (f, mut peers, cid) = public_call().await;
    let private = enroll(&f, &mut peers[PA].client, &cid, "private-first", 235, false).await;
    peers.push(private);
    let group = begin(&f, &mut peers, &cid, "consult-first", PA, RA, PRIVATE).await;
    probe(&mut peers, PA, &[PRIVATE], "private-before-the-guest").await;
    probe(
        &mut peers,
        PRIVATE,
        &[PA],
        "private-answer-before-the-guest",
    )
    .await;
    wait_state(&f, &group.key.id, &group.command.operation_id, true).await;
    let guest = enroll(
        &f,
        &mut peers[PA].client,
        &cid,
        "guest-meanwhile",
        236,
        true,
    )
    .await;
    peers.push(guest);
    for (source, name) in [
        (PRIVATE, "guest-wants-the-private-leg"),
        (PA, "guest-wants-the-private-speaker"),
    ] {
        refused(&f, &mut peers, &cid, GUEST, source, name).await;
    }
    for (receiver, name) in [
        (PA, "private-speaker-wants-the-guest"),
        (PRIVATE, "private-leg-wants-the-guest"),
    ] {
        refused(&f, &mut peers, &cid, receiver, GUEST, name).await;
    }
    probe(&mut peers, GUEST, &[], "guest-is-heard-by-nobody").await;
    probe(&mut peers, PA, &[PRIVATE], "private-beside-the-guest").await;
    probe(
        &mut peers,
        PRIVATE,
        &[PA],
        "private-answer-beside-the-guest",
    )
    .await;
    restore(&f, &mut peers, &cid, &group).await;
    hear(&f, &mut peers, &cid, GUEST, &[RA, PA], "guest-hears-now").await;
    for (receiver, name) in [(RA, "first-hears-now"), (PA, "second-hears-now")] {
        let sources = [RA + PA - receiver, GUEST];
        hear(&f, &mut peers, &cid, receiver, &sources, name).await;
    }
    probe(&mut peers, GUEST, &[RA, PA], "guest-after-the-return").await;
    probe(&mut peers, PA, &[RA, GUEST], "second-after-the-return").await;
    probe(&mut peers, RA, &[PA, GUEST], "first-after-the-return").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

/// Change the codec of somebody's own microphone and loudspeaker to PCMA.
pub(super) async fn change_codec(f: &Fixture, peers: &mut [Peer], cid: &str, who: usize, stream: &str) {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(peers[who].id.clone()),
        operation_id: Some(format!("{stream}-to-pcma")),
        expected_revision: Some(stream_revision(f, &peers[who].id)),
    };
    let change =
        json!({"action":"codec-renegotiate","streams":[stream],"codec_preferences":["pcma"]});
    let peer = &mut peers[who];
    peer.client
        .send_value("connection.update", change, scope.clone())
        .await
        .unwrap();
    let callback = peer.client.receive_control().await.unwrap();
    assert_eq!(callback.kind(), "connection.offer", "{callback:?}");
    codecs::answer(&mut peer.client, &callback, &scope, false).await;
    codecs::completed(&mut peer.client, "completed").await;
    peer.handle = handle(&callback);
}

/// Audio sent now by `source` reaches `receiver`, decoded.
pub(super) async fn talks(peers: &mut [Peer], source: usize, receiver: usize, codecs: [u8; 2], from: u32) {
    let sender = peers[source].handle;
    let [low, high] = peers
        .get_disjoint_mut([source.min(receiver), source.max(receiver)])
        .unwrap();
    let (source, receiver) = if source < receiver {
        (low, high)
    } else {
        (high, low)
    };
    let quiet = Duration::from_millis(40);
    while tokio::time::timeout(quiet, receiver.client.receive_native_media_datagram())
        .await
        .is_ok_and(|packet| {
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&packet.unwrap()).unwrap();
            packet
                .rtp
                .payload
                .iter()
                .any(|b| *b & 0x7f != 0x7f && *b & 0x7f != 0x55)
        })
    {}
    let [sent, heard] = codecs;
    codecs::decoded_audio(
        &source.client,
        &mut receiver.client,
        sender,
        sent,
        receiver.handle,
        heard,
        from,
    )
    .await;
}

/// Loud audio sent now by `source` reaches none of `receivers` in any codec.
async fn unheard(peers: &mut [Peer], source: usize, receivers: &[usize]) {
    let loud = |payload: &[u8]| {
        payload
            .iter()
            .any(|b| *b & 0x7f != 0x7f && *b & 0x7f != 0x55)
    };
    let quiet = Duration::from_millis(40);
    for &receiver in receivers {
        let client = &mut peers[receiver].client;
        while tokio::time::timeout(quiet, client.receive_native_media_datagram())
            .await
            .is_ok()
        {}
    }
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    for frame in 0..40u32 {
        tick.tick().await;
        let speaker = &mut peers[source];
        speaker.sequence += 1;
        let packet =
            rvoip_uctp::substrate::pack_rtp_datagram(&rvoip_uctp::substrate::RtpDatagram {
                flags: 0,
                stream_local_id: speaker.handle,
                seq: speaker.sequence,
                rtp: rvoip_uctp::substrate::RtpMediaPayload {
                    payload: [0x00u8, 0x80].repeat(80).into(),
                    payload_type: 0,
                    sequence_number: speaker.sequence as u16,
                    timestamp: 900_000 + frame * 160,
                    ssrc: 0x756e_6865,
                },
            })
            .unwrap();
        speaker.client.send_native_media_datagram(&packet).unwrap();
    }
    for &receiver in receivers {
        let client = &mut peers[receiver].client;
        while let Ok(packet) = tokio::time::timeout(
            Duration::from_millis(200),
            client.receive_native_media_datagram(),
        )
        .await
        {
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&packet.unwrap()).unwrap();
            assert!(
                !loud(&packet.rtp.payload),
                "receiver {receiver} hears {source}"
            );
        }
    }
}

#[tokio::test]
async fn production_a_later_guest_and_the_others_hear_each_other_after_codec_changes() {
    codec_changes(true).await;
}

/// The same call when nobody has chosen the guest: what a codec change does
/// without the rule for somebody who joined later.
#[tokio::test]
async fn production_people_hear_each_other_after_a_codec_change_beside_a_guest_nobody_chose() {
    codec_changes(false).await;
}

async fn codec_changes(chosen: bool) {
    const PCMU: u8 = 0;
    const PCMA: u8 = 8;
    let (f, mut peers, cid) = public_call().await;
    let mut guest = enroll(&f, &mut peers[PA].client, &cid, "codec-guest", 237, false).await;
    guest.id = "codec-guest".into();
    let answer = negotiate_media(
        &mut guest.client,
        &cid,
        "offer-codec-guest",
        "codec-guest",
        json!([{"id":"codec-guest-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]),
        codecs::capabilities(),
    )
    .await;
    let credential = guest.config.as_ref().unwrap().credential.clone();
    wait_native_operation(&f, &credential, &cid, "offer-codec-guest").await;
    guest.handle = handle(&answer);
    peers.push(guest);
    if !chosen {
        change_codec(&f, &mut peers, &cid, PA, "codec-monitor").await;
        talks(&mut peers, RA, PA, [PCMU, PCMA], 41_100).await;
        talks(&mut peers, PA, RA, [PCMA, PCMU], 41_200).await;
        // The change read its sources anew. It gave nobody the guest.
        unheard(&mut peers, GUEST, &[RA, PA]).await;
        end_disjoint_private_fixture(f, peers, cid).await;
        return;
    }
    hear(&f, &mut peers, &cid, GUEST, &[RA, PA], "guest-hears").await;
    both_hear_the_guest(&f, &mut peers, &cid).await;
    probe(&mut peers, GUEST, &[RA, PA], "guest-before-the-changes").await;

    change_codec(&f, &mut peers, &cid, PA, "codec-monitor").await;
    talks(&mut peers, GUEST, PA, [PCMU, PCMA], 41_000).await;
    talks(&mut peers, RA, PA, [PCMU, PCMA], 41_100).await;
    talks(&mut peers, PA, GUEST, [PCMA, PCMU], 41_200).await;

    change_codec(&f, &mut peers, &cid, GUEST, "codec-guest-voice").await;
    talks(&mut peers, GUEST, PA, [PCMA, PCMA], 41_300).await;
    talks(&mut peers, GUEST, RA, [PCMA, PCMU], 41_400).await;
    talks(&mut peers, PA, GUEST, [PCMA, PCMA], 41_500).await;
    talks(&mut peers, RA, GUEST, [PCMU, PCMA], 41_600).await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

#[tokio::test]
async fn production_a_readmitted_guest_is_heard_only_after_a_new_choice() {
    let (f, mut peers, cid) = call_with_guest().await;
    both_hear_the_guest(&f, &mut peers, &cid).await;
    probe(&mut peers, GUEST, &[RA, PA], "guest-before-removal").await;
    let room = peers[PA]
        .client
        .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let gone = peers.remove(GUEST);
    let removal = json!({"participant_id":gone.participant,"reason":"removed for now"});
    let asked = tokio::time::Instant::now();
    peers[PA]
        .client
        .participant_change(
            &cid,
            "remove-guest",
            Some(room.revision),
            payload("conversation.participant.remove", removal),
        )
        .await
        .unwrap();
    // The removal itself ends the removed person's connection. Nothing of the
    // earlier membership is left to refuse the next one.
    wait_slots(&f, 2).await;
    let gap = asked.elapsed();
    eprintln!("removed connection ended {gap:?} after the removal was sent");
    assert!(gap < Duration::from_secs(1), "{gap:?}");
    let _ = gone.client.shutdown().await;
    // The two who stay keep their call.
    probe(&mut peers, RA, &[PA], "others-after-the-removal").await;
    probe(&mut peers, PA, &[RA], "others-answer-after-the-removal").await;
    let again = admit(
        &f,
        &mut peers[PA].client,
        &cid,
        "guest-again",
        233,
        true,
        IdentityKind::Human,
        gone.identity.clone(),
        party_with_capabilities(&f, &gone.identity, 233, true, vec!["audio".into()]),
    )
    .await;
    peers.push(again);
    probe(&mut peers, GUEST, &[], "readmitted-guest-not-chosen").await;
    probe(&mut peers, RA, &[PA], "others-after-the-readmission").await;
    probe(&mut peers, PA, &[RA], "others-answer-after-the-readmission").await;
    for (receiver, name) in [(RA, "first-chooses-again"), (PA, "second-chooses-again")] {
        let other = RA + PA - receiver;
        let sources = [other, GUEST];
        hear(&f, &mut peers, &cid, receiver, &sources, name).await;
    }
    probe(&mut peers, GUEST, &[RA, PA], "readmitted-guest-heard").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

/// Somebody who was in the call from the start is removed and added again.
/// The offers of those who stayed name that person as the member they were
/// before, so they are no later guest of theirs: the old offers give no way
/// to choose them, and they can't choose the old offers either.
#[tokio::test]
async fn production_a_readmitted_first_member_is_no_later_guest_of_the_old_offers() {
    // After the removal the people left are these, and the one who returns.
    const STAYED: usize = 0;
    const LATER: usize = 1;
    const BACK: usize = 2;
    let (f, mut peers, cid) = call_with_guest().await;
    both_hear_the_guest(&f, &mut peers, &cid).await;
    let room = peers[PA]
        .client
        .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let gone = peers.remove(RA);
    let removal = json!({"participant_id":gone.participant,"reason":"removed for now"});
    peers[STAYED]
        .client
        .participant_change(
            &cid,
            "remove-first",
            Some(room.revision),
            payload("conversation.participant.remove", removal),
        )
        .await
        .unwrap();
    wait_slots(&f, 2).await;
    let _ = gone.client.shutdown().await;
    probe(&mut peers, LATER, &[STAYED], "guest-after-the-removal").await;
    let again = admit(
        &f,
        &mut peers[STAYED].client,
        &cid,
        "first-again",
        241,
        true,
        IdentityKind::Human,
        gone.identity.clone(),
        party_with_capabilities(&f, &gone.identity, 241, true, vec!["audio".into()]),
    )
    .await;
    peers.push(again);
    probe(&mut peers, BACK, &[], "returned-not-chosen").await;
    probe(&mut peers, LATER, &[STAYED], "guest-after-the-readmission").await;
    turned_away(&f, &mut peers, &cid, STAYED, BACK, "old-offer-chooses").await;
    refused(&f, &mut peers, &cid, BACK, STAYED, "chooses-old-offer").await;
    probe(&mut peers, BACK, &[], "returned-still-not-chosen").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

#[tokio::test]
async fn production_a_later_guest_who_only_listens_cannot_be_chosen() {
    let (f, mut peers, cid) = public_call().await;
    let mut guest = enroll(&f, &mut peers[PA].client, &cid, "listener", 234, false).await;
    peers[PA]
        .client
        .session_command(Request {
            operation_id: "guest-only-listens".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(&f)),
            action: Action::Role {
                participant_id: guest.participant.clone(),
                role: "observer".into(),
            },
        })
        .await
        .unwrap();
    guest.id = "listener".into();
    let credential = guest.config.as_ref().unwrap().credential.clone();
    let id = guest.id.clone();
    guest.handle = offer_public_audio(&f, &mut guest.client, &cid, &id, &credential).await;
    peers.push(guest);
    let both = [RA, PA];
    hear(&f, &mut peers, &cid, GUEST, &both, "listener-hears").await;
    probe(&mut peers, RA, &[PA, GUEST], "listener-listens").await;
    refused(&f, &mut peers, &cid, RA, GUEST, "first-wants-the-listener").await;
    probe(&mut peers, PA, &[RA, GUEST], "call-goes-on").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

/// Somebody consulted in private is removed from the conversation and added
/// again. The removal ends the private talk; the person who comes back is in
/// the public call like anybody who joins, and holds nothing of it.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_a_removed_consultant_comes_back_outside_the_consultation_they_left() {
    const CONSULTED: usize = 2;
    let (f, mut peers, cid) = public_call().await;
    let consulted = enroll(&f, &mut peers[PA].client, &cid, "consulted", 238, false).await;
    peers.push(consulted);
    let group = begin(&f, &mut peers, &cid, "consult-removed", PA, RA, CONSULTED).await;
    probe(&mut peers, PA, &[CONSULTED], "private-asks").await;
    probe(&mut peers, CONSULTED, &[PA], "private-answers").await;
    wait_state(&f, &group.key.id, &group.command.operation_id, true).await;
    assert_eq!(installed_private_endpoints(&f), 2);
    let connections = || {
        let now = f.server.service.canonical_runtime_snapshot().unwrap();
        now.connections
    };
    let before = connections();
    let gone = peers.remove(CONSULTED);
    let owner = f.server.store.authenticate(&f.client.credential).unwrap();
    let admin = owner.credential_id;
    let revision = f.server.store.membership_snapshot(&admin, &cid).unwrap();
    let removal = connect_protocol::membership::MembershipRequest {
        operation_id: "remove-consulted".into(),
        conversation_id: cid.clone(),
        expected_revision: revision.revision,
        change: connect_protocol::membership::MembershipAction::Remove {
            participant_id: gone.participant.clone(),
            reason: Some("removed for now".into()),
        },
    };
    let service = f.server.service.clone();
    service.execute_membership(admin, removal).await.unwrap();
    wait_slots(&f, before - 1).await;
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    while installed_private_endpoints(&f) != 0 {
        assert!(
            tokio::time::Instant::now() < end,
            "the private talk outlives the removed consultant"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = gone.client.shutdown().await;
    let record = status(&f, &group.key.id, &group.command.operation_id).await;
    eprintln!("consultation after the removal: {:?}", record.state);
    // The person who asked is told that their call comes back from the
    // consultation.
    let told = peers[PA].client.receive_control().await.unwrap();
    let told = serde_json::to_value(told).unwrap();
    assert_eq!(told["type"], "operation.updated", "{told}");
    assert_eq!(told["operation_id"], "consult-removed", "{told}");
    assert_eq!(told["payload"]["consultation"]["state"], "returning");
    let again = admit(
        &f,
        &mut peers[PA].client,
        &cid,
        "consulted-again",
        239,
        true,
        IdentityKind::Human,
        gone.identity.clone(),
        party_with_capabilities(&f, &gone.identity, 239, true, vec!["audio".into()]),
    )
    .await;
    peers.push(again);
    assert_eq!(installed_private_endpoints(&f), 0);
    probe(&mut peers, CONSULTED, &[], "readmitted-not-chosen").await;
    hear(
        &f,
        &mut peers,
        &cid,
        CONSULTED,
        &[RA, PA],
        "readmitted-hears",
    )
    .await;
    probe(&mut peers, PA, &[RA, CONSULTED], "public-again").await;
    probe(&mut peers, RA, &[PA, CONSULTED], "public-answer").await;
    probe(&mut peers, CONSULTED, &[], "readmitted-still-not-chosen").await;
    // Their sound does work: the person who asked chooses them, and is the
    // only one who hears them.
    hear(&f, &mut peers, &cid, PA, &[RA, CONSULTED], "asker-chooses").await;
    probe(&mut peers, CONSULTED, &[PA], "only-the-asker-hears").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}
