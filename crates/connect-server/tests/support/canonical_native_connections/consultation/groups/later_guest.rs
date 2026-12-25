//! People in a call choose to hear a guest who joined after their own offers.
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
    wait_slots(&f, 2).await;
    let _ = gone.client.shutdown().await;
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
    for (receiver, name) in [(RA, "first-chooses-again"), (PA, "second-chooses-again")] {
        let other = RA + PA - receiver;
        let sources = [other, GUEST];
        hear(&f, &mut peers, &cid, receiver, &sources, name).await;
    }
    probe(&mut peers, GUEST, &[RA, PA], "readmitted-guest-heard").await;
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
