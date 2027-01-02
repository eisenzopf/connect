//! People join and leave the conversation while a dialled phone is talking.
use super::*;
use connect_client::membership::MembershipOutcome;
use connect_protocol::session_control::{Action, Request};

async fn change(client: &mut CanonicalClient, cid: &str, id: &str, payload: Value) -> Value {
    let rooms = client.list_conversations(Default::default()).await.unwrap();
    let room = rooms.conversations.iter().find(|room| room.id == cid);
    let revision = Some(room.unwrap().revision);
    let payload = serde_json::from_value(payload).unwrap();
    let changed = client.participant_change(cid, id, revision, payload).await;
    match changed.unwrap() {
        MembershipOutcome::Participant { participant, .. } => json!(participant.participant_id),
        _ => Value::Null,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn people_coming_and_going_never_hang_up_a_dialled_phone() {
    let ConfiguredInitial { f, peer, .. } = configured_initial(Some(0), 30).await;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client.create_conversation("steady-room", input).await;
    let room = room.unwrap();
    let phone = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap();
    let invite = Request {
        operation_id: "steady-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![phone.participant_id.clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    let admission = journal::Admission::arm(&f, &room.id, &invite.session_id);
    let database = rusqlite::Connection::open(&f.config.database).unwrap();
    let sent =
        crate::canonical_native_connections::signed_invite(&mut client, &invite).await;
    admission.wait(&database, false).await;
    // The caller hears that the phone accepted, before anything about media.
    crate::canonical_native_connections::acceptance_relay(
        &mut client,
        &invite,
        &phone.participant_id,
        &json!({"audio":["g.711-mu"]}),
        vec![sent.request],
    )
    .await;
    let answer = crate::canonical_native_connections::negotiate_av(&mut client, &room.id, "steady-offer", "steady-native", json!([
        {"id":"steady-voice","kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}
    ])).await;
    wait_native_operation(&f, &f.client.credential, &room.id, "steady-offer").await;
    let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    crate::canonical_native_connections::participants::flow(&client, handle, 1).await;
    let store = f.server.store.clone();
    tokio::time::timeout(Duration::from_secs(20), async {
        while store
            .session_started_template(&room.id, "native-session")
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the call with the phone starts");
    let newcomer = store.create_identity("steady-newcomer").unwrap().id;
    let hung_up = || peer.methods.lock().unwrap().contains(&Method::Bye);
    let mut manager = CanonicalClient::open(f.client.clone()).await.unwrap();
    for n in 0..8 {
        let add = json!({"type":"conversation.participant.add",
            "payload":{"identity_id":newcomer,"kind":"human","role":"observer"}});
        let added = change(&mut manager, &room.id, &format!("add-{n}"), add).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let remove = json!({"type":"conversation.participant.remove",
            "payload":{"participant_id":added,"reason":"done"}});
        change(&mut manager, &room.id, &format!("remove-{n}"), remove).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!hung_up(), "hung up in round {n}");
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!hung_up());
    assert_eq!(peer.unique(), 1, "nothing redials the phone");
    manager.shutdown().await.unwrap();
    client.close();
    f.server.shutdown().await.unwrap();
    assert!(hung_up());
}
