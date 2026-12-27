//! People join and leave the conversation while someone talks on a phone.
use super::*;
use connect_client::membership::MembershipOutcome;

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
async fn people_coming_and_going_never_hang_up_the_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (_transfer, _) = transfer_to_phone(&host, &call, &route, "steady-transfer").await;
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    let store = &host.server().store;
    let newcomer = store.create_identity("behaviour-newcomer").unwrap().id;
    let (config, _) = host.device(&host.owner.identity_id, "manager", &[]);
    let mut manager = CanonicalClient::open(config).await.unwrap();
    for n in 0..8 {
        let add = json!({"type":"conversation.participant.add",
            "payload":{"identity_id":newcomer,"kind":"human","role":"observer"}});
        let added = change(&mut manager, &call.cid, &format!("add-{n}"), add).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let remove = json!({"type":"conversation.participant.remove",
            "payload":{"participant_id":added,"reason":"done"}});
        change(&mut manager, &call.cid, &format!("remove-{n}"), remove).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!route.phone.received(Method::Bye), "hung up in round {n}");
    }
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone after the changes"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote after the changes"
    );
    assert!(!route.phone.received(Method::Bye));
    manager.shutdown().await.unwrap();
    close(call).await;
    host.finish().await;
}
