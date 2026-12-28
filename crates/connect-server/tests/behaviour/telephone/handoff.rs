//! A person moved their running call to a phone. The other person then hands
//! them to a third person. The phone stays on its one call.
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};

const TAKES: &str = "phone-handoff-taker";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_whose_call_moved_to_a_phone_is_handed_to_someone_else() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let identity = host
        .server()
        .store
        .create_identity("phone-handoff-taker")
        .unwrap()
        .id;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let participant = join_later(&host, &mut call, &identity).await;
    let (_, phone) = transfer_to_phone(&host, &call, &route, "move-before-handoff").await;

    let (mut taker, policy) = taker_connects(&host, &call, &identity).await;
    assert_eq!(
        phone_hears(&mut taker, &route.phone).await,
        0,
        "the phone hears a person who is only prepared"
    );
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "the phone lost its agent beside the preparation"
    );

    let target = (participant.as_str(), policy);
    let observes = OutgoingDisposition::Observe;
    let operation = "hand-the-moved-phone-over";
    hand_over(&host, &call, &phone, target, observes, operation).await;

    assert!(
        phone_hears(&mut taker, &route.phone).await > 30,
        "the phone does not hear its new agent"
    );
    assert!(
        hears_phone(&route.phone, &mut taker).await > 30,
        "the new agent does not hear the phone"
    );
    assert_eq!(
        phone_hears(&mut call.remote, &route.phone).await,
        0,
        "the phone still hears its former agent"
    );
    assert_eq!(route.phone.calls(), 1, "the phone was called again");
    assert!(!route.phone.received(Method::Bye));
    let _ = taker.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// The device of the person who takes over, and the policy of their offer.
async fn taker_connects(host: &Host, call: &Call, identity: &str) -> (Party, Value) {
    let (config, _) = host.device(identity, "taker", &["stream.subscribe", "session.handoff"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = prepare_audio(&mut client, &call.cid, "taker-offer", TAKES).await;
    wait_completed(host, &config.credential, &call.cid, "taker-offer").await;
    let taker = Party::new(client, TAKES, handle, 0x7461_6b65);
    let mut own = CanonicalHttpClient::open(host.http_config(&config.credential))
        .await
        .unwrap();
    let policy = own
        .operation_get("taker-offer", conversation_scope(&call.cid))
        .await
        .unwrap();
    let policy = serde_json::to_value(policy).unwrap()["record_id"].clone();
    (taker, policy)
}

/// The remote party hands the retained person to the taker.
async fn hand_over(
    host: &Host,
    call: &Call,
    retained: &str,
    (participant, policy): (&str, Value),
    outgoing: OutgoingDisposition,
    operation: &str,
) {
    let key = host.issue(&host.peer.identity_id, &["session.handoff"]);
    let mut agent = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    let command = TransitionCommand {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(REMOTE.into()),
        expected_revision: topology_revision(&host.owner, &call.cid).await,
        intent: TransitionIntent::Handoff {
            source_participant: call.remote_participant.clone(),
            target_participant: participant.into(),
            retained_connid: retained.into(),
            candidate_connid: Some(TAKES.into()),
            outgoing,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: [("policy_ref".to_owned(), policy)].into(),
    };
    agent
        .transition(command.clone())
        .await
        .expect("the handoff is admitted");
    wait_command_completed(
        host,
        &key.token,
        &call.cid,
        &command.operation_id,
        "session.handoff",
    )
    .await;
}

async fn speaks(party: &mut Party) {
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    loop {
        tick.tick().await;
        let _ = party.speak();
    }
}

/// The rights of a pair on two devices do not follow a handoff to a phone.
/// Somebody who was handed over on their device goes on with that device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_moves_to_a_phone_beside_a_new_agent_on_a_device() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let store = &host.server().store;
    let identity = store.create_identity("device-handoff-taker").unwrap().id;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let participant = join_later(&host, &mut call, &identity).await;
    let (mut taker, policy) = taker_connects(&host, &call, &identity).await;
    let target = (participant.as_str(), policy);
    // The new agent's own voice proves their line.
    let (leaves, operation) = (OutgoingDisposition::Leave, "hand-the-device-over");
    tokio::select! {
        () = hand_over(&host, &call, OLD, target, leaves, operation) => {}
        () = speaks(&mut taker) => unreachable!(),
    }
    assert!(hears(&mut call.old, &mut taker).await, "old→taker before");
    assert!(hears(&mut taker, &mut call.old).await, "taker→old before");

    let revision = topology_revision(&host.owner, &call.cid).await;
    let mut command = replace_command("phone-after-handoff", &call.cid, revision, &route.endpoint);
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    *retained_connid = TAKES.into();
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    // Told at once or in the operation's result, and the phone never rings.
    if controller.http.transition(command.clone()).await.is_ok() {
        let done = settle(&mut controller, &command).await;
        assert_eq!(state_of(&done), "failed", "{done:?}");
        observe("phone-after-handoff", format!("{:?}", done.problem));
    }
    assert!(!route.phone.received(Method::Invite), "a phone was called");
    assert!(hears(&mut call.old, &mut taker).await, "old→taker after");
    assert!(hears(&mut taker, &mut call.old).await, "taker→old after");
    let _ = taker.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// Add a person to the running call. Their device connects afterwards.
async fn join_later(host: &Host, call: &mut Call, identity: &str) -> String {
    use connect_client::membership::MembershipOutcome;
    use connect_client::session_control::{Action, Request};
    let rooms = call.old.client.list_conversations(Default::default()).await;
    let room = rooms
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id == call.cid)
        .unwrap();
    let added = call
        .old
        .client
        .participant_change(
            &call.cid,
            "add-taker",
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":"human","role":"consultant"}),
            ),
        )
        .await
        .unwrap();
    let MembershipOutcome::Participant { participant, .. } = added else {
        panic!("not added: {added:?}")
    };
    let participant = participant.participant_id;
    let media = json!({"audio":["g.711-mu"]});
    let request = |operation: &str, revision, action| Request {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    };
    let invite = request(
        "invite-taker",
        topology_revision(&host.owner, &call.cid).await,
        Action::Invite {
            participants: vec![participant.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: media.clone(),
        },
    );
    call.old.client.session_command(invite).await.unwrap();
    let accept = request(
        "accept-taker",
        topology_revision(&host.owner, &call.cid).await,
        Action::Accept {
            capabilities: media,
        },
    );
    let key = host.issue(identity, &[]);
    let mut taker = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    taker.session_command(accept).await.unwrap();
    participant
}
