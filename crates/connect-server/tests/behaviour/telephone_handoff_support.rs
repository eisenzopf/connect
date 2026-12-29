//! What the handoff tests beside a phone share: the person who takes over
//! joins and connects, and the agent hands the retained person to them. The
//! text is the one that stood in telephone/handoff.rs.
#![allow(dead_code)]

use super::replace_harness::*;
use super::sip_harness::*;
use super::telephone_shared::*;
use connect_client::canonical::{CanonicalClient, CanonicalHttpClient};
use connect_protocol::transitions::{
    OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
};
use serde_json::{json, Value};
use std::time::Duration;

pub const TAKES: &str = "phone-handoff-taker";

/// The device of the person who takes over, and the policy of their offer.
pub async fn taker_connects(host: &Host, call: &Call, identity: &str) -> (Party, Value) {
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
pub async fn hand_over(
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

pub async fn speaks(party: &mut Party) {
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    loop {
        tick.tick().await;
        let _ = party.speak();
    }
}

/// Add a person to the running call. Their device connects afterwards.
pub async fn join_later(host: &Host, call: &mut Call, identity: &str) -> String {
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
