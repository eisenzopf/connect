//! A revoked task grant must cancel an actual unanswered loopback SIP INVITE.
#![allow(clippy::unwrap_used)]
mod gate3_support;
#[path = "support/invite_peer.rs"]
mod invite_peer;
#[path = "support/outbound_sip.rs"]
mod outbound_sip;
use connect_protocol::{tasks::*, Operation, Outcome};
use outbound_sip::OutboundHarness;
use rvoip_sip::{Config, StreamPeer};
use std::time::Duration;

struct TaskCall {
    task_id: String,
    leg_id: String,
    invocation: connect_store::TaskInvocation,
    request: TaskRequest,
}

/// Dial `destination` for a task that ends in `lifetime` seconds.
fn dial_for_task(h: &OutboundHarness, destination: String, lifetime: i64) -> TaskCall {
    let now = chrono::Utc::now().timestamp();
    let TaskOutcome::Record(task) = h
        .server
        .store
        .execute_task(
            &h.owner_credential_id,
            &TaskRequest::new(TaskCommand::Create {
                request_id: "task".into(),
                definition: TaskDefinition {
                    conversation_id: h.conversation_id.clone(),
                    scope: TaskScope {
                        operations: vec![TaskPermission::SipDial],
                        recipients: vec![h.participant_id.clone()],
                        sms_enrollments: Vec::new(),
                    },
                    expires_at: now + lifetime,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap()
    else {
        panic!("task")
    };
    let binding = InvocationBinding {
        kind: InvocationKind::Native,
        adapter: "fixture".into(),
        external_id: "sip-task-invocation".into(),
    };
    h.server
        .store
        .register_task_binding(&h.owner_credential_id, &task.id, &binding)
        .unwrap();
    let grant = h
        .server
        .store
        .issue_task_grant(
            &h.owner_credential_id,
            "grant",
            &GrantDefinition {
                task_id: task.id.clone(),
                binding: binding.clone(),
                operations: vec![TaskPermission::SipDial],
                expires_at: now + lifetime.min(120),
            },
        )
        .unwrap();
    let invocation = h
        .server
        .store
        .authenticate_task_grant(grant.expose_secret(), &binding)
        .unwrap();
    let request = TaskRequest::new(TaskCommand::Invoke {
        request_id: "task-dial".into(),
        task_id: task.id.clone(),
        step_id: "call".into(),
        operation: Box::new(Operation::SipDial {
            request_id: "task-dial".into(),
            conversation_id: h.conversation_id.clone(),
            session_id: h.session_id.clone(),
            destination,
        }),
        reply_to: None,
        wait_for_reply: false,
    });
    let TaskOutcome::Tool(TaskToolResult::Pending {
        effect_id: Some(effect_id),
        ..
    }) = h
        .server
        .store
        .execute_task_invocation(&invocation, &request)
        .unwrap()
    else {
        panic!("pending")
    };
    let read = TaskRequest::new(TaskCommand::EffectGet {
        task_id: task.id.clone(),
        effect_id,
    });
    let TaskOutcome::Effect(effect) = h
        .server
        .store
        .execute_task(&h.owner_credential_id, &read)
        .unwrap()
    else {
        panic!("effect")
    };
    let Outcome::SipLeg(leg) = *effect.outcome.unwrap() else {
        panic!("leg")
    };
    TaskCall {
        task_id: task.id,
        leg_id: leg.id,
        invocation,
        request,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn task_cancel_after_invite_reaches_the_peer_and_preserves_conversation() {
    let mut h = OutboundHarness::start().await;
    let address = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut peer = StreamPeer::with_config(Config::local("task-peer", address.port()))
        .await
        .unwrap();
    let TaskCall {
        task_id,
        leg_id,
        invocation,
        request,
    } = dial_for_task(&h, format!("sip:peer@{address}"), 600);
    let incoming = tokio::time::timeout(Duration::from_secs(5), peer.wait_for_incoming())
        .await
        .unwrap()
        .unwrap()
        .defer(Duration::from_secs(10));
    h.server
        .store
        .execute_task(
            &h.owner_credential_id,
            &TaskRequest::new(TaskCommand::Cancel {
                request_id: "cancel".into(),
                task_id: task_id.clone(),
                reason: None,
            }),
        )
        .unwrap();
    incoming
        .wait_for_cancelled(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = h
                .client
                .sip_status(&h.conversation_id, &leg_id)
                .await
                .unwrap();
            if current.state == "cancelled" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        h.server
            .store
            .execute_task_invocation(&invocation, &request)
            .unwrap_err()
            .code,
        "forbidden"
    );
    // A call/task terminal state does not end the persistent conversation.
    h.execute(Operation::Send {
        request_id: "after-cancel".into(),
        conversation_id: h.conversation_id.clone(),
        message: connect_protocol::messages::MessageDraft::text_all("The conversation continues."),
    });
    drop(incoming);
    peer.shutdown().await.unwrap();
    h.shutdown().await;
}

fn end(h: &OutboundHarness, leg: &str) {
    h.execute(Operation::SipEnd {
        request_id: "end-ringing".into(),
        conversation_id: h.conversation_id.clone(),
        sip_leg_id: leg.into(),
    });
}

/// Without a task the call has no deadline of its own, so the general limit of
/// 180 seconds applies. A retry continues that time and does not start again.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_call_rings_for_the_general_limit_and_a_retry_states_what_is_left() {
    use rvoip_sip_core::prelude::StatusCode;
    for challenge in [
        StatusCode::Unauthorized,
        StatusCode::ProxyAuthenticationRequired,
    ] {
        let mut peer = invite_peer::InvitePeer::start(challenge).await;
        let h = OutboundHarness::with_trunk(Some(peer.trunk())).await;
        let Outcome::SipLeg(leg) = h.execute(Operation::SipDial {
            request_id: "ring".into(),
            conversation_id: h.conversation_id.clone(),
            session_id: h.session_id.clone(),
            destination: format!("sip:callee@{}", peer.address),
        }) else {
            panic!("leg")
        };
        assert_eq!(peer.retried().await, 180);
        end(&h, &leg.id);
        peer.cancelled().await;
        h.shutdown().await;
    }
}

/// A task that ends sooner than the general limit also ends the ringing.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_for_a_task_rings_no_longer_than_the_task_lasts() {
    use rvoip_sip_core::prelude::StatusCode;
    let mut peer = invite_peer::InvitePeer::start(StatusCode::Unauthorized).await;
    let h = OutboundHarness::with_trunk(Some(peer.trunk())).await;
    let call = dial_for_task(&h, format!("sip:callee@{}", peer.address), 90);
    let stated = peer.retried().await;
    assert!((85..=90).contains(&stated), "ninety seconds: {stated}");
    end(&h, &call.leg_id);
    peer.cancelled().await;
    h.shutdown().await;
}
