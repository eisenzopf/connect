//! What the assistant tests of more than one program share: inviting the
//! assistant, its acceptance, and the receipts of a public Session.
use super::*;

pub(super) fn payload(kind: &str, value: Value) -> rvoip_uctp::v2::payloads::Payload {
    serde_json::from_value(json!({"type":kind,"payload":value})).unwrap()
}

pub(super) fn public_session(receipts: &[ContextDelivery]) -> Vec<&ContextDelivery> {
    receipts
        .iter()
        .filter(|d| {
            d.session_id.as_deref() == Some(SESSION)
                && d.destination
                    .as_ref()
                    .is_some_and(|dest| dest.purpose == ContextDeliveryPurpose::PublicSession)
        })
        .collect()
}

/// Invite the assistant and have it accept; returns once the host settled.
pub(super) async fn join(
    r: &mut Room,
    a: &Assistant,
    ai: &mut CanonicalClient,
    host: &connect_server::assistant_vapi::PublicVapiCoordinator,
) -> AssistantVapiStatus {
    accept(r, a, ai, host).await;
    settled(host, &r.cid, a).await
}

/// Invite the assistant and have it accept. Returns the acceptance as sent.
pub(super) async fn accept(
    r: &mut Room,
    a: &Assistant,
    ai: &mut CanonicalClient,
    host: &connect_server::assistant_vapi::PublicVapiCoordinator,
) -> Request {
    r.host
        .session_command(invite_request(
            &r.cid,
            "assistant-invite",
            &a.participant,
            topology(&r.f, &r.cid).await,
        ))
        .await
        .unwrap();
    assert_eq!(
        host.job_count(),
        0,
        "an invitation alone starts no provider"
    );
    let request = accept_request(
        &r.cid,
        "assistant-accept",
        &a.participant,
        topology(&r.f, &r.cid).await,
    );
    ai.session_command(request.clone()).await.unwrap();
    request
}
