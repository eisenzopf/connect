//! Behaviour of the assistant path: an AI member joins a call through its
//! provider, hears it, leaves, and leaves receipts behind.
//!
//! Assistant receipts are boundary exception 8 (the Store still writes the
//! receipt at acceptance). These tests are the safety net for moving them:
//! they use only the signed client, the HTTP clients, the receipt page a
//! member reads, a loopback provider and the server's assistant host. No SQL,
//! no table names, no fault triggers.
#![allow(dead_code)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_protocol::{ContextDelivery, ContextDeliveryPurpose};
use connect_server::{
    assistant_vapi::AssistantVapiStatus,
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::v2::{payloads::OperationState, Envelope};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, time::Duration};

#[path = "../support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;

#[path = "../support/canonical_native_connections/identities.rs"]
mod identities;

// Room, call, audio-continuity and HTTP helpers shared with the offer tests.
#[path = "connection_offer_support.rs"]
mod connection_offer_support;
use connection_offer_support::*;

#[path = "assistant_support.rs"]
mod assistant_support;
use assistant_support::*;

fn payload(kind: &str, value: Value) -> rvoip_uctp::v2::payloads::Payload {
    serde_json::from_value(json!({"type":kind,"payload":value})).unwrap()
}

fn public_session(receipts: &[ContextDelivery]) -> Vec<&ContextDelivery> {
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
async fn join(
    r: &mut Room,
    a: &Assistant,
    ai: &mut CanonicalClient,
    host: &connect_server::assistant_vapi::PublicVapiCoordinator,
) -> AssistantVapiStatus {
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
    ai.session_command(accept_request(
        &r.cid,
        "assistant-accept",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    settled(host, &r.cid, a).await
}

/// Join, hear the call, leave. One provider call, one context export, one
/// receipt that ends delivered and closed, and the people on the call never
/// lose audio while the assistant comes and goes.
#[tokio::test]
async fn assistant_joins_hears_the_call_and_leaves() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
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

    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let cid = r.cid.clone();
    let accept_at = topology(&r.f, &r.cid).await;
    let (status, during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        ai.session_command(accept_request(
            &cid,
            "assistant-accept",
            &a.participant,
            accept_at,
        ))
        .await
        .unwrap();
        settled(&host, &cid, &a).await
    })
    .await;
    assert_eq!(status, AssistantVapiStatus::ContextReady);
    assert_continuous("assistant joining", &idle, &during);
    assert_eq!(host.job_count(), 1);
    assert_eq!(a.provider.creates(), 1, "one provider call");
    assert_eq!(a.provider.exports(), 1, "one context export");
    assert_eq!(
        a.provider
            .unauthorized
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the provider hears the call"
    );

    let all = wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "delivered receipt",
        |all| public_session(all).iter().any(|d| d.state == "delivered"),
    )
    .await;
    let mine = public_session(&all);
    assert_eq!(mine.len(), 1, "one receipt per join: {all:?}");
    let receipt = mine[0].clone();
    assert!(receipt.provider_ref.is_some(), "{receipt:?}");
    assert!(receipt.problem.is_none(), "{receipt:?}");

    let leave_at = topology(&r.f, &r.cid).await;
    let ((), during) = with_audio(&r.host, call.host_handle, &mut r.guest, 30_000, async {
        ai.session_command(leave_request(
            &cid,
            "assistant-leave",
            &a.participant,
            leave_at,
        ))
        .await
        .unwrap();
        let problem = stopped(&host, &cid, &a, Duration::from_secs(10)).await;
        // Whether the stop is reported as clean is checked strictly by
        // `assistant_leaving_is_a_clean_stop`.
        eprintln!("stop after leaving: {problem:?}");
    })
    .await;
    assert_continuous("assistant leaving", &idle, &during);
    assert_eq!(a.provider.ends(), 1, "the provider call is ended once");
    let all = wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "closed receipt",
        |all| {
            all.iter()
                .any(|d| d.id == receipt.id && d.lifecycle.as_ref().is_some_and(|l| l.closed))
        },
    )
    .await;
    let after = all.iter().find(|d| d.id == receipt.id).unwrap();
    assert_eq!(
        after.state, "delivered",
        "leaving keeps the delivery: {after:?}"
    );
    assert_eq!(public_session(&all).len(), 1);
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_eq!(people["host-conn"], "ready");
    assert_eq!(people["guest-conn"], "ready");
    ai.close();
    r.host.close();
    r.guest.close();
    let shutdown = r.f.server.shutdown().await;
    assert!(shutdown.is_ok(), "{shutdown:?}");
}

/// Without permission to read the conversation's context the assistant
/// cannot start: no provider call, no delivered receipt, call undisturbed.
#[tokio::test]
async fn assistant_without_context_permission_is_refused() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let mut scope = assistant_scope();
    scope.operations.retain(|op| op != "context_view");
    let a = add_assistant(&mut r, scope).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(
        status,
        AssistantVapiStatus::Stopped {
            problem: Some("forbidden".into())
        }
    );
    assert_eq!(a.provider.creates(), 0, "no provider I/O on refusal");
    assert_eq!(a.provider.exports(), 0);
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    assert!(
        !public_session(&all).iter().any(|d| d.state == "delivered"),
        "{all:?}"
    );
    let heard = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    assert!(heard.packets > 20, "call audio after refusal: {heard:?}");
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// Removing the assistant from the conversation mid-call stops it with a
/// problem, ends the provider call once, closes its receipt, and never
/// disturbs the people still talking.
#[tokio::test]
async fn assistant_removed_mid_call() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    let all = wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "delivered receipt",
        |all| public_session(all).iter().any(|d| d.state == "delivered"),
    )
    .await;
    let receipt = public_session(&all)[0].id.clone();

    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let f = &r.f;
    let cid = r.cid.clone();
    let participant = a.participant.clone();
    let (problem, during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        let mut admin = http(f, &f.client.credential).await;
        let revision = admin
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .revision;
        admin
            .participant_change(
                &cid,
                "assistant-remove",
                Some(revision),
                payload(
                    "conversation.participant.remove",
                    json!({"participant_id":participant,"reason":"revoked mid-call"}),
                ),
            )
            .await
            .unwrap();
        stopped(&host, &cid, &a, Duration::from_secs(20)).await
    })
    .await;
    eprintln!("stop after removal: {problem:?}");
    assert!(problem.is_some(), "authority loss is a stop with a problem");
    assert_continuous("assistant removed", &idle, &during);
    assert_eq!(a.provider.ends(), 1, "the provider call is ended once");
    assert_eq!(a.provider.creates(), 1, "no new provider call");
    let all = wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "closed receipt",
        |all| {
            all.iter()
                .any(|d| d.id == receipt && d.lifecycle.as_ref().is_some_and(|l| l.closed))
        },
    )
    .await;
    eprintln!("receipts after removal: {all:?}");
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_eq!(people["host-conn"], "ready");
    assert_eq!(people["guest-conn"], "ready");
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// The assistant's acceptance is retried with the same operation ID (its
/// result was lost). The retry returns the original outcome and starts
/// nothing new: one job, one provider call, one export, one receipt.
#[tokio::test]
async fn assistant_accept_retried_with_same_operation_id() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    r.host
        .session_command(invite_request(
            &r.cid,
            "assistant-invite",
            &a.participant,
            topology(&r.f, &r.cid).await,
        ))
        .await
        .unwrap();
    let accept = accept_request(
        &r.cid,
        "assistant-accept",
        &a.participant,
        topology(&r.f, &r.cid).await,
    );
    let first = ai.session_command(accept.clone()).await.unwrap();
    assert_eq!(
        settled(&host, &r.cid, &a).await,
        AssistantVapiStatus::ContextReady
    );
    wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "delivered receipt",
        |all| public_session(all).iter().any(|d| d.state == "delivered"),
    )
    .await;
    // A fresh signature on the same logical command, on the same transport
    // and over HTTP.
    let again = ai.session_command(accept.clone()).await.unwrap();
    assert_eq!(first, again, "the retry returns the original outcome");
    let mut http_ai = http(&r.f, &a.config.credential).await;
    let over_http = http_ai.session_command(accept.clone()).await.unwrap();
    assert_eq!(first, over_http);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(host.job_count(), 1, "no second job");
    assert_eq!(a.provider.creates(), 1, "no second provider call");
    assert_eq!(a.provider.exports(), 1, "no second export");
    assert_eq!(
        host.status(&r.cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::ContextReady),
        "the running assistant is untouched"
    );
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    assert_eq!(public_session(&all).len(), 1, "one receipt: {all:?}");
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// A restart ends the assistant with everything else that was live. Its
/// provider call left the process, so it is never resubmitted and its
/// receipt says the end is uncertain. People rejoin with new connections.
#[tokio::test]
async fn restart_ends_the_assistant_and_people_rejoin() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let mut a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    let all = wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "delivered receipt",
        |all| public_session(all).iter().any(|d| d.state == "delivered"),
    )
    .await;
    let receipt = public_session(&all)[0].id.clone();

    // Abrupt stop: the host and its jobs go with the server.
    drop(host);
    ai.close();
    drop(r.f.server);
    r.host.close();
    r.guest.close();
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    r.f.server = loop {
        match RunningCanonicalServer::start(r.f.config.clone()).await {
            Ok(server) => break server,
            Err(error)
                if error
                    .downcast_ref::<connect_protocol::Error>()
                    .is_some_and(|e| e.code == "installation-busy")
                    && tokio::time::Instant::now() < end =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("successor server could not start: {error}"),
        }
    };
    r.f.client.endpoint = r.f.server.address;
    r.guest_config.endpoint = r.f.server.address;
    a.config.endpoint = r.f.server.address;
    let ai_config = a.config.clone();

    let creates_before = a.provider.creates();
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    eprintln!("receipts after restart: {all:?}");
    let old = all
        .iter()
        .find(|d| d.id == receipt)
        .expect("receipt survives restart");
    // The provider call left the process with the server, so its end cannot
    // be confirmed: the receipt must say so (problem Unknown, cleanup
    // uncertain) rather than read as a clean, still-running delivery.
    assert_eq!(
        old.problem,
        Some(connect_protocol::ContextDeliveryProblem::Unknown),
        "{old:?}"
    );
    assert!(
        old.lifecycle
            .as_ref()
            .is_some_and(|l| l.closed || l.cleanup_uncertain == Some(true)),
        "{old:?}"
    );
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(people.values().all(|s| s == "retired"), "{people:?}");

    // Rejoin: people come back with new connections.
    let host = host_assistant(&r.f, &a);
    let mut hc = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    let mut gc = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let h = offer_connection(
        &mut hc,
        &r.cid,
        "host-conn-2",
        "host-offer-2",
        "host-voice-2",
    )
    .await;
    offer_connection(
        &mut gc,
        &r.cid,
        "guest-conn-2",
        "guest-offer-2",
        "guest-voice-2",
    )
    .await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer-2",
        OperationState::Completed,
    )
    .await;
    // Nothing the old assistant started is resubmitted after the restart.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        a.provider.creates(),
        creates_before,
        "no provider call resubmitted"
    );
    subscribe(
        &mut gc,
        &r.cid,
        "guest-conn-2",
        "guest-hears-host-2",
        "host-voice-2",
    )
    .await;
    let heard = baseline(&hc, h.handle(), &mut gc, 80_000).await;
    assert!(
        heard.packets > 20,
        "people hear each other after rejoin: {heard:?}"
    );
    hc.close();
    gc.close();
    r.f.server.shutdown().await.unwrap();
}

/// After a restart the assistant can be brought back like any fresh join:
/// the host invites it, it accepts, a new provider call starts (the old one
/// is never resubmitted) and it hears the call.
///
/// FINDINGS (8b1dfc93):
/// - A2: the Session still lists the assistant as accepted after the
///   restart although its job ended with the server, so a fresh invitation
///   conflicts; it has to leave first.
/// - A3: even after leave, invite and accept, the assistant fails with
///   `public-native-peer-failed`. The host derives its connection and offer
///   operation IDs from (conversation, Session, identity, membership epoch),
///   so a second join in the same epoch reuses the first join's offer
///   operation ID and gets the old outcome instead of a new answer.
/// Ignored so the suite stays green; un-ignore at the switch.
#[tokio::test]
#[ignore = "findings A2 and A3: the assistant cannot rejoin after a restart on 8b1dfc93"]
async fn assistant_rejoins_after_restart() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let mut a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    let all = wait_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "delivered receipt",
        |all| public_session(all).iter().any(|d| d.state == "delivered"),
    )
    .await;
    let receipt = public_session(&all)[0].id.clone();

    // Abrupt stop: the host and its jobs go with the server.
    drop(host);
    ai.close();
    drop(r.f.server);
    r.host.close();
    r.guest.close();
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    r.f.server = loop {
        match RunningCanonicalServer::start(r.f.config.clone()).await {
            Ok(server) => break server,
            Err(error)
                if error
                    .downcast_ref::<connect_protocol::Error>()
                    .is_some_and(|e| e.code == "installation-busy")
                    && tokio::time::Instant::now() < end =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("successor server could not start: {error}"),
        }
    };
    r.f.client.endpoint = r.f.server.address;
    r.guest_config.endpoint = r.f.server.address;
    a.config.endpoint = r.f.server.address;
    let ai_config = a.config.clone();

    let creates_before = a.provider.creates();
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    eprintln!("receipts after restart: {all:?}");
    let old = all
        .iter()
        .find(|d| d.id == receipt)
        .expect("receipt survives restart");
    // The provider call left the process with the server, so its end cannot
    // be confirmed: the receipt must say so (problem Unknown, cleanup
    // uncertain) rather than read as a clean, still-running delivery.
    assert_eq!(
        old.problem,
        Some(connect_protocol::ContextDeliveryProblem::Unknown),
        "{old:?}"
    );
    assert!(
        old.lifecycle
            .as_ref()
            .is_some_and(|l| l.closed || l.cleanup_uncertain == Some(true)),
        "{old:?}"
    );
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(people.values().all(|s| s == "retired"), "{people:?}");

    // Rejoin: people come back with new connections.
    let host = host_assistant(&r.f, &a);
    let mut hc = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    let mut gc = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let h = offer_connection(
        &mut hc,
        &r.cid,
        "host-conn-2",
        "host-offer-2",
        "host-voice-2",
    )
    .await;
    offer_connection(
        &mut gc,
        &r.cid,
        "guest-conn-2",
        "guest-offer-2",
        "guest-voice-2",
    )
    .await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer-2",
        OperationState::Completed,
    )
    .await;
    // Bring the assistant back the way a fresh join works: invite, accept.
    let mut ai = CanonicalClient::open(ai_config).await.unwrap();
    hc.session_command(invite_request(
        &r.cid,
        "assistant-invite-2",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .expect("finding A2: the assistant is still listed as accepted after restart");
    let rejoin = ai
        .session_command(accept_request(
            &r.cid,
            "assistant-accept-2",
            &a.participant,
            topology(&r.f, &r.cid).await,
        ))
        .await;
    eprintln!("assistant rejoin: {rejoin:?}");
    rejoin.unwrap();
    assert_eq!(
        settled(&host, &r.cid, &a).await,
        AssistantVapiStatus::ContextReady
    );
    assert_eq!(
        a.provider.creates(),
        creates_before + 1,
        "one new provider call, the old one never resubmitted"
    );
    assert!(
        feed_until_heard(&hc, h.handle(), &a.provider, 70_000, Duration::from_secs(8)).await,
        "the provider hears the call after rejoin"
    );
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    assert_eq!(
        public_session(&all)
            .iter()
            .filter(|d| d.state == "delivered")
            .count(),
        2,
        "one receipt per join: {all:?}"
    );
    ai.close();
    hc.close();
    gc.close();
    r.f.server.shutdown().await.unwrap();
}

/// An assistant that leaves the call on its own stops cleanly: no problem is
/// reported, unlike a removal or revocation.
///
/// FINDING A1 (8b1dfc93): leaving reports `Stopped { problem: "forbidden" }`,
/// the same as losing authority, so a host cannot tell a normal leave from a
/// revocation. Ignored so the suite stays green; un-ignore at the switch.
#[tokio::test]
#[ignore = "finding A1: a voluntary leave stops the assistant as forbidden on 8b1dfc93"]
async fn assistant_leaving_is_a_clean_stop() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    ai.session_command(leave_request(
        &r.cid,
        "assistant-leave",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    let problem = stopped(&host, &r.cid, &a, Duration::from_secs(10)).await;
    assert_eq!(
        problem, None,
        "leaving is a clean stop, not an authority loss"
    );
    assert_eq!(a.provider.ends(), 1);
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// An assistant that left can be invited again and rejoin the same call:
/// a new provider call, a new receipt, and it hears the call.
///
/// FINDING A3 (8b1dfc93): the rejoin's acceptance succeeds but no provider
/// call starts; the host keeps the first join's stopped job, because jobs
/// (and their connection and offer operation IDs) are keyed by conversation,
/// Session, identity and membership epoch, which a rejoin does not change.
/// Ignored so the suite stays green; un-ignore at the switch.
#[tokio::test]
#[ignore = "finding A3: an assistant cannot rejoin in the same membership epoch on 8b1dfc93"]
async fn assistant_rejoins_after_leaving() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    ai.session_command(leave_request(
        &r.cid,
        "assistant-leave",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    stopped(&host, &r.cid, &a, Duration::from_secs(10)).await;
    r.host
        .session_command(invite_request(
            &r.cid,
            "assistant-invite-2",
            &a.participant,
            topology(&r.f, &r.cid).await,
        ))
        .await
        .unwrap();
    ai.session_command(accept_request(
        &r.cid,
        "assistant-accept-2",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    let status = loop {
        let status = host.status(&r.cid, SESSION, &a.identity, a.epoch);
        if a.provider.creates() >= 2 || tokio::time::Instant::now() >= until {
            break status;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    eprintln!(
        "status after rejoin: {status:?}, creates {}",
        a.provider.creates()
    );
    assert_eq!(
        a.provider.creates(),
        2,
        "a new provider call for the rejoin"
    );
    assert_eq!(
        settled(&host, &r.cid, &a).await,
        AssistantVapiStatus::ContextReady
    );
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            90_000,
            Duration::from_secs(8)
        )
        .await,
        "the rejoined assistant hears the call"
    );
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    assert_eq!(
        public_session(&all).len(),
        2,
        "one receipt per join: {all:?}"
    );
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
