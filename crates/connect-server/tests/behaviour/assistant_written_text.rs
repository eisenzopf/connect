//! Text that somebody writes in the Conversation during a call reaches the
//! provider call that is running. Connect does not do this yet: a call gets
//! the text that exists when it is created (docs/engineering/
//! gate-6-follow-ups.md, "Hosted assistant: text written in the conversation
//! during a call"). These two tests say what the capability must do and fail
//! until it exists. They are a program of their own so that the assistant
//! program holds only what Connect does today.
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

#[path = "connection_offer_support.rs"]
mod connection_offer_support;
use connection_offer_support::*;

#[path = "assistant_support.rs"]
mod assistant_support;
use assistant_support::*;

#[path = "assistant_shared.rs"]
mod shared;
use shared::*;

#[path = "assistant_group_support.rs"]
mod group_support;
use group_support::*;

#[tokio::test]
async fn the_same_call_goes_on_when_someone_leaves() {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    let (mut extra, _, identity) = r.extras.remove(0);
    let participant = r.participants[&identity].clone();
    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let (f, cid) = (&r.f, r.cid.clone());
    let ((), during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        leaves(&mut extra, f, &cid, &participant).await;
    })
    .await;
    assert_continuous("someone leaves", &idle, &during);
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the provider still hears the people who remain"
    );
    // What is written now reaches the same call as an update.
    says(&mut r, "after-leaving", "written after someone left").await;
    a.provider.told(0, "written after someone left").await;
    assert_eq!(
        (a.provider.creates(), a.provider.ends()),
        (1, 0),
        "the provider call was replaced"
    );
    assert_eq!(
        host.status(&cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::ContextReady)
    );
    extra.close();
    finish(r, ai).await;
}

#[tokio::test]
async fn two_people_who_join_together_get_one_new_call() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    join(&mut r, &a, &mut ai, &host).await;
    let mut first = newcomer(&r, "first", 95).await;
    let mut second = newcomer(&r, "second", 96).await;
    first.invited(&r.f, &r.cid).await;
    second.invited(&r.f, &r.cid).await;
    a.provider
        .hold_end
        .store(true, std::sync::atomic::Ordering::SeqCst);
    first.joins(&r.f, &r.cid).await;
    a.provider.ending.notified().await;
    second.joins(&r.f, &r.cid).await;
    a.provider.confirm_end.notify_one();
    a.provider.created(2).await;
    reaches(&host, &r.cid, &a, ready).await;
    says(&mut r, "for-both", "written for both newcomers").await;
    a.provider.told(1, "written for both newcomers").await;
    assert_eq!((a.provider.creates(), a.provider.ends()), (2, 1));
    first.client.close();
    second.client.close();
    finish(r, ai).await;
}
