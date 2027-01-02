//! What an assistant on a call writes: the call at its provider, its context,
//! its departure. The budgets are the journal paths (JRN) of
//! docs/developer/validation/storage.html.
#![recursion_limit = "256"]
#![cfg(feature = "test-support")]
#![allow(clippy::unwrap_used, dead_code, unused_imports)]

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

#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;

#[path = "support/canonical_native_connections/identities.rs"]
mod identities;

// Room, call, audio-continuity and HTTP helpers shared with the offer tests.
#[path = "behaviour/connection_offer_support.rs"]
mod connection_offer_support;
use connection_offer_support::*;

#[path = "behaviour/assistant_support.rs"]
mod assistant_support;
use assistant_support::*;

#[path = "support/transaction_meter.rs"]
mod transaction_meter;
use transaction_meter::{Lookups, Meter};

/// What this person reads about the assistant's context, and every event kind.
async fn told(f: &Fixture, credential: &str, cid: &str, after: &str) -> Vec<Value> {
    let store = f.server.store.clone();
    let (credential, cid) = (credential.to_owned(), cid.to_owned());
    let mut query = connect_protocol::events::EventQuery {
        after: Some(after.into()),
        ..Default::default()
    };
    tokio::task::spawn_blocking(move || {
        let reader = store.authenticate(&credential).unwrap().credential_id;
        let mut found = vec![];
        loop {
            let page = store
                .conversation_events(&reader, &cid, query.clone())
                .unwrap();
            assert!(!page.resync_required);
            found.extend(page.events.iter().map(|e| serde_json::to_value(e).unwrap()));
            if !page.has_more {
                return found;
            }
            query.after = Some(page.cursor);
        }
    })
    .await
    .unwrap()
}

/// The receipts of an assistant's context are promised to the people who heard
/// the call and may read its context (contracts/connect-control-v1.md,
/// `context_deliveries`). Nobody else learns of the provider call or export.
/// Once for each time the call's context is read, with five statements more.
const OF_THE_CONTEXT: &str = "SELECT COALESCE(MAX(sequence)";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_people_on_the_call_who_may_read_context_are_told_of_it() {
    let mut blind = guest_scope();
    blind.operations.retain(|o| o != "context_view");
    let mut r = room(guest_scope(), vec![blind]).await;
    establish_call(&mut r).await;
    // A member of the conversation who never was on this call.
    let outsider = create_identity(&r.f, "outsider").await;
    let mut admin = http(&r.f, &r.f.client.credential).await;
    let now = json!({});
    let revision = admin
        .conversation_snapshot(&r.cid, serde_json::from_value(now).unwrap())
        .await
        .unwrap()
        .revision;
    admin
        .participant_change(
            &r.cid,
            "outsider-member",
            Some(revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":outsider,"kind":"external","role":"participant"}),
            ),
        )
        .await
        .unwrap();
    let outsider =
        identities::party_with_scope(&r.f, &outsider, 302, vec!["audio".into()], guest_scope());
    let a = add_assistant(&mut r, assistant_scope()).await;
    let readers = [
        ("host", r.f.client.credential.clone()),
        ("guest", r.guest_config.credential.clone()),
        (
            "on the call, may not read context",
            r.extras[0].1.credential.clone(),
        ),
        ("never on the call", outsider.credential.clone()),
        ("assistant", a.config.credential.clone()),
    ];
    let mut since = vec![];
    for (_, credential) in &readers {
        let mut client = http(&r.f, credential).await;
        let all = serde_json::from_value(json!({})).unwrap();
        since.push(
            client
                .conversation_snapshot(&r.cid, all)
                .await
                .unwrap()
                .cursor,
        );
    }
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let revision = topology(&r.f, &r.cid).await;
    r.host
        .session_command(invite_request(
            &r.cid,
            "assistant-invite",
            &a.participant,
            revision,
        ))
        .await
        .unwrap();
    let revision = topology(&r.f, &r.cid).await;
    ai.session_command(accept_request(
        &r.cid,
        "assistant-accept",
        &a.participant,
        revision,
    ))
    .await
    .unwrap();
    assert_eq!(
        settled(&host, &r.cid, &a).await,
        AssistantVapiStatus::ContextReady
    );
    for ((who, credential), since) in readers.iter().zip(&since) {
        let receipts: Vec<Value> = told(&r.f, credential, &r.cid, since)
            .await
            .into_iter()
            .filter(|e| e["kind"] == "context_delivery")
            .collect();
        let expected = match *who {
            "host" | "guest" | "assistant" => 3,
            _ => 0,
        };
        assert_eq!(receipts.len(), expected, "{who}");
        // A notice names the receipt. Its text needs `context_view` again.
        for receipt in receipts {
            let data = receipt["data"]["data"].as_object().unwrap();
            let told: Vec<_> = data.keys().map(String::as_str).collect();
            assert_eq!(told, ["resource_id", "resource_kind"], "{who}");
        }
    }
    // The call at the provider and its export are saved without an address.
    let of_assistant = delivered(&r.f).into_iter().filter(|f| f.0 == 46);
    let addressed: Vec<bool> = of_assistant.map(|f| !f.2.is_empty()).collect();
    assert_eq!(addressed, [true, false, true, false, true]);
}
/// The subject kind, the actor and the recipients of every saved fact.
fn delivered(f: &Fixture) -> Vec<(i64, i64, Vec<i64>)> {
    let journal = rusqlite::Connection::open(&f.config.database).unwrap();
    let mut facts = journal
        .prepare(
            "SELECT f.subject_kind, f.actor_k, coalesce(group_concat(d.recipient_k), '')
             FROM durable_journal_facts f LEFT JOIN durable_journal_deliveries d ON d.seq = f.seq
             GROUP BY f.seq ORDER BY f.seq",
        )
        .unwrap();
    let rows = facts.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)?)));
    rows.unwrap()
        .map(Result::unwrap)
        .map(|(kind, actor, to)| {
            let to = to.split(',').filter(|k| !k.is_empty());
            (kind, actor, to.map(|k| k.parse().unwrap()).collect())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_assistant_joins_and_leaves_with_one_row_per_result() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    meter.calibrate(&r.f.server.store);
    let revision = topology(&r.f, &r.cid).await;
    meter
        .step(
            "TX-001/JRN-001 invitation of an assistant",
            &[2],
            r.host.session_command(invite_request(
                &r.cid,
                "assistant-invite",
                &a.participant,
                revision,
            )),
        )
        .await
        .unwrap();
    let revision = topology(&r.f, &r.cid).await;
    let status = meter
        .step_beyond_plan(
            "TX-025/JRN-059 assistant joins",
            &[2, 2, 1, 2, 2, 1, 2, 1, 1, 1, 1],
            &[2, 2, 1, 2, 2, 1, 2, 2, 1, 2, 1, 2],
            // The call's rights and context are read anew at each step of the
            // provider call, off the audio path: audio asks the installed answer.
            &[
                Lookups { stage: "crates/connect-store/src/installation_ownership", each: OF_THE_CONTEXT, reads: 6, besides: 2, turns: 6 },
                Lookups { stage: "crates/connect-store/src/media_authorization/installed_audio", each: OF_THE_CONTEXT, reads: 6, besides: 0, turns: 4 },
                Lookups { stage: "crates/connect-store/src/peer_authority/connection_media/assistant/admission", each: OF_THE_CONTEXT, reads: 6, besides: 2, turns: 4 },
            ],
            async {
            ai.session_command(accept_request(
                &r.cid,
                "assistant-accept",
                &a.participant,
                revision,
            ))
            .await
            .unwrap();
            settled(&host, &r.cid, &a).await
        })
        .await;
    assert_eq!(status, AssistantVapiStatus::ContextReady);
    assert_eq!((a.provider.creates(), a.provider.exports()), (1, 1));
    let revision = topology(&r.f, &r.cid).await;
    meter
        .step("TX-025+TX-013 assistant leaves", &[2, 2, 1, 2], async {
            ai.session_command(leave_request(
                &r.cid,
                "assistant-leave",
                &a.participant,
                revision,
            ))
            .await
            .unwrap();
            stopped(&host, &r.cid, &a, Duration::from_secs(10)).await
        })
        .await;
    assert_eq!(a.provider.ends(), 1);
}
fn payload<T: serde::de::DeserializeOwned>(kind: &str, value: Value) -> T {
    serde_json::from_value(json!({"type":kind,"payload":value})).unwrap()
}
