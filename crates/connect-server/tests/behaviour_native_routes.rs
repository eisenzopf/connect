//! Production signed endpoints and real selected routes, with observation of the Session owner.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{canonical::CanonicalClientConfig, ClientConfig};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[path = "support/canonical_native_connections/identities.rs"]
mod canonical_native_connections;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;

use connect_client::session_control::{Action, Request};
use replace_support::{call, select_remote, topology_revision, Call, SESSION};
use tokio::time::Instant;

const OLD: &str = "codec-target";
const RETAINED: &str = "codec-source";

async fn pair(call: &Call, forward: bool, reverse: bool) -> (Option<u64>, Option<u64>) {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        let actual = call
            .f
            .server
            .service
            .native_audio_pair_for_test(OLD, RETAINED);
        if let Some((a, b)) = actual {
            if a.is_some() == forward && b.is_some() == reverse {
                return (a, b);
            }
        }
        assert!(
            Instant::now() < end,
            "owner {actual:?}, wanted old-to-retained={forward} retained-to-old={reverse}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn finish(call: Call) {
    call.old.shutdown().await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while call
        .f
        .server
        .service
        .native_audio_pair_for_test(OLD, RETAINED)
        .is_some()
    {
        assert!(
            Instant::now() < end,
            "detached endpoint retained its original slot"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selected_routes_are_directed_and_regrant_has_new_custody() {
    let mut call = call().await;
    let before = pair(&call, true, true).await;
    assert_ne!(before.0, before.1);
    assert!(call
        .f
        .server
        .service
        .native_audio_pair_for_test(OLD, OLD)
        .is_none());
    assert!(call
        .f
        .server
        .service
        .native_audio_pair_for_test(OLD, "absent")
        .is_none());
    select_remote(
        &mut call.old,
        &call.cid,
        OLD,
        "remove-voice",
        "codec-voice",
        2,
        false,
    )
    .await;
    let one = pair(&call, true, false).await;
    assert_eq!(one.0, before.0, "the opposite selection was not changed");
    select_remote(
        &mut call.old,
        &call.cid,
        OLD,
        "restore-voice",
        "codec-voice",
        3,
        true,
    )
    .await;
    let after = pair(&call, true, true).await;
    assert_ne!(after.1, before.1);
    finish(call).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observer_loses_only_its_send_routes_and_old_generation_stays_invalid() {
    let mut call = call().await;
    let before = pair(&call, true, true).await;
    let client =
        connect_client::sdk::Client::connect(call.observer.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
    let options = connect_client::sdk::RequestOptions::new(Duration::from_secs(10)).unwrap();
    let room = client
        .conversation_by_id(call.cid.parse().unwrap())
        .refresh(options.clone())
        .await
        .unwrap();
    let peer = room
        .participants
        .iter()
        .find(|p| p.identity_id.as_str() == call.f.peer.identity_id)
        .unwrap()
        .id
        .as_str()
        .to_owned();
    let _ = client.close(options).await;
    for (step, role) in ["observer", "speaker"].iter().enumerate() {
        let revision = topology_revision(&call).await;
        call.old
            .session_command(Request {
                operation_id: format!("route-role-{step}"),
                conversation_id: call.cid.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::Role {
                    participant_id: peer.clone(),
                    role: (*role).into(),
                },
            })
            .await
            .unwrap();
        let active = pair(&call, true, step == 1).await;
        if step == 1 {
            assert_ne!(
                active.1, before.1,
                "role restoration reused an old selection"
            );
        }
    }
    finish(call).await;
}

/// The new role is saved, but the roster that shows it is lost. The old
/// roster must not keep the observer's voice in the call. The Session cuts
/// that voice by itself. The Store ends the whole presence, as the contract
/// says, and only then does the observer stop hearing too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saved_role_that_could_not_be_shown_still_silences_the_observer() {
    let mut call = call().await;
    pair(&call, true, true).await;
    let service = &call.f.server.service;
    let store = call.f.server.store.clone();
    let peer = call
        .old
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id == call.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id == call.f.peer.identity_id)
        .unwrap()
        .participant_id;
    let revision = topology_revision(&call).await;
    store.lose_next_runtime_roster_for_test();
    let answer = call
        .old
        .session_command(Request {
            operation_id: "route-role-lost".into(),
            conversation_id: call.cid.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: peer,
                role: "observer".into(),
            },
        })
        .await;
    assert!(answer.is_err(), "a lost roster is not a success");
    // No waiting: the audio ends before the answer goes out.
    let heard = service.native_audio_pair_for_test(OLD, RETAINED);
    assert!(
        matches!(heard, None | Some((None, None))),
        "the observer is still present: {heard:?}"
    );
    finish(call).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authoritative_end_releases_the_live_owner_and_replay_cannot_reopen_it() {
    let call = call().await;
    pair(&call, true, true).await;
    let service = &call.f.server.service;
    assert_eq!(
        service.native_session_resident_for_test(SESSION),
        Some(true)
    );
    let mut client = replace_support::http_as(&call.f, &call.f.client.credential).await;
    let request = Request {
        operation_id: "routes-end".into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(topology_revision(&call).await),
        action: Action::End {
            reason_code: 0,
            reason: "normal".into(),
        },
    };
    let original = client.session_command(request.clone()).await.unwrap();
    assert_eq!(
        service.native_session_resident_for_test(SESSION),
        Some(false)
    );
    assert!(service.native_audio_pair_for_test(OLD, RETAINED).is_none());
    let replay = client.session_command(request).await.unwrap();
    assert_eq!(
        serde_json::to_value(replay).unwrap(),
        serde_json::to_value(original).unwrap()
    );
    assert_eq!(
        service.native_session_resident_for_test(SESSION),
        Some(false)
    );
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
