#![recursion_limit = "256"]
//! Terminal Session receipts, authority and media isolation over ordinary signed and HTTP clients.
#![allow(dead_code)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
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

#[path = "behaviour/connection_offer_support.rs"]
mod connection_offer_support;
use connection_offer_support::*;

#[path = "behaviour/session_control_probes.rs"]
mod probes;
use connect_client::{sdk, ClientError};
use connect_protocol::events::{JournalData, JournalEvent};
use probes::{Audio, Probes};

fn options() -> sdk::RequestOptions {
    sdk::RequestOptions::new(Duration::from_secs(10)).unwrap()
}

fn mutation(id: &str) -> sdk::MutationOptions {
    sdk::MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}

fn end(cid: &str, sid: &str, id: &str, expected: u64) -> Request {
    Request {
        operation_id: id.to_owned(),
        conversation_id: cid.to_owned(),
        session_id: sid.to_owned(),
        by_participant: None,
        expected_revision: Some(expected),
        action: Action::End {
            reason_code: 200,
            reason: "finished".into(),
        },
    }
}

#[path = "behaviour/session_end/codec_restart.rs"]
mod codec_restart;
#[path = "behaviour/session_end/journal.rs"]
mod journal;
#[cfg(feature = "test-support")]
#[path = "behaviour/session_end/left_notice.rs"]
mod left_notice;
use journal::{only_end, position, resume, snapshot};

#[path = "behaviour/session_end/public_contracts.rs"]
mod public_contracts;
#[path = "behaviour/session_end/closing.rs"]
mod closing;
#[path = "behaviour/session_end/refused_call.rs"]
mod refused_call;
#[path = "behaviour/session_end/restart.rs"]
mod restart;
#[path = "behaviour/session_end/withdrawn.rs"]
mod withdrawn;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_current_participant_needs_the_exact_end_scope_and_topology_before_commit() {
    let mut scope = guest_scope();
    scope.operations.retain(|op| op != "session.end");
    let mut r = room(scope, vec![]).await;
    let prior = position(&r.f, &r.f.client.credential, &r.cid).await;
    let guest =
        sdk::Client::from_authenticated_peer(r.guest, "tnt_default".parse().unwrap()).unwrap();
    let session = guest
        .conversation_by_id(r.cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap());
    let before = session.refresh(options()).await.unwrap();
    assert_eq!(before.state, "accepted");
    let denied = session
        .end(
            200,
            "finished".into(),
            before.topology_revision,
            mutation("missing-end"),
        )
        .await;
    let Err(reason) = denied else {
        panic!("a participant with only session_end cleared a Session")
    };
    assert_eq!(reason.certainty, sdk::Certainty::Refused);
    assert_eq!(reason.kind, sdk::ErrorKind::Authentication);
    assert_eq!(
        reason.operation.unwrap().operation_id.as_str(),
        "missing-end"
    );
    let stale = r
        .host
        .session_command(end(&r.cid, SESSION, "stale-end", 0))
        .await;
    assert!(matches!(stale, Err(ClientError::Application(e)) if e.code == "conflict"));
    let current = session.refresh(options()).await.unwrap();
    assert_eq!(current.state, "accepted");
    assert_eq!(current.topology_revision, before.topology_revision);
    assert!(!resume(&r.f, &r.f.client.credential, &r.cid, &prior)
        .await
        .iter()
        .any(|e| matches!(e.data, JournalData::SessionEnded(_))));
    r.host
        .session_command(end(&r.cid, SESSION, "owner-end", 1))
        .await
        .unwrap();
    assert_eq!(session.refresh(options()).await.unwrap().state, "ended");
    guest.close(options()).await.unwrap();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaving_and_ending_a_sibling_preserves_the_live_call_until_its_own_end() {
    const OTHER: &str = "sibling";
    let mut r = room(guest_scope(), vec![]).await;
    let guest_pid = r.participants[&r.guest_config.identity_id].clone();
    let call = establish_call(&mut r).await;
    let mut probes = Probes::new(&r, &call);
    probes.check(&mut r, Audio::Live, None).await;
    let mut sibling = end(&r.cid, OTHER, "other-invite", 0);
    sibling.expected_revision = None;
    let caps = json!({"audio":["g.711-mu"]});
    sibling.action = Action::Invite {
        participants: vec![guest_pid.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: caps.clone(),
    };
    r.host.session_command(sibling.clone()).await.unwrap();
    sibling.operation_id = "other-accept".into();
    sibling.expected_revision = Some(0);
    sibling.action = Action::Accept { capabilities: caps };
    r.guest.session_command(sibling.clone()).await.unwrap();
    sibling.operation_id = "other-leave".into();
    sibling.expected_revision = Some(1);
    sibling.action = Action::Leave {
        participant_id: guest_pid.clone(),
    };
    let left = r.guest.session_command(sibling).await.unwrap();
    let connect_protocol::Outcome::SessionControl(control) = left else {
        panic!("leave receipt")
    };
    assert_eq!(control.session.id, OTHER);
    assert_eq!(control.session.state, "accepted");
    assert_eq!(control.session.topology_revision, 2);
    let denied = r
        .guest
        .session_command(end(&r.cid, OTHER, "departed-end", 2))
        .await;
    let live_refusal = rights::refusal(denied);
    assert_eq!(live_refusal.0, "forbidden");
    let mut owner = http(&r.f, &r.f.client.credential).await;
    let ended = owner
        .session_command(end(&r.cid, OTHER, "other-end", 2))
        .await
        .unwrap();
    let connect_protocol::Outcome::SessionControl(control) = ended else {
        panic!("end receipt")
    };
    assert_eq!(control.session.id, OTHER);
    assert_eq!(control.session.state, "ended");
    assert_eq!(control.session.topology_revision, 3);
    // Having left first, the guest cannot learn that this Session has ended.
    for (sid, id) in [(OTHER, "departed-after"), ("never-opened", "unknown-end")] {
        let denied = r.guest.session_command(end(&r.cid, sid, id, 3)).await;
        assert_eq!(rights::refusal(denied), live_refusal, "{sid}");
    }
    probes.check(&mut r, Audio::Live, None).await;
    let current = snapshot(&r.f, &r.guest_config.credential, &r.cid).await;
    let mut members = BTreeMap::new();
    let mut live = false;
    for item in current.items {
        use connect_protocol::events::SnapshotItem;
        match serde_json::from_value(item).unwrap() {
            SnapshotItem::Participant(p) if p.active => {
                assert!(members
                    .insert(p.participant_id, p.membership_epoch)
                    .is_none());
            }
            SnapshotItem::Session(s) if s.id == SESSION => {
                assert_eq!(s.state, "active");
                assert_eq!(s.topology_revision, 1);
                live = true;
            }
            _ => (),
        }
    }
    assert!(live);
    assert_eq!(members.len(), 2);
    let checkpoint = current.cursor;
    let ended = r
        .guest
        .session_command(end(&r.cid, SESSION, "live-end", 1))
        .await
        .unwrap();
    let connect_protocol::Outcome::SessionControl(control) = ended else {
        panic!("live end receipt")
    };
    assert_eq!(control.session.state, "ended");
    assert_eq!(control.session.id, SESSION);
    probes.check(&mut r, Audio::Held, None).await;
    let events = resume(&r.f, &r.guest_config.credential, &r.cid, &checkpoint).await;
    let terminal = only_end(
        &events,
        SESSION,
        Some("live-end"),
        &guest_pid,
        members[&guest_pid],
        2,
    );
    let mut terminal_seen = false;
    for event in &events {
        if event.event_id == terminal.event_id {
            terminal_seen = true;
        }
        if let JournalData::SessionParticipantLeft(left) = &event.data {
            assert!(
                !terminal_seen,
                "Left must precede SessionEnded in the journal"
            );
            assert_eq!(event.session_id.as_deref(), Some(SESSION));
            assert_eq!(left.session.id, SESSION);
            assert!(left.left_at <= terminal.observed_at);
            assert_eq!(
                members.remove(&left.participant_id),
                Some(left.membership_epoch)
            );
        }
    }
    assert!(
        members.is_empty(),
        "both original participants must have departed"
    );
    drop(probes);
    r.guest.close();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}

#[path = "behaviour/session_end/interrupted.rs"]
mod interrupted;
#[path = "behaviour/session_end/owned.rs"]
mod owned;
#[path = "behaviour/session_end/rights.rs"]
mod rights;
