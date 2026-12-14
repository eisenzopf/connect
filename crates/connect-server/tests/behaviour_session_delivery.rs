#![recursion_limit = "256"]
//! Signed Session delivery under real reliable stream backpressure.
//! Store access is limited to observing custody and revoking a fixture token.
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
use rvoip_uctp::v2::{
    payloads::{OperationState, OperationUpdated},
    Envelope,
};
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

#[cfg(feature = "test-support")]
#[path = "behaviour/session_delivery_ack.rs"]
mod acknowledgement;
#[path = "behaviour/session_start_barrier.rs"]
mod activation;
#[path = "behaviour/session_start_counter.rs"]
mod activation_counter;
#[cfg(feature = "test-support")]
#[path = "behaviour/session_delivery_contention.rs"]
mod contention;
#[path = "support/canonical_native_connections/capability_quic/peer.rs"]
mod peer;
#[path = "behaviour/session_control_probes.rs"]
mod probes;

use connect_store::{AuthorityMode, AuthorityScope};
use peer::{NativePeer, WINDOW};

const FIRST: &str = "catalog-sending";
const SLOW: &str = "capability-slow";

struct Delivery {
    room: Room,
    media: probes::Probes,
    config: CanonicalClientConfig,
    recipient: NativePeer,
    sender: String,
    descriptor: Value,
    length: usize,
}

fn scope(cid: &str, operation: &str) -> CommandScope {
    CommandScope {
        expected_revision: Some(2),
        ..offer_scope(cid, "guest-conn", operation)
    }
}

impl Delivery {
    async fn start() -> Self {
        Self::with_grant(guest_scope()).await
    }

    async fn with_grant(grant: Scope) -> Self {
        Self::with_audio(grant, &["g.711-mu"]).await
    }

    async fn with_audio(mut grant: Scope, audio: &[&str]) -> Self {
        let claim = "capability.advertise".to_owned();
        if !grant.operations.contains(&claim) {
            grant.operations.push(claim);
        }
        let mut room = room_with_audio(grant, vec![], audio).await;
        let call = establish_call(&mut room).await;
        let media = probes::Probes::new(&room, &call);
        let config = identities::party_with_scope(
            &room.f,
            &room.f.client.identity_id,
            108,
            vec!["audio".into()],
            guest_scope(),
        );
        let mut recipient = NativePeer::open(&config).await;
        recipient.native(&room.cid).await;
        wait_operation(
            &room.f,
            &config.credential,
            &room.cid,
            "capability-slow-offer",
            OperationState::Completed,
        )
        .await;
        recipient.barrier().await;
        assert!(room
            .f
            .server
            .service
            .native_audio_pair_for_test("guest-conn", SLOW)
            .is_some());
        let sender = room.participants[&room.guest_config.identity_id].clone();
        let mut descriptor = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{}});
        for i in 0..8 {
            descriptor["future"][format!("bounded_{i}")] = json!("x".repeat(1500));
        }
        let initial = room
            .guest
            .advertise_native_capabilities(
                scope(&room.cid, FIRST),
                &sender,
                descriptor.clone(),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(
            initial.state,
            OperationState::Completed,
            "initial catalog failed with problem {:?} and record {:?}",
            initial.problem.as_ref().and_then(|p| p["code"].as_str()),
            initial.record_id.as_ref().map(|r| r.as_str())
        );
        let length = recipient.prefix().await;
        assert!(
            length > 2 * WINDOW as usize,
            "unexpected frame length {length}"
        );
        eprintln!("verified prefix for {length} bytes, credit {WINDOW}");
        let delivery = Self {
            room,
            media,
            config,
            recipient,
            sender,
            descriptor,
            length,
        };
        delivery.joint_read();
        delivery
    }

    fn joint_read(&self) {
        let store = &self.room.f.server.store;
        for id in [
            &self.config.identity_id,
            &self.room.guest_config.identity_id,
        ] {
            let scope = AuthorityScope::identity(id, AuthorityMode::Write).unwrap();
            assert!(
                matches!(store.try_acquire_authority(&[scope]), Err(e) if e.code == "authority-busy")
            );
        }
    }

    async fn advertise(&mut self, operation: &str, descriptor: &Value) -> OperationUpdated {
        let observed = self
            .room
            .guest
            .advertise_native_capabilities(
                scope(&self.room.cid, operation),
                &self.sender,
                descriptor.clone(),
                "network-adapt",
            )
            .await
            .unwrap();
        assert_eq!(observed.state, OperationState::Completed);
        let result = observed.result.as_ref().unwrap();
        assert_eq!(&result["capabilities"], descriptor);
        assert_eq!(result["stream_revision"], 2);
        assert_eq!(result["resources_changed"], false);
        observed
    }

    fn verify(&self, frame: &Envelope, expected: &Value) {
        assert_eq!(frame.kind(), "capability.advertise");
        let wire = frame.original();
        assert_eq!(wire["cid"], self.room.cid);
        assert_eq!(wire["sid"], SESSION);
        assert_eq!(wire["connid"], "guest-conn");
        assert_eq!(wire["payload"]["by_participant"], self.sender);
        assert_eq!(&wire["payload"]["capabilities"], expected);
        assert!(wire.get("in_reply_to").is_none() && wire.get("operation_id").is_none());
    }

    async fn check_active_delivery(&mut self) {
        let cursor = activation::position(&self.room).await;
        self.media
            .check(&mut self.room, probes::Audio::Live, None)
            .await;
        let request = self.recipient.send_keepalive().await;
        let mut barrier = activation::Barrier::new(&self.room.cid, SLOW, request);
        tokio::time::timeout(Duration::from_secs(6), async {
            for _ in 0..128 {
                let frame = self.recipient.frame(None).await;
                if barrier
                    .observe(frame.original())
                    .expect("activation or ACK only")
                {
                    return;
                }
            }
            panic!("missing activation or keepalive ACK");
        })
        .await
        .expect("activation deadline");
        barrier.confirm(&self.room, cursor).await;
    }

    async fn finish(self) {
        drop(self.recipient);
        self.room.host.close();
        self.room.guest.close();
        self.room.f.server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_withdrawal_preserves_the_in_flight_signed_frame_and_replaces_only_queued_metadata(
) {
    let mut d = Delivery::start().await;
    let queued = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{"queued":1}});
    let superseded = d.advertise("catalog-queued", &queued).await;
    let withdrawn = json!({"audio_codecs":[], "future":{"withdrawn":true}});
    let latest = d.advertise("catalog-withdrawn", &withdrawn).await;
    assert_ne!(superseded.record_id, latest.record_id);
    d.joint_read();
    let original = d.recipient.frame(Some(d.length)).await;
    d.verify(&original, &d.descriptor);
    let current = d.recipient.control().await;
    d.verify(&current, &withdrawn);
    assert_ne!(original.id(), current.id());
    let replay = d.advertise("catalog-queued", &queued).await;
    assert_eq!(superseded.record_id, replay.record_id);
    assert_eq!(superseded.result, replay.result);
    d.check_active_delivery().await;
    d.finish().await;
}

async fn revoke(source: bool) {
    let mut d = Delivery::start().await;
    let store = d.room.f.server.store.clone();
    let admin = store.authenticate(&d.room.f.admin).unwrap();
    let token = if source {
        &d.room.guest_config.credential
    } else {
        &d.config.credential
    };
    let credential = store.authenticate(token).unwrap().credential_id;
    let worker = store.clone();
    let held = credential.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let writing = tokio::task::spawn_blocking(move || {
        entered.send(()).unwrap();
        worker.revoke(&admin, &held).unwrap();
    });
    waiting.await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !writing.is_finished(),
        "credential writer passed a partial signed frame"
    );
    tokio::time::timeout(Duration::from_secs(5), writing)
        .await
        .unwrap()
        .unwrap();
    assert!(store.revalidate(&credential).is_err());
    let mut rest = vec![0; d.length];
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        d.recipient.reader.read_exact(&mut rest),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(_))),
        "a partial revoked frame remained readable"
    );
    if source {
        assert!(d
            .room
            .guest
            .advertise_native_capabilities(
                scope(&d.room.cid, "revoked-sender"),
                &d.sender,
                json!({}),
                "network-adapt",
            )
            .await
            .is_err());
    } else {
        d.advertise("after-recipient-revocation", &json!({})).await;
        d.media.check(&mut d.room, probes::Audio::Live, None).await;
    }
    d.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn withdrawing_the_original_sender_waits_for_its_actual_writer() {
    revoke(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn withdrawing_the_listener_waits_for_its_writer_only() {
    revoke(false).await;
}
