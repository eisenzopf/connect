//! Actual signed SIP-source subscription under leaf binding metadata contention.
use super::*;
use crate::canonical_native_connections::identities::connection_now;
#[path = "subscriptions/credential_refresh.rs"]
pub(super) mod credential_refresh;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_and_native_duplex_while_route_registration_is_held() {
    initial_selected_signal_case(
        false,
        "EdDSA",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("registration-held"),
    )
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_signed_initial_sip_and_native_decode_fresh_duplex_while_store_writer_is_held() {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("matching-store-writer"),
    )
    .await;
}

#[cfg(feature = "test-support")]
pub(super) async fn scoped_writer_case(
    f: &Fixture,
    cid: &str,
    peer: &PeerSip,
    native: &mut Peer,
) -> std::thread::Result<()> {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    use futures_util::FutureExt;
    use std::panic::AssertUnwindSafe;
    let store = f.server.store.clone();
    let scope = AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, retained) = tokio::sync::oneshot::channel::<()>();
    let writer = tokio::task::spawn_blocking(move || {
        let guard = store
            .acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap();
        entered.send(()).unwrap();
        let _ = retained.blocking_recv();
        drop(guard);
    });
    let observed = AssertUnwindSafe(async {
        waiting.await.unwrap();
        // Different frequencies from the previous ordinary playback. These
        // are born only after control is held on the same Conversation.
        first_sip_markers(peer, native, 4, 20).await;
    })
    .catch_unwind()
    .await;
    drop(release);
    writer.await.unwrap();
    observed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_subscription_signed_rehearsals_preserve_completed_route_and_replay()
{
    for _ in 0..4 {
        for algorithm in ["EdDSA", "ES256"] {
            initial_selected_signal_case(
                false,
                algorithm,
                EndpointTransport::Telephone,
                "participant",
                false,
                Some("subscription-rehearsal"),
            )
            .await;
        }
    }
}

/// The original call has recorded that this person hears it, once, and the
/// person's own connection has moved on by exactly that step.
pub(super) async fn assert_receive_projection_settled(
    f: &Fixture,
    db: &rusqlite::Connection,
    operation_id: &str,
    participant_id: &str,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let settled = loop {
        if let Some(details) = journal::receive(db, participant_id) {
            break details;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the original call never recorded its installed receive subscription"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let call = journal::attempt(db).unwrap();
    assert_eq!(
        call.source["parent"]["request"]["operation_id"],
        operation_id
    );
    assert_eq!(settled["runtime_connection_id"], call.allocated.0);
    assert_eq!(settled["call_id"], call.allocated.1);
    assert_eq!(
        (&settled["before"], &settled["after"]),
        (&json!(1), &json!(2))
    );
    assert_eq!(connection_stream_revision(f, "initial-native"), 2);
}

async fn select_phone(client: &mut CanonicalClient, cid: &str) {
    stream_control(
        client,
        cid,
        "initial-native",
        "initial-select-phone",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"telephone-audio"}]}),
    )
    .await;
}

pub(super) async fn replay(f: &Fixture, client: &mut CanonicalClient, cid: &str) {
    let key = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let original = status(f, &key, "initial-select-phone").await;
    assert_eq!(original.state, OperationState::Completed);
    let before = connection_now(f, "initial-native").unwrap();
    select_phone(client, cid).await;
    // The same answer again. Nothing was applied a second time.
    assert_eq!(connection_now(f, "initial-native").unwrap(), before);
    assert_eq!(status(f, &key, "initial-select-phone").await, original);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_subscription_waits_for_binding_metadata_without_unknown_or_reexecution(
) {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("subscription-binding-busy"),
        )
        .await;
    }
}

pub(super) async fn binding_busy(f: &Fixture, client: &mut CanonicalClient, cid: &str) {
    let service = f.server.service.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let holder = tokio::task::spawn_blocking(move || {
        service
            .with_canonical_native_binding_for_test("initial-native", || {
                let _ = entered.send(());
                // Unwinding the test also drops the sender and releases metadata.
                let _ = released.recv_timeout(Duration::from_secs(5));
            })
            .unwrap()
    });
    ready.await.unwrap();
    let store = f.server.store.clone();
    let key = store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let observe = tokio::task::spawn_blocking(move || {
        // Independent of the runtime workers that may be waiting on metadata.
        // Long enough for the request to arrive and to reach the held lock.
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(10));
            // It may be known by now, but nothing has been applied for it.
            let read = connect_protocol::transitions::OperationAction::Get {
                operation_id: "initial-select-phone".into(),
            };
            if let Ok(row) = store.execute_operation_action(&key, read) {
                assert_eq!(row.state, OperationState::Accepted, "{row:?}");
                assert!(row.result.is_none() && row.effects.is_empty(), "{row:?}");
            }
        }
        let _ = release.send(());
    });
    let started = std::time::Instant::now();
    tokio::join!(
        async {
            select_phone(client, cid).await;
            assert!(
                started.elapsed() >= Duration::from_millis(400),
                "the request did not wait for the held binding"
            );
        },
        async { observe.await.unwrap() }
    );
    holder.await.unwrap();
    let key = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let done = status(f, &key, "initial-select-phone").await;
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(connection_stream_revision(f, "initial-native"), 2);
    // The parent fixture now verifies the same selected route with real marked
    // duplex audio and its original packet thresholds before normal cleanup.
}
