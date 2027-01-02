//! The Rust SDK's functions for the application HTTP operations, each against
//! a real server started here: the result, a refusal without the right with
//! its public code, and a refusal for wrong input.
#![recursion_limit = "256"]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/copied_calls.rs"]
mod copied_calls;
#[path = "support/sdk_application/mod.rs"]
mod sdk_application;
use sdk_application::Fixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_files_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::files::run(&f).await;
    f.server.shutdown().await.unwrap();
}
/// The size rule of all four SDKs: no chunk limit of the SDK's own below the
/// server's hard maximum of 1 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_file_chunks_are_bounded_by_the_server() {
    let f = Fixture::new().await;
    sdk_application::files::sizes(&f).await;
    f.server.shutdown().await.unwrap();
    let f = Fixture::with_chunk(256 * 1024).await;
    sdk_application::files::large_chunks(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_contacts_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::contacts::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_tasks_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::tasks::run(&f).await;
    f.server.shutdown().await.unwrap();
    // Wave 3 of the same group, on a server of its own.
    sdk_application::wave3::task_access::functions_match_http().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_context_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::context::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_inbox_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::inbox::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_availability_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::availability::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_directory_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::directory::run(&f).await;
    f.server.shutdown().await.unwrap();
    // Wave 3 of the same group, on a server of its own.
    sdk_application::wave3::directory::functions_match_http().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_membership_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::membership::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_receipts_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::receipts::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_conversations_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::conversations::run(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_calls_functions_match_http() {
    let f = Fixture::new().await;
    sdk_application::calls::run(&f).await;
    f.server.shutdown().await.unwrap();
    // A release succeeds only on a restored copy of an installation.
    let (f, held) = Fixture::on_copy().await;
    sdk_application::calls::run_on_copy(&f, &held).await;
    f.server.shutdown().await.unwrap();
}

/// While the server checks one file of a tenant, a read of another file is
/// told to come again. The SDK passes that answer on and does not repeat;
/// the same call made again afterwards gives the bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_file_read_is_refused_while_a_file_check_is_held() {
    use base64::Engine as _;
    use connect_client::sdk::{Certainty, ErrorKind};
    use sdk_application::{change, files::begin, wait};
    use std::sync::{mpsc, Arc, Mutex};
    let f = Fixture::new().await;
    let reviews = f.client("reviews").await;
    let room = f.room(&reviews, "held-room").await;

    // File A is ready.
    let a_bytes = vec![b'a'; 3_000];
    let a = room
        .begin_file(begin("a.bin", &a_bytes), change("a-begin"))
        .await
        .unwrap();
    room.append_file(&a.id, 0, &a_bytes, change("a-append"))
        .await
        .unwrap();
    let a = room.finish_file(&a.id, change("a-finish")).await.unwrap();
    assert_eq!(a.state, "ready");

    // File B of the same tenant, in two pieces, is held inside its check.
    // It is the other member's file, on that member's own client: one client
    // sends one application request at a time.
    let agent = f.client("agent").await;
    let theirs = agent.conversation_by_id(room.id().clone());
    let b_bytes = vec![b'b'; 4_000];
    let b = theirs
        .begin_file(begin("b.bin", &b_bytes), change("b-begin"))
        .await
        .unwrap();
    theirs
        .append_file(&b.id, 0, &b_bytes[..2_000], change("b-append-1"))
        .await
        .unwrap();
    theirs
        .append_file(&b.id, 2_000, &b_bytes[2_000..], change("b-append-2"))
        .await
        .unwrap();
    let watched = b.id.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    f.server
        .store
        .set_artifact_verification_hook_for_test(Some(Arc::new(move |id| {
            if id == watched {
                if let Some(entered) = entered.lock().unwrap().take() {
                    entered.send(()).unwrap();
                }
                // Released by the send, or by the sender's end.
                let _ = held
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(9));
            }
        })))
        .unwrap();
    let finishing = {
        let room = theirs.clone();
        let id = b.id.clone();
        tokio::spawn(async move { room.finish_file(&id, change("b-finish")).await })
    };
    waiting.await.unwrap();

    // One read of A, one request, one answer: come again.
    let error = room.read_file(&a.id, 0, 3_000, wait()).await.unwrap_err();
    let problem = error.problem.clone().expect("the server's public problem");
    assert_eq!(
        (
            problem.code,
            problem.category.as_str(),
            problem.reason.as_str()
        ),
        (429, "capacity", "capacity_exceeded")
    );
    assert_eq!(
        connect_protocol::canonical_http::Problem {
            code: 429,
            category: problem.category,
            reason: problem.reason
        }
        .server_code(),
        Some("capacity-exceeded")
    );
    assert_eq!(
        (error.kind, error.certainty),
        (ErrorKind::Application, Certainty::ReadOnly)
    );
    assert!(error.operation.is_none());
    assert_eq!(
        room.inspect_file(&b.id, wait()).await.unwrap().state,
        "uploading"
    );

    release.send(()).unwrap();
    drop(release);
    assert_eq!(finishing.await.unwrap().unwrap().state, "ready");
    f.server
        .store
        .set_artifact_verification_hook_for_test(None)
        .unwrap();
    // The same call again.
    let chunk = room.read_file(&a.id, 0, 3_000, wait()).await.unwrap();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&chunk.data)
            .unwrap(),
        a_bytes
    );
    assert!(chunk.eof);
    agent.close(wait()).await.unwrap();
    reviews.close(wait()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_administration_functions_match_http() {
    sdk_application::wave3::administration::functions_match_http().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_records_functions_match_http() {
    sdk_application::wave3::records::functions_match_http().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_enrollment_functions_match_http() {
    sdk_application::wave3::enrollment::functions_match_http().await;
}
