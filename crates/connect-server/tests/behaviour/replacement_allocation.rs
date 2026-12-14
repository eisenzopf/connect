//! Public observations for the original, separately signed target offer.
use super::replace_harness::*;
use connect_client::{canonical::CanonicalClientConfig, ClientError};
use connect_protocol::transitions::TransitionCommand;
use rvoip_uctp::v2::{payloads::OperationUpdated, OperationState};
use tokio::time::Instant;

fn assert_progress(
    command: &TransitionCommand,
    root: &OperationUpdated,
    update: &OperationUpdated,
) {
    assert_eq!(update.operation_id.as_str(), command.operation_id);
    assert!(root.record_id.is_some());
    assert_eq!(update.record_id, root.record_id);
    assert_eq!(update.command_type.as_deref(), Some("connection.replace"));
    assert_eq!(update.expected_revision, Some(command.expected_revision));
    assert!(update.revision >= root.revision);
    assert_eq!(update.state, OperationState::Preparing);
    assert!(update.result.is_none() && update.problem.is_none());
}

fn assert_refused(result: connect_client::Result<OperationUpdated>) {
    assert!(
        matches!(&result, Err(ClientError::Application(problem))
            if matches!(problem.code.as_str(), "invalid-request" | "forbidden" | "not-found" | "conflict")),
        "expected an explicit refusal of the mismatched target, got {result:?}"
    );
}

pub(super) async fn first_offer(
    controller: &mut Controller,
    target: &mut Target,
    config: &CanonicalClientConfig,
    command: &TransitionCommand,
    attempt: usize,
) {
    let root = controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(controller, command).await;
    assert_progress(command, &root, &prepared);
    // The first offer must work immediately. Never use the tolerant retry helper.
    let allocated = target
        .allocate(command, &prepared)
        .await
        .unwrap_or_else(|error| {
            panic!("attempt {attempt} refused while status said preparing: {error:?}")
        });
    assert_progress(command, &prepared, &allocated);

    // The operation ID alone cannot claim an unrelated record. The original
    // binding also cannot be taken over by a new peer with the same key.
    let mut foreign = prepared.clone();
    foreign.record_id = Some("foreign_record".to_owned().try_into().unwrap());
    assert_refused(target.allocate(command, &foreign).await);
    let mut other = Target::open(config).await;
    assert_refused(other.allocate(command, &prepared).await);
    let _ = other.client.shutdown().await;

    let replay = target.allocate(command, &prepared).await.unwrap();
    assert_progress(command, &allocated, &replay);
    assert_progress(command, &replay, &controller.status(command).await.unwrap());
    // An ACK without a captured candidate cannot produce private media.
    target.begin_media(command, &prepared).await;
    target.decode_private_audio().await;
    assert_progress(command, &replay, &controller.status(command).await.unwrap());
}

pub(super) fn assert_continuous(watch: &MediaWatch, start: Instant) {
    assert!(watch.heard >= 5, "too few audible frames: {}", watch.heard);
    let first = watch.first.unwrap().duration_since(start);
    let tail = watch.last.unwrap().elapsed();
    let worst = watch.max_gap.max(first).max(tail);
    assert!(
        worst <= MAX_PRE_CUT_GAP,
        "established call audio gap {worst:?}"
    );
}

pub(super) fn assert_revoked(result: connect_client::Result<OperationUpdated>) {
    match result {
        Err(ClientError::Authentication) => {}
        Err(ClientError::Application(problem))
            if matches!(problem.code.as_str(), "unauthorized" | "forbidden") => {}
        other => panic!("expected revoked readiness to be refused, got {other:?}"),
    }
}
