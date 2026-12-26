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

/// Revocation retires the device's whole authenticated binding, so the signed
/// `authority-retired` notice and close can reach it before a reply to the
/// readiness it has in flight (docs/developer/assurance-retirement.md). A lost
/// connection proves nothing by itself: `status`, read by another party after
/// the fact, must show that this revocation refused the move.
pub(super) fn assert_revoked(
    result: connect_client::Result<OperationUpdated>,
    status: &OperationUpdated,
) {
    let branch = match result {
        Err(ClientError::Authentication) => "authentication",
        Err(ClientError::Application(problem))
            if matches!(problem.code.as_str(), "unauthorized" | "forbidden") =>
        {
            "application-refusal"
        }
        // Temporary: goes once the ALIGN-013 client change lands. The test will
        // then require authentication/uncertain with the original request ID.
        Err(ClientError::Transport) => "transport",
        other => panic!("expected revoked readiness to be refused, got {other:?}"),
    };
    eprintln!("revoked readiness branch={branch}");
    assert_eq!(state_of(status), "failed");
    assert!(status.result.is_none());
    assert_eq!(
        status
            .problem
            .as_ref()
            .and_then(|p| p.get("code"))
            .and_then(|code| code.as_str()),
        Some("credential-revoked"),
        "the move must be refused because the device was revoked"
    );
}

mod revoked_evidence {
    use super::*;
    use serde_json::json;

    fn status(state: &str, code: Option<&str>) -> OperationUpdated {
        let mut update =
            json!({"operation_id":"move","record_id":"rec","state":state,"revision":4});
        if let Some(code) = code {
            update["problem"] = json!({"code":code});
        }
        serde_json::from_value(update).unwrap()
    }
    fn lost() -> connect_client::Result<OperationUpdated> {
        Err(ClientError::Transport)
    }

    #[test]
    fn a_lost_connection_counts_only_with_a_recorded_revocation() {
        assert_revoked(lost(), &status("failed", Some("credential-revoked")));
    }
    #[test]
    #[should_panic(expected = "because the device was revoked")]
    fn a_lost_connection_with_another_refusal_is_not_a_revocation() {
        assert_revoked(lost(), &status("failed", Some("refused")));
    }
    #[test]
    #[should_panic(expected = "preparing")]
    fn a_lost_connection_with_a_pending_move_is_not_a_revocation() {
        assert_revoked(lost(), &status("preparing", Some("credential-revoked")));
    }
    #[test]
    #[should_panic(expected = "expected revoked readiness to be refused")]
    fn a_confirmed_readiness_is_not_a_revocation() {
        let confirmed = status("failed", Some("credential-revoked"));
        assert_revoked(Ok(confirmed.clone()), &confirmed);
    }
}
