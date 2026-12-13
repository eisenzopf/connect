//! Replace after the original is retired: the gate G acceptance tests for
//! the runtime replace path.
//!
//! Expected outcomes come from `orchestration/connect.yaml` (model v3), not
//! the old store ledger. In v3 the original device is only retired after the
//! cut has been published: `ORCH-NOTIFY/after-cut` (an applied witness, with
//! `journal.settleOriginalCut`) moves `Connection.selection` to `draining`,
//! and `ORCH-REPLACE/move.presented`, `move.drain-expiry`, `move.old-revoked`
//! or `ORCH-END/session-ended-move-draining` move it on to `successor`,
//! emitting `adapter.retireOldReceiver`. `ORCH-OPERATION/applied` makes the
//! original's `Operation.effect` `applied`, which has no outgoing transition.
//!
//! So once the original is retired, nothing can undo the move or bring the
//! old device back: not the retained party leaving, not a cancel, and not a
//! restart that would report an unfinished effect as unknown. The old ledger
//! refused the commit in those three cases instead, because it could retire
//! the original before it recorded the commit; v3 has no such state.
#![allow(clippy::unwrap_used)]

use super::*;
use connect_client::canonical::{CanonicalClientConfig, CommandScope};
use std::time::Duration;
use tokio::time::Instant;

/// A call moved to the new device whose original has been retired.
struct Moved {
    host: Host,
    reader: CanonicalClientConfig,
    controller: Controller,
    command: TransitionCommand,
    done: OperationUpdated,
    call: Call,
    moved: Party,
}

/// Move the call to a new device and return as soon as the move is
/// completed, before checking that the original is retired, so a test can act
/// while `Connection.selection` is still `draining`.
async fn move_call(name: &str) -> Moved {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command(name, &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let (done, _) = while_talking(
        &mut call.remote,
        &mut call.old,
        drive_move(&mut controller, &mut target, &command),
    )
    .await;
    assert_eq!(
        state_of(&done),
        "completed",
        "{:?}",
        serde_json::to_value(&done).unwrap()
    );
    assert!(done.result.is_some());
    Moved {
        host,
        reader,
        controller,
        command,
        done,
        call,
        moved: target.party(),
    }
}

/// Wait until the original connection is no longer ready: the old receiver
/// was retired (`adapter.retireOldReceiver`). Returns its retired state.
async fn wait_old_retired(m: &Moved) -> Option<(String, u64)> {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let old = connection_state(&m.reader, &m.call.cid, OLD).await;
        if old.as_ref().map(|s| s.0.as_str()) != Some("ready") {
            return old;
        }
        assert!(
            Instant::now() < until,
            "the original stayed ready after the move completed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The original's record is unchanged: same record, still completed with the
/// same result, and replaying the command moves nothing.
async fn assert_original_unchanged(m: &mut Moved, why: &str) {
    let now = m.controller.status(&m.command).await.unwrap();
    assert_eq!(now.record_id, m.done.record_id, "{why}: another record");
    assert_eq!(
        state_of(&now),
        "completed",
        "{why}: the applied move changed state: {:?}",
        serde_json::to_value(&now).unwrap()
    );
    assert_eq!(now.result, m.done.result, "{why}: the move result changed");
    let replay = m
        .controller
        .http
        .transition(m.command.clone())
        .await
        .unwrap();
    assert_eq!(replay.record_id, m.done.record_id, "{why}: replay");
    assert_eq!(state_of(&replay), "completed", "{why}: replay");
    assert_eq!(replay.result, m.done.result, "{why}: replay");
}

/// The old device is never revived: its connection stays retired and the
/// call does not reach it.
async fn assert_old_not_revived(m: &mut Moved, retired: &Option<(String, u64)>, why: &str) {
    let old = connection_state(&m.reader, &m.call.cid, OLD).await;
    assert_ne!(
        old.as_ref().map(|s| s.0.as_str()),
        Some("ready"),
        "{why}: the retired original became ready again"
    );
    assert_eq!(&old, retired, "{why}: the retired original changed");
    drain(&mut m.call.old).await;
    assert!(
        !hears(&mut m.moved, &mut m.call.old).await,
        "{why}: the retired old device receives the call again"
    );
}

async fn finish(m: Moved) {
    let _ = m.moved.client.shutdown().await;
    let _ = m.call.old.client.shutdown().await;
    let _ = m.call.remote.client.shutdown().await;
    m.host.finish().await;
}

/// Replace with a retained retired original: the retained party hangs up
/// right after the move completes, while the original may still be draining.
///
/// connect.yaml v3: the retained party leaving while `draining` is
/// `ORCH-END/session-ended-move-draining` (to `successor`, emitting
/// `adapter.retireOldReceiver`); from `successor` no selection transition
/// fires. `Operation.effect` is `applied` either way, with no outgoing
/// transition. Expected: the original stays completed with the same result,
/// the old device is retired and stays retired, and no second move happens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "enable when replace switches to the runtime (gate G)"]
async fn replace_retained_party_leaving_after_cut_keeps_move_and_old_device_retired() {
    let mut m = move_call("replace-retired-retained").await;
    let end = format!("{}-remote-end", m.command.operation_id);
    m.call
        .remote
        .client
        .send_value(
            "connection.end",
            serde_json::json!({"reason_code":1000,"reason":"retained party left"}),
            CommandScope {
                conversation_id: Some(m.call.cid.clone()),
                session_id: Some(SESSION.into()),
                connection_id: Some(REMOTE.into()),
                operation_id: Some(end.clone()),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    // The retained party's own credential may not read operations, so wait
    // for its connection to leave ready through the reader instead.
    let until = Instant::now() + Duration::from_secs(10);
    while connection_state(&m.reader, &m.call.cid, REMOTE)
        .await
        .map(|s| s.0)
        == Some("ready".into())
    {
        assert!(
            Instant::now() < until,
            "the retained party's connection stayed ready after it ended"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let retired = wait_old_retired(&m).await;
    assert_original_unchanged(&mut m, "retained party left").await;
    assert_old_not_revived(&mut m, &retired, "retained party left").await;
    finish(m).await;
}

/// Cancel with a retired original: the controller cancels the original after
/// the cut, once the old device is retired.
///
/// connect.yaml v3: `operation.cancel` acts only on `Operation.effect`
/// `pending` (`ORCH-OPERATION/cancel`, `cancel-requested`,
/// `cancel-after-submit`) or `uncertain` (`ORCH-OPERATION/cancel-uncertain`),
/// and `move.cancel` only on `Connection.selection` `reserving` or
/// `preparing` (`ORCH-REPLACE/move.cancel-reserving`, `move.cancel-preparing`).
/// An applied move in `successor` has none of these, so the cancel changes
/// nothing. Expected: the cancel never reports the original as cancelled, the
/// original stays completed with the same result, the topology does not move,
/// the old device stays retired, and the new device and the retained party
/// keep talking.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "enable when replace switches to the runtime (gate G)"]
async fn replace_cancel_after_original_retired_changes_nothing() {
    let mut m = move_call("replace-retired-cancel").await;
    let retired = wait_old_retired(&m).await;
    let revision = topology_revision(&m.reader, &m.call.cid).await;
    // The wire refusal is not part of the chart: the cancel may be refused
    // or acknowledged, but it must never report the original as cancelled.
    let reply = m
        .controller
        .http
        .request_value(
            "operation.cancel",
            serde_json::json!({"operation_id":m.command.operation_id}),
            CommandScope {
                operation_id: Some("replace-retired-cancel-request".into()),
                ..source_scope(&m.call.cid)
            },
        )
        .await;
    if let Ok(reply) = &reply {
        for frame in &reply.frames {
            let payload = &frame.original()["payload"];
            if payload["operation_id"] == m.command.operation_id.as_str() {
                assert_ne!(
                    payload["state"], "cancelled",
                    "a cancel after the cut reported the move cancelled: {payload}"
                );
            }
        }
    }
    assert_original_unchanged(&mut m, "cancel after the cut").await;
    assert_eq!(
        topology_revision(&m.reader, &m.call.cid).await,
        revision,
        "a cancel after the cut moved the topology"
    );
    assert_old_not_revived(&mut m, &retired, "cancel after the cut").await;
    assert!(
        hears(&mut m.call.remote, &mut m.moved).await,
        "remote must still reach the new device"
    );
    assert!(
        hears(&mut m.moved, &mut m.call.remote).await,
        "new device must still reach the remote"
    );
    finish(m).await;
}

/// Unknown with a retired original: the server restarts after the cut, once
/// the old device is retired, which is where an unfinished effect would be
/// reported unknown.
///
/// connect.yaml v3: the unknown transitions start only from
/// `Operation.effect` `pending` or `uncertain`:
/// `ORCH-OPERATION/unknown` and `unknown-terminal` (`effect-completion:unknown`
/// and `:unknown-terminal`), `restart-unknown` (`pending`, `cancelling`,
/// `expiring`) and `restart-unknown-kept` (`uncertain`, `unknown`). The cut
/// was journaled at `ORCH-NOTIFY/after-cut` (`journal.settleOriginalCut`) and
/// the effect is `applied`, so a restart leaves it applied. Expected: after
/// the restart the original is still completed with the same result and is
/// never reported unknown, a replay moves nothing, the topology does not
/// move, and the old device stays retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "enable when replace switches to the runtime (gate G)"]
async fn replace_restart_after_original_retired_is_not_unknown_and_old_stays_retired() {
    let mut m = move_call("replace-retired-unknown").await;
    let retired = wait_old_retired(&m).await;
    let revision = topology_revision(&m.reader, &m.call.cid).await;
    let token = m.controller.token.clone();
    m.host.restart().await;
    m.controller = Controller {
        http: connect_client::canonical::CanonicalHttpClient::open(m.host.http_config(&token))
            .await
            .unwrap(),
        token,
    };
    let after = m.controller.status(&m.command).await.unwrap();
    assert_ne!(
        state_of(&after),
        "unknown",
        "a move journaled at the cut was reported unknown after a restart"
    );
    assert_original_unchanged(&mut m, "restart after the cut").await;
    assert_eq!(
        topology_revision(&m.reader, &m.call.cid).await,
        revision,
        "the restart moved the topology"
    );
    // Live media ended with the process, so only the durable view can show
    // a revived original here.
    let old = connection_state(&m.reader, &m.call.cid, OLD).await;
    assert_ne!(
        old.as_ref().map(|s| s.0.as_str()),
        Some("ready"),
        "the restart revived the retired original"
    );
    assert_eq!(
        old.as_ref().map(|s| s.1),
        retired.as_ref().map(|s| s.1),
        "the restart changed the retired original's generation"
    );
    drain(&mut m.call.old).await;
    assert!(
        !hears(&mut m.call.remote, &mut m.call.old).await,
        "the old device receives the call after the restart"
    );
    finish(m).await;
}
