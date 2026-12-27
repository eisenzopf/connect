//! `connection.replace` of a native PCMU device, observed only through the
//! public client and server interfaces.
//!
//! Merged with the cloud thread's suite (`behaviour_connection_replace`,
//! 095f27e2): permission refusal, revocation, same-operation retry and
//! restart live there. This file keeps only what that suite does not cover:
//! the cut-transition gap bound on the successor, the target lost before the
//! switch by device shutdown, and the target lost after the switch.
use super::replace_support::*;
use super::*;
use connect_client::canonical::CanonicalClient;
use connect_protocol::replacement_activation::{NativeActivationAudience, SequenceMembership};
use tokio::time::Instant;

fn shared_runtime_snapshot(f: &Fixture) -> connect_service::CanonicalRuntimeSnapshot {
    f.server.service.canonical_runtime_snapshot().unwrap()
}

async fn finish(call: Call, extra: Vec<CanonicalClient>) {
    for client in extra {
        let _ = client.shutdown().await;
    }
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// Old device and retained device speak while `work` runs.
async fn while_speaking<T>(call: &Call, work: impl std::future::Future<Output = T>) -> T {
    speak(
        call.audio_epoch,
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
        ],
        work,
    )
    .await
}

/// Assert that the retained listener kept hearing the old device.
fn old_kept_playing(heard: &Heard, since: Instant) {
    let after: Vec<_> = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|t| *t >= since)
        .collect();
    assert!(
        after.len() >= 20,
        "old device went quiet: {} packets",
        after.len()
    );
    let gap = after
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_default();
    assert!(gap <= CLEAN_GAP, "old device gap {gap:?}");
    assert!(
        heard.of(NEW_SSRC).is_empty(),
        "unswitched candidate was heard"
    );
}

/// The common successful replace. Returns the completed record.
async fn replace_to_completion(
    call: &Call,
    heard: &Heard,
    operation: &str,
    device_index: usize,
) -> (
    Value,
    Prepared,
    connect_client::canonical::CanonicalHttpClient,
    connect_protocol::transitions::TransitionCommand,
) {
    let (device, endpoint) = replacement_device(&call.f, device_index);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(call, operation, &endpoint, revision);
    let speaking = Instant::now();
    let (done, prepared) = while_speaking(call, async {
        let (_root, mut prepared) = prepare(&call.f, &mut controller, device, &command).await;
        let highest_private = confirm(&mut prepared, call.audio_epoch).await;
        let done = wait_state(
            (&call.f, &call.f.client.identity_id),
            &mut controller,
            &call.cid,
            Some("codec-target"),
            operation,
            &["completed", "failed", "cancelled", "unknown"],
            Duration::from_secs(15),
        )
        .await;
        assert_eq!(done["state"], "completed", "{done}");
        let boundary = prepared.readiness.activation_from_completed(&done).unwrap();
        let NativeActivationAudience::Public { streams } = boundary.audience else {
            panic!("native public device move omitted its activation cut");
        };
        assert_eq!(streams.len(), 1);
        assert_eq!(
            streams[0].membership(highest_private).unwrap(),
            SequenceMembership::Private
        );
        (done, prepared)
    })
    .await;
    // Exclude the signed activation exchange from the switch window.
    let old = heard.of(OLD_SSRC);
    let during = &old[old.partition_point(|arrival| *arrival < speaking)..];
    let first = during
        .first()
        .expect("no original audio during preparation");
    let startup = first.duration_since(speaking);
    assert!(startup <= CLEAN_GAP, "original startup gap {startup:?}");
    let gap = during
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_default();
    assert!(gap <= CLEAN_GAP, "original gap during preparation {gap:?}");
    (done, prepared, controller, command)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_success_switches_device_without_a_gap_beyond_the_bound() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (done, prepared, _controller, _) =
        replace_to_completion(&call, &heard, "replace-success", 301).await;
    assert_eq!(done["result"]["generation"], 2, "{done}");
    assert_eq!(
        done["result"]["connection_id"],
        prepared.connection.as_str()
    );
    assert_eq!(done["result"]["replaces"], "codec-target");
    assert_eq!(
        done["result"]["retired_connection_ids"],
        json!(["codec-target"])
    );
    assert_eq!(
        done["result"]["retained_connection_ids"],
        json!(["codec-source"])
    );
    // Every device keeps speaking; the retained listener must hear only the
    // successor, and the switch must stay within the existing cut bound.
    speak(
        call.audio_epoch,
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
            (&prepared.device, prepared.handle, NEW_SSRC),
        ],
        tokio::time::sleep(Duration::from_millis(1500)),
    )
    .await;
    let new = heard.of(NEW_SSRC);
    eprintln!("replace behaviour: heard by ssrc {:?}", heard.counts());
    assert!(
        new.len() >= 40,
        "successor not heard: {} packets",
        new.len()
    );
    let cut = heard
        .transition(OLD_SSRC, NEW_SSRC)
        .expect("old then new at the retained listener");
    assert!(cut <= CUT_GAP, "cut gap {cut:?}");
    let first_new = new[0];
    let late_old = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|t| *t > first_new + Duration::from_millis(100))
        .count();
    assert_eq!(late_old, 0, "old device still heard after the cut");
    assert!(
        heard.max_gap(NEW_SSRC) <= CLEAN_GAP,
        "successor gap {:?}",
        heard.max_gap(NEW_SSRC)
    );
    eprintln!(
        "replace behaviour: success cut_gap_ms={} new_packets={} max_new_gap_ms={}",
        cut.as_millis(),
        new.len(),
        heard.max_gap(NEW_SSRC).as_millis()
    );
    listener.abort();
    finish(call, vec![prepared.device]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_target_lost_before_the_switch_keeps_the_old_device() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (device, endpoint) = replacement_device(&call.f, 304);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-target-lost-early", &endpoint, revision);
    let (state, since) = while_speaking(&call, async {
        let (_root, prepared) = prepare(&call.f, &mut controller, device, &command).await;
        prepared.device.shutdown().await.unwrap();
        let since = Instant::now();
        let state = wait_state(
            (&call.f, &call.f.client.identity_id),
            &mut controller,
            &call.cid,
            Some("codec-target"),
            &command.operation_id,
            &["failed", "cancelled", "completed", "unknown"],
            Duration::from_secs(10),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        (state, since)
    })
    .await;
    assert!(
        matches!(state["state"].as_str(), Some("failed" | "cancelled")),
        "{state}"
    );
    old_kept_playing(&heard, since);
    assert_eq!(topology_revision(&call).await, revision);
    listener.abort();
    finish(call, vec![]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_target_lost_after_the_switch_keeps_the_completed_outcome() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (done, prepared, mut controller, command) =
        replace_to_completion(&call, &heard, "replace-target-lost-late", 305).await;
    speak(
        call.audio_epoch,
        &[(&prepared.device, prepared.handle, NEW_SSRC)],
        tokio::time::sleep(Duration::from_millis(500)),
    )
    .await;
    assert!(!heard.of(NEW_SSRC).is_empty(), "successor not heard");
    prepared.device.shutdown().await.unwrap();
    let lost = Instant::now();
    // The old device was retired at the cut; losing the successor does not
    // bring it back, and the replace keeps its recorded outcome.
    while_speaking(&call, tokio::time::sleep(Duration::from_millis(1000))).await;
    let late_old = heard.of(OLD_SSRC).into_iter().filter(|t| *t > lost).count();
    assert_eq!(
        late_old, 0,
        "retired device came back after the successor was lost"
    );
    let after = wait_state(
        (&call.f, &call.f.client.identity_id),
        &mut controller,
        &call.cid,
        Some("codec-target"),
        &command.operation_id,
        &["completed", "failed", "cancelled", "unknown"],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(after["state"], "completed");
    assert_eq!(after["record_id"], done["record_id"]);
    assert_eq!(after["result"], done["result"]);
    listener.abort();
    finish(call, vec![]).await;
}
