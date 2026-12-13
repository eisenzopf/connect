//! Runtime rules D1–D14 (approved 2026-12-13, `runtime-yaml-inventory.md`
//! section 3) that no other public-API behaviour test pins yet. Each test
//! names its rule. Server and SDK only; no SQL.
//!
//! Rules covered elsewhere: D5 (`handoff_return::consultation_agent_revoked_*`),
//! D10 (`handoff_commit::commit_leave_*`, replace suite). Rules D7, D8, D9 and
//! D11 are internal to the runtime (quota re-hold, cancel storage, adapter
//! no-cut retry, reservation close without a read) and have no public
//! observation that separates them from the old behaviour.
use crate::handoff_commit::{assert_committed_audio, assert_original_audio, prepared_scene};
use crate::handoff_return::{assert_returned, consult};
use crate::handoff_scene::*;
use connect_client::sdk::{self, OperationState, Outgoing};
use std::time::Duration;

const REMOTE: usize = 0;
const OWNER: usize = 1;
const TARGET: usize = 2;

fn refs(legs: &mut [Leg]) -> Vec<&mut Leg> {
    legs.iter_mut().collect()
}
fn terminal(state: OperationState) -> bool {
    matches!(
        state,
        OperationState::Completed
            | OperationState::Failed
            | OperationState::Cancelled
            | OperationState::Interrupted
            | OperationState::Unknown
    )
}
async fn settle<T>(
    op: &sdk::Operation<T>,
    within: Duration,
) -> Result<sdk::OperationSnapshot, sdk::OperationSnapshot> {
    let until = tokio::time::Instant::now() + within;
    loop {
        let snapshot = op.status(options()).await.unwrap();
        if terminal(snapshot.state) {
            return Ok(snapshot);
        }
        if tokio::time::Instant::now() >= until {
            return Err(snapshot);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
fn problem_text(snapshot: &sdk::OperationSnapshot) -> String {
    snapshot
        .problem
        .as_ref()
        .map(|p| p.to_string())
        .unwrap_or_default()
}
/// Submit a consultation and leave it waiting for its private leg.
async fn pending_consult(
    scene: &Scene,
    operation: &str,
) -> (sdk::Client, sdk::Operation<sdk::ConsultationResult>) {
    let client = scene.client(&scene.controller).await;
    let revision = scene.topology().await;
    let op = scene
        .session(&client)
        .consult(
            scene.consult_input(revision, OWNER_CONNECTION, REMOTE_CONNECTION),
            mutation(operation),
        )
        .await
        .expect("an authorized consultation is accepted");
    (client, op)
}
fn assert_requested_only(frames: &[serde_json::Value]) {
    assert!(
        frames
            .iter()
            .any(|p| p["result"]["disposition"] == "cancel_requested"),
        "a cancel reply must say cancel requested, got {frames:?}"
    );
    for payload in frames {
        let result = &payload["result"];
        assert!(
            result.is_null() || result["disposition"] == "cancel_requested",
            "a cancel reply may only say cancel requested, got {payload}"
        );
        assert!(
            result.get("state_at_decision").is_none(),
            "a cancel reply must not report the original's outcome, got {payload}"
        );
    }
}

/// D1: a cancel answers "cancel requested" and the original finishes as
/// cancelled only when the runtime confirms it.
#[tokio::test]
#[ignore = "D1 finding on 8b1dfc93: the cancel reply already carries the decision (disposition cancelled_before_commit, state_at_decision cancelled)"]
async fn d1_cancel_answers_requested_and_consultation_finishes_cancelled() {
    let (scene, mut legs) = Scene::start().await;
    let (client, op) = pending_consult(&scene, "d1-consult").await;
    let frames = scene
        .cancel_raw(
            &scene.controller,
            "d1-consult",
            OWNER_CONNECTION,
            "d1-cancel",
        )
        .await
        .expect("a cancel of a preparing consultation is accepted");
    eprintln!("D1 cancel reply: {frames:?}");
    let done = settle(&op, Duration::from_secs(15))
        .await
        .unwrap_or_else(|s| panic!("cancelled consultation never finished: {s:?}"));
    assert_eq!(done.state, OperationState::Cancelled, "{done:?}");
    assert_requested_only(&frames);
    let mut r = refs(&mut legs);
    probe(&mut r, REMOTE, &[OWNER], "d1-remote").await;
    probe(&mut r, OWNER, &[REMOTE], "d1-owner").await;
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// D1: a cancel after the switch has started is refused; the handoff
/// finishes and its media stays moved.
#[tokio::test]
#[ignore = "D1 finding on 8b1dfc93: status goes Accepted, Preparing, Completed and never shows Committing, so no cancel can be sent mid-switch"]
async fn d1_cancel_after_the_handoff_switch_started_is_refused() {
    let (scene, mut legs, policy) = prepared_scene().await;
    let client = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let op = scene
        .session(&client)
        .handoff(input, Scene::commit_options("d1-handoff", &policy))
        .await
        .unwrap();
    // Wait until the switch has started: Committing, not yet Completed.
    let mut seen = Vec::new();
    let until = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let s = op.status(options()).await.unwrap();
        if seen.last() != Some(&s.state) {
            seen.push(s.state);
            eprintln!("D1 handoff states seen: {seen:?}");
        }
        if s.state == OperationState::Committing {
            break;
        }
        assert!(
            !terminal(s.state),
            "the handoff reached {:?} before a cancel could be sent mid-switch: {s:?}",
            s.state
        );
        assert!(
            tokio::time::Instant::now() < until,
            "handoff never switched: {s:?}"
        );
    }
    let reply = scene
        .cancel_raw(
            &scene.controller,
            "d1-handoff",
            OWNER_CONNECTION,
            "d1-handoff-cancel",
        )
        .await;
    eprintln!("D1 late cancel reply: {reply:?}");
    assert!(
        reply.is_err(),
        "a cancel after the switch started must be refused, got {reply:?}"
    );
    let done = settle(&op, Duration::from_secs(30)).await.unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert_committed_audio(&mut legs, Outgoing::Observe, "d1-late-cancel").await;
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// D2: when a deadline passes before anything left the process, the
/// operation fails with code `expired`.
#[tokio::test]
#[ignore = "D2 finding on 8b1dfc93: a consultation status exposes no deadline (expires_at is None), so expiry cannot be observed"]
async fn d2_consultation_past_its_deadline_fails_expired() {
    let (scene, _legs) = Scene::start().await;
    let (client, op) = pending_consult(&scene, "d2-consult").await;
    let snapshot = op.status(options()).await.unwrap();
    let expires_at = snapshot
        .expires_at
        .expect("a consultation carries a deadline");
    let wait = expires_at - chrono::Utc::now().timestamp() + 3;
    eprintln!("D2 consultation deadline in {wait} s");
    assert!(wait <= 120, "deadline too far away to test here: {wait} s");
    let done = settle(&op, Duration::from_secs(wait.max(1) as u64 + 10))
        .await
        .unwrap_or_else(|s| panic!("expired consultation never finished: {s:?}"));
    assert_eq!(done.state, OperationState::Failed, "{done:?}");
    assert!(problem_text(&done).contains("expired"), "{done:?}");
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// D3: if the handoff target loses its credential while the switch is in
/// flight, the handoff settles (never stuck) and the target gets no media.
#[tokio::test]
#[ignore = "D3 finding on 8b1dfc93: revoking the target right after the handoff is accepted leaves it Accepted for 30 s (never settles)"]
async fn d3_target_revoked_during_the_switch_settles_and_gets_no_media() {
    let (scene, mut legs, policy) = prepared_scene().await;
    let client = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let op = scene
        .session(&client)
        .handoff(input, Scene::commit_options("d3-handoff", &policy))
        .await
        .unwrap();
    scene.revoke(&scene.target_media, "d3-revoke-target");
    let done = settle(&op, Duration::from_secs(30))
        .await
        .unwrap_or_else(|s| panic!("handoff with a revoked target never settled: {s:?}"));
    eprintln!("D3 settled: {done:?}");
    assert_eq!(
        done.state,
        OperationState::Failed,
        "a revoked switch must not count as done: {done:?}"
    );
    assert!(
        problem_text(&done).contains("revoked"),
        "the switch must settle as revoked: {done:?}"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut r = refs(&mut legs);
    let ((), heard) = flow_during(
        &mut r,
        REMOTE,
        &[],
        Duration::from_millis(1500),
        "d3-remote",
        async {},
    )
    .await;
    assert_eq!(
        heard.counts[TARGET], 0,
        "a revoked target received media: {heard:?}"
    );
    let ((), spoke) = flow_during(
        &mut r,
        TARGET,
        &[],
        Duration::from_millis(1500),
        "d3-target",
        async {},
    )
    .await;
    assert!(
        spoke.counts.iter().all(|c| *c == 0),
        "a revoked target was heard: {spoke:?}"
    );
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// D4: if the consultant loses access mid-consultation, the agent goes
/// straight back to the customer, with no return command.
#[tokio::test]
#[ignore = "D4 finding on 8b1dfc93: after the consultant is revoked, agent and customer do not hear each other without a return command"]
async fn d4_consultant_revoked_returns_agent_to_customer_without_a_return() {
    let (scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "d4-consult").await;
    scene.revoke(&scene.target_media, "d4-revoke-consultant");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_returned(&mut legs[..2], "d4-automatic-return").await;
    let mut r = refs(&mut legs);
    probe(&mut r, TARGET, &[], "d4-consultant-cut-off").await;
    let _ = c.client.close(options()).await;
    scene.shutdown().await;
}

/// D6: after a restart, work that never left the process fails with code
/// `interrupted`, and the client may retry the same operation ID.
#[tokio::test]
#[ignore = "D6 finding on 8b1dfc93: a consultation pending at restart stays Accepted instead of failing with code interrupted"]
async fn d6_pending_consultation_fails_interrupted_after_restart_and_may_be_retried() {
    let (scene, _legs) = Scene::start().await;
    let (client, op) = pending_consult(&scene, "d6-consult").await;
    let saved = op.reference_json();
    let revision = scene.topology().await;
    let _ = client.close(options()).await;
    let scene = scene.restart().await;
    let fresh = scene.client(&scene.controller).await;
    let restored = fresh
        .restore(saved, fresh.operation_kinds().session_consult)
        .unwrap();
    let after = settle(&restored, Duration::from_secs(15))
        .await
        .unwrap_or_else(|s| panic!("pending work was left open by the restart: {s:?}"));
    eprintln!("D6 after restart: {after:?}");
    assert_eq!(after.state, OperationState::Failed, "{after:?}");
    assert!(problem_text(&after).contains("interrupted"), "{after:?}");
    // A changed input under the same operation ID is a different request.
    let mut changed = scene.consult_input(revision, OWNER_CONNECTION, REMOTE_CONNECTION);
    changed.hold = sdk::Hold::ConfiguredMedia;
    let conflict = scene
        .session(&fresh)
        .consult(changed, mutation("d6-consult"))
        .await;
    match &conflict {
        Err(e) => assert_eq!(
            e.kind,
            sdk::ErrorKind::Conflict,
            "a same-ID retry with a changed input must be a conflict: {e:?}"
        ),
        Ok(_) => panic!("a same-ID retry with a changed input was accepted"),
    }
    // The same input under the same operation ID is accepted as a new attempt.
    let retry = scene
        .session(&fresh)
        .consult(
            scene.consult_input(revision, OWNER_CONNECTION, REMOTE_CONNECTION),
            mutation("d6-consult"),
        )
        .await
        .unwrap_or_else(|e| {
            panic!("a same-ID, same-input retry of an interrupted original was refused: {e:?}")
        });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let attempt = retry.status(options()).await.unwrap();
    eprintln!("D6 retry attempt: {attempt:?}");
    assert!(
        !terminal(attempt.state),
        "the retry must run as a new attempt, not replay the interrupted record: {attempt:?}"
    );
    assert!(
        !problem_text(&attempt).contains("interrupted"),
        "the retry still carries the interrupted outcome: {attempt:?}"
    );
    let _ = fresh.close(options()).await;
    scene.shutdown().await;
}

/// D12: a permission removed while a switch is in flight cuts that person's
/// media at once; the switch's own result is applied when it finishes.
#[tokio::test]
#[ignore = "D12 finding on 8b1dfc93: the customer is cut off at once (passes), but the handoff then stays Accepted and never settles"]
async fn d12_customer_revoked_during_the_switch_is_cut_off_at_once() {
    let (scene, mut legs, policy) = prepared_scene().await;
    let client = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let op = scene
        .session(&client)
        .handoff(input, Scene::commit_options("d12-handoff", &policy))
        .await
        .unwrap();
    scene.revoke(&scene.remote_media, "d12-revoke-customer");
    tokio::time::sleep(Duration::from_millis(200)).await;
    {
        let mut r = refs(&mut legs);
        let ((), from) = flow_during(
            &mut r,
            REMOTE,
            &[],
            Duration::from_millis(1500),
            "d12-customer-speaks",
            async {},
        )
        .await;
        assert!(
            from.counts.iter().all(|c| *c == 0),
            "a revoked customer was still heard: {from:?}"
        );
        let ((), to) = flow_during(
            &mut r,
            OWNER,
            &[],
            Duration::from_millis(1500),
            "d12-owner-speaks",
            async {},
        )
        .await;
        assert_eq!(
            to.counts[REMOTE], 0,
            "a revoked customer still received media: {to:?}"
        );
    }
    let done = settle(&op, Duration::from_secs(30))
        .await
        .unwrap_or_else(|s| panic!("handoff never settled after the customer's revocation: {s:?}"));
    eprintln!("D12 handoff settled: {done:?}");
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// D13: ending a call cancels any move or consultation that has not
/// switched yet.
#[tokio::test]
#[ignore = "D13 finding on 8b1dfc93: ending the Session leaves a pending consultation Accepted instead of Cancelled"]
async fn d13_ending_the_session_cancels_a_pending_consultation() {
    let (scene, _legs) = Scene::start().await;
    let (client, op) = pending_consult(&scene, "d13-consult").await;
    let revision = sdk::TopologyRevision::try_from(scene.topology().await).unwrap();
    scene
        .session(&client)
        .end(1000, "d13 end".into(), revision, mutation("d13-end"))
        .await
        .expect("the owner may end the Session")
        .wait(options())
        .await
        .unwrap();
    let done = settle(&op, Duration::from_secs(15))
        .await
        .unwrap_or_else(|s| panic!("a pending consultation outlived its Session: {s:?}"));
    eprintln!("D13 consultation after end: {done:?}");
    assert_eq!(done.state, OperationState::Cancelled, "{done:?}");
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// D14: if every invitee declines, the call ends.
#[tokio::test]
async fn d14_last_invitee_reject_ends_the_session() {
    let scene = Scene::invited().await;
    let remote = scene.client(&scene.remote_media).await;
    let session = scene.session(&remote);
    let revision = session.refresh(options()).await.unwrap().topology_revision;
    session
        .reject(486, "busy".into(), revision, mutation("d14-reject"))
        .await
        .expect("the invitee may reject")
        .wait(options())
        .await
        .unwrap();
    // The Session ends: it records a terminal state and cannot be accepted.
    let state = scene.session_state().await;
    assert!(
        matches!(state.as_str(), "ended" | "rejected" | "cancelled"),
        "the Session stayed {state} after its only invitee rejected"
    );
    let invitee = scene.client(&scene.remote_media).await;
    let late = scene.session(&invitee);
    let revision = late.refresh(options()).await.unwrap().topology_revision;
    let accepted = match late
        .accept(
            serde_json::json!({"audio":["g.711-mu"]}),
            revision,
            mutation("d14-reject-late-accept"),
        )
        .await
    {
        Ok(op) => op.wait(options()).await.is_ok(),
        Err(_) => false,
    };
    assert!(!accepted, "an ended Session accepted a participant");
    let _ = invitee.close(options()).await;
    let _ = remote.close(options()).await;
    scene.shutdown().await;
}

/// D14: if the inviter cancels, the call ends.
#[tokio::test]
async fn d14_inviter_cancel_ends_the_session() {
    let scene = Scene::invited().await;
    let owner = scene.client(&scene.controller).await;
    let session = scene.session(&owner);
    let revision = session.refresh(options()).await.unwrap().topology_revision;
    session
        .cancel_invitation(487, "never mind".into(), revision, mutation("d14-cancel"))
        .await
        .expect("the inviter may cancel")
        .wait(options())
        .await
        .unwrap();
    // The Session ends: it records a terminal state and cannot be accepted.
    let state = scene.session_state().await;
    assert!(
        matches!(state.as_str(), "ended" | "rejected" | "cancelled"),
        "the Session stayed {state} after the inviter cancelled"
    );
    let invitee = scene.client(&scene.remote_media).await;
    let late = scene.session(&invitee);
    let revision = late.refresh(options()).await.unwrap().topology_revision;
    let accepted = match late
        .accept(
            serde_json::json!({"audio":["g.711-mu"]}),
            revision,
            mutation("d14-cancel-late-accept"),
        )
        .await
    {
        Ok(op) => op.wait(options()).await.is_ok(),
        Err(_) => false,
    };
    assert!(!accepted, "an ended Session accepted a participant");
    let _ = invitee.close(options()).await;
    let _ = owner.close(options()).await;
    scene.shutdown().await;
}

// Silence unused-import warnings when some rules are ignored.
#[allow(dead_code)]
fn _uses() {
    let _ = assert_original_audio;
}
