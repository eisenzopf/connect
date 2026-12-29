//! Actual signed native preparation, one injected pre-Core refusal, and duplex
//! preservation. This is not a full media-quality or transport-cell rehearsal.
use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[tokio::test]
async fn production_pre_core_adoption_refusal_keeps_original_duplex_and_never_replays_movement() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RefuseBeforeCore,
    )
    .await;
}

// Retain the actual owner Arcs. Reconstructing a new connection with the
// same public ID or generation must not satisfy either custody assertion.
pub(in super::super) struct Originals {
    pub(super) source: Arc<connect_store::NativeMediaOrigin>,
    pub(super) retained: Arc<connect_store::NativeMediaOrigin>,
    pub(super) target: String,
}

fn current(f: &Fixture, id: &str) -> Arc<connect_store::NativeMediaOrigin> {
    let store = &f.server.store;
    let origin = store.held_origin_for_test("native-session", id).unwrap();
    assert_eq!(origin.connection_id(), id);
    assert_eq!(origin.generation(), 1);
    assert!(store.try_native_connection_current(&origin).unwrap());
    origin
}

pub(in super::super) fn original_bindings(f: &Fixture, target: &str) -> Originals {
    let before = Originals {
        source: current(f, "codec-target"),
        retained: current(f, "codec-source"),
        target: target.into(),
    };
    assert_ne!(
        before.retained.runtime_connection_id(),
        before.source.runtime_connection_id()
    );
    assert_ne!(before.target, before.source.runtime_connection_id());
    assert_ne!(before.target, before.retained.runtime_connection_id());
    before
}

impl Originals {
    pub(in super::super) fn core_pair(
        &self,
    ) -> (
        &connect_store::NativeMediaOrigin,
        &connect_store::NativeMediaOrigin,
    ) {
        (&self.retained, &self.source)
    }

    pub(super) fn verify(&self, f: &Fixture, moved: bool, ready: bool) {
        use rvoip_core::ids::ConnectionId;
        assert!(Arc::ptr_eq(&self.retained, &current(f, "codec-source")));
        if moved {
            super::absent(f, "codec-target");
        } else {
            assert!(Arc::ptr_eq(&self.source, &current(f, "codec-target")));
        }
        let session = f
            .server
            .service
            .canonical_session_metadata_for_test("native-session")
            .unwrap();
        let live = session.read().unwrap();
        let present = |id: &str| {
            live.connections
                .contains_key(&ConnectionId::from_string(id))
        };
        assert!(present(self.retained.runtime_connection_id()));
        assert_eq!(present(self.source.runtime_connection_id()), !moved);
        assert_eq!(present(&self.target), ready);
    }
}

pub(in super::super) async fn verify(
    f: &Fixture,
    credential: &str,
    command: &TransitionCommand,
    candidate: &str,
    prepared: &OperationRecord,
    controller: &mut CanonicalHttpClient,
    peers: &mut [Peer],
    armed: Arc<AtomicBool>,
    before: Originals,
) {
    let stopped = operation_watch::observe(
        f,
        credential,
        &command.operation_id,
        operation_watch::Need::State(OperationState::Failed),
        Duration::from_secs(10),
    )
    .await;
    assert!(
        !armed.load(Ordering::Acquire),
        "pre-Core refusal not reached"
    );
    assert_eq!(stopped.record_id, prepared.record_id);
    // An operation lists its attempts (connect-operations.md, "Effects of an
    // operation"). The one switch that was issued and refused before Core is
    // listed once, and not as confirmed.
    let [switch] = stopped.effects.as_slice() else {
        panic!("one issued switch: {:?}", stopped.effects)
    };
    eprintln!("the refused switch is listed as {switch:?}");
    assert_eq!(switch.provider, "native-replacement-commit");
    assert_eq!(switch.attempt, 1);
    assert_ne!(switch.state, EffectState::Confirmed);
    assert_eq!(stopped.problem.as_ref().unwrap()["code"], "refused");
    let steps = movement_steps(f, &command.operation_id);
    assert_eq!(steps.len(), 9);
    confirmed_setup(&steps[..7], 3);
    assert_eq!(steps[1].change["Setup"]["target"], before.target);
    let issue = &steps[7];
    assert_eq!(
        (issue.kind, issue.attempt, issue.terminal),
        (4, Some(issue.seq), false)
    );
    assert!(issue.change["Issue"]["effect"]
        .as_i64()
        .is_some_and(|n| n > 0));
    let finish = &steps[8];
    assert_eq!(
        (finish.kind, finish.attempt, finish.terminal),
        (5, Some(issue.seq), true)
    );
    stopped_finish(&finish.change["Finish"], &stopped);
    super::unpublished(f, candidate, &stopped.record_id);
    super::settled(f, &command.operation_id, 2).await;
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .replacement_preparations,
        0
    );
    before.verify(f, false, false);
    peers[2].live = false;
    probe(
        peers,
        0,
        &[1],
        "pre-Core-refusal-retains-original-remote-to-source",
    )
    .await;
    probe(
        peers,
        1,
        &[0],
        "pre-Core-refusal-retains-original-source-to-remote",
    )
    .await;
    controller.transition(command.clone()).await.unwrap();
    let repeated = status(f, credential, &command.operation_id).await;
    assert_eq!(repeated, stopped);
    assert_eq!(movement_steps(f, &command.operation_id), steps);
    before.verify(f, false, false);
    super::unpublished(f, candidate, &repeated.record_id);
    super::settled(f, &command.operation_id, 2).await;
}

#[tokio::test]
async fn production_retained_revision_waits_for_the_original_finish_after_writer_rollback() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RetainedWriter,
    )
    .await;
}

/// Core has cut and installation succeeded. A real Conversation read now
/// prevents the requested writer from admitting the staged Finish job.
#[allow(clippy::too_many_arguments)]
pub(in super::super) async fn held_writer(
    f: &Fixture,
    credential: &str,
    command: &TransitionCommand,
    prepared: &OperationRecord,
    controller: &mut CanonicalHttpClient,
    candidate: &str,
    pause: connect_service::canonical_media_projection_fixture::ReplacementProjectionPause,
    receiver: Arc<connect_store::NativeMediaOrigin>,
    before: u64,
) {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    tokio::time::timeout(Duration::from_secs(5), pause.entered())
        .await
        .expect("installed successor");
    let record = &prepared.record_id;
    let room = prepared.conversation_id.as_deref().unwrap();
    let retained = || receiver.retained_stream_revision_for_test().unwrap();
    assert_eq!(
        retained(),
        before,
        "installation must not publish a receiver revision"
    );
    let probe = f
        .server
        .service
        .watch_native_stop_for_test(&command.operation_id, room);
    probe.arm_installed_writer_refusal(record);
    let pending = probe.pending(record, true).await;
    let issue = movement_steps(f, &command.operation_id);
    assert_eq!(issue.len(), 8);
    assert_eq!(issue[7].kind, 4);
    let scope = AuthorityScope::conversation(room, AuthorityMode::Read).unwrap();
    let store = f.server.store.clone();
    let read = tokio::task::spawn_blocking(move || {
        store
            .acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap()
    })
    .await
    .unwrap();
    pause.release();
    tokio::time::timeout(Duration::from_secs(8), probe.installed_rollback())
        .await
        .expect("exact Finish job did not roll back");
    assert_eq!(
        retained(),
        before,
        "a rolled-back Finish must change neither projection"
    );
    assert_eq!(probe.pending(record, true).await, pending);
    assert_eq!(movement_steps(f, &command.operation_id), issue);
    super::unpublished(f, candidate, record);
    drop(read);
    tokio::task::spawn_blocking(move || probe.release_writer())
        .await
        .unwrap();
    // Deliver only a retry hint. The original pending writer and signal
    // must be reused, with no second physical Issue or new operation.
    controller.transition(command.clone()).await.unwrap();
    let done = operation_watch::observe(
        f,
        credential,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(done.record_id, *record);
    let final_steps = movement_steps(f, &command.operation_id);
    assert_eq!(final_steps.len(), 9);
    assert_eq!(final_steps[..8], issue[..]);
    let bytes: Vec<u8> =
        serde_json::from_value(final_steps[8].change["Finish"]["payload"].clone()).unwrap();
    let receipt: Value = serde_json::from_slice(&bytes).unwrap();
    let sealed = &receipt["retained_receiver_revision"];
    assert_eq!(
        sealed["runtime_connection_id"],
        receiver.runtime_connection_id()
    );
    assert_eq!(sealed["generation"], receiver.generation());
    assert_eq!(sealed["before"], before);
    assert_eq!(sealed["after"], before + 1);
    assert_eq!(retained(), before + 1);
}
