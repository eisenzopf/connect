//! The provider's owner keeps its reader through each request, so a revocation
//! waits until no private text is leaving. A cancellation does not wait.
use super::*;
use std::sync::Barrier;
use std::time::{Duration, Instant};

/// Cancels as a client's signed command does, with its asserted scope.
fn try_cancel(
    f: &Fixture,
    origin: &NativeConsultationOrigin,
    id: &str,
) -> crate::Result<OperationRecord> {
    f.store.execute_operation_action_claim(
        &f.keys[0],
        crate::PeerOperationClaim {
            action: OperationAction::Cancel {
                operation_id: id.into(),
                target_operation_id: origin.request().operation_id.clone(),
                reason: None,
            },
            conversation_id: Some(f.cid.clone()),
            session_id: Some(origin.request().session_id.clone()),
            connection_id: None,
        },
    )
}

#[test]
fn a_cancellation_is_recorded_while_a_creation_or_an_export_is_under_way() {
    for exporting in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let (read, attempt, capture) = if exporting {
            let capture = created(&f, &context, "request-under-way");
            let read = unbusy(|| f.store.try_private_provider_read(&context));
            (read, None, Some(capture))
        } else {
            let attempt = unbusy(|| {
                let read = f.store.try_private_provider_read(&context)?;
                f.store
                    .begin_private_provider_context(context.clone(), read)
            });
            let read = unbusy(|| f.store.try_private_provider_creation_read(&attempt));
            (read, Some(attempt), None)
        };
        // When the Session holds the consultation, the request also reads the
        // operation's own record.
        let record = crate::AuthorityScope::record(origin.record_id(), crate::AuthorityMode::Read);
        let own = f.store.try_acquire_authority(&[record.unwrap()]).unwrap();
        let began = Instant::now();
        let decision = try_cancel(&f, &origin, "cancel-under-way").unwrap();
        assert!(began.elapsed() < Duration::from_secs(1), "it did not wait");
        assert_eq!(decision.result.unwrap()["disposition"], "cancel_requested");
        let again = try_cancel(&f, &origin, "cancel-under-way").unwrap();
        assert_eq!(again.result.unwrap()["disposition"], "cancel_requested");
        // The request keeps its reader. A writer still waits for it.
        let writer = crate::AuthorityScope::identity(
            &f.store.revalidate(&f.keys[0]).unwrap().identity_id,
            crate::AuthorityMode::Write,
        )
        .unwrap();
        assert_eq!(
            f.store.try_acquire_authority(&[writer]).err().unwrap().code,
            "authority-busy"
        );
        drop((read, own));
        assert_eq!(original(&f, &origin).state, OperationState::Preparing);
        // An instance that the provider reports only now is kept and ended.
        let capture = capture.unwrap_or_else(|| {
            let late = attempt.unwrap().created("late-instance".into()).unwrap();
            f.store.record_private_provider_created(&late).unwrap();
            late
        });
        assert_eq!(original(&f, &origin).state, OperationState::Preparing);
        f.store
            .record_private_provider_created_closed(&capture)
            .unwrap();
        assert_eq!(original(&f, &origin).state, OperationState::Cancelled);
    }
}

#[test]
fn a_cancellation_behind_a_waiting_writer_answers_busy_and_then_succeeds() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _capture = created(&f, &context, "writer-is-waiting");
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let scope = |mode| crate::AuthorityScope::conversation(&f.cid, mode).unwrap();
    std::thread::scope(|threads| {
        let waiting = threads.spawn(|| {
            f.store
                .acquire_authority(
                    &[scope(crate::AuthorityMode::Write)],
                    &crate::AuthorityWait::new(Duration::from_secs(10)),
                )
                .map(drop)
        });
        // New readers are refused as soon as the writer waits.
        let until = Instant::now() + Duration::from_secs(5);
        while f
            .store
            .try_acquire_authority(&[scope(crate::AuthorityMode::Read)])
            .is_ok()
        {
            assert!(Instant::now() < until, "the writer never waited");
            std::thread::sleep(Duration::from_millis(1));
        }
        let began = Instant::now();
        let refused = try_cancel(&f, &origin, "cancel-behind-writer").unwrap_err();
        assert_eq!(refused.code, "authority-busy");
        assert!(began.elapsed() < Duration::from_secs(3), "a bounded answer");
        assert!(
            !waiting.is_finished(),
            "the writer still waits for the request"
        );
        drop(read);
        waiting.join().unwrap().unwrap();
    });
    // The refusal changed nothing, so the same request goes through now.
    let decision = unbusy(|| try_cancel(&f, &origin, "cancel-behind-writer"));
    assert_eq!(decision.result.unwrap()["disposition"], "cancel_requested");
}

#[test]
fn two_cancellations_at_once_stop_one_original() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let capture = created(&f, &context, "cancelled-twice");
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let start = Barrier::new(2);
    let answers = std::thread::scope(|threads| {
        ["cancel-one", "cancel-two"]
            .map(|id| {
                let (f, origin, start) = (&f, &origin, &start);
                threads.spawn(move || {
                    start.wait();
                    unbusy(|| try_cancel(f, origin, id))
                })
            })
            .map(|thread| thread.join().unwrap())
    });
    for answer in &answers {
        assert_eq!(
            answer.result.as_ref().unwrap()["disposition"],
            "cancel_requested"
        );
    }
    assert_ne!(answers[0].record_id, answers[1].record_id);
    drop(read);
    assert_eq!(original(&f, &origin).state, OperationState::Preparing);
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    assert_eq!(original(&f, &origin).state, OperationState::Cancelled);
}

#[test]
fn a_cancellation_and_the_media_preparation_at_once_leave_one_outcome() {
    for _ in 0..3 {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let receipt = delivered(&f, &context);
        let start = Barrier::new(2);
        let lease = std::thread::scope(|threads| {
            let cancelling = threads.spawn(|| {
                start.wait();
                unbusy(|| try_cancel(&f, &origin, "cancel-against-media"))
            });
            start.wait();
            let lease = settled(|| {
                f.store.prepare_native_consultation(
                    try_read(&f, &sources, &candidate, &origin)?,
                    media_plan(&origin, &sources, &candidate),
                )
            });
            let decision = cancelling.join().unwrap();
            assert_eq!(decision.result.unwrap()["disposition"], "cancel_requested");
            lease
        });
        // Whichever came first, the media switch can no longer be submitted.
        if let Ok(Some(lease)) = lease {
            assert!(f.store.native_consultation_attempt_read(&lease).is_err());
        }
        assert_eq!(original(&f, &origin).state, OperationState::Preparing);
        f.store.record_private_provider_closed(&receipt).unwrap();
        assert_eq!(original(&f, &origin).state, OperationState::Cancelled);
    }
}

#[test]
fn a_cancellation_after_the_media_preparation_waits_for_the_readers() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _receipt = delivered(&f, &context);
    let _lease = settled(|| {
        f.store.prepare_native_consultation(
            try_read(&f, &sources, &candidate, &origin)?,
            media_plan(&origin, &sources, &candidate),
        )
    })
    .unwrap()
    .unwrap();
    // Audio that may still reach somebody keeps such a reader.
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let listening = f.store.try_acquire_authority(&[scope]).unwrap();
    let refused = try_cancel(&f, &origin, "cancel-prepared").unwrap_err();
    assert_eq!(refused.code, "authority-busy");
    drop(listening);
    let decision = unbusy(|| try_cancel(&f, &origin, "cancel-prepared"));
    assert_eq!(decision.result.unwrap()["disposition"], "cancel_requested");
}

thread_local! {
    static AT_BEGIN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}
/// Runs what `AT_BEGIN` holds when this thread begins its next write.
fn at_begin(sql: &str) {
    if sql.starts_with("BEGIN IMMEDIATE") {
        if let Some(run) = AT_BEGIN.take() {
            run();
        }
    }
}

/// The locks were chosen for an original without media. If its media switch is
/// there when the write begins, the cancellation must choose them again.
#[test]
fn media_prepared_between_admission_and_the_write_refuses_the_cancellation() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _receipt = delivered(&f, &context);
    settled(|| {
        f.store.prepare_native_consultation(
            try_read(&f, &sources, &candidate, &origin)?,
            media_plan(&origin, &sources, &candidate),
        )
    })
    .unwrap()
    .unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let switches = owner.private_executions.get().unwrap();
    AT_BEGIN.set(Some(Box::new(switches.hide_for_test(origin.record_id()))));
    f.store.connection().unwrap().trace(Some(at_begin));
    let refused = try_cancel(&f, &origin, "cancel-between");
    f.store.connection().unwrap().trace(None);
    assert!(AT_BEGIN.take().is_none(), "the write never began");
    assert_eq!(refused.unwrap_err().code, "authority-busy");
    let decision = unbusy(|| try_cancel(&f, &origin, "cancel-between"));
    assert_eq!(decision.result.unwrap()["disposition"], "cancel_requested");
}
