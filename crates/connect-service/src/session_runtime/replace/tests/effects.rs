use super::*;

fn cut_attempt(operation: &str) -> connect_session_runtime::CutAttempt {
    connect_session_runtime::CutAttempt {
        original: o(operation),
        route_generation: 2,
        sequence: 3,
    }
}

/// E2: only the accept, the begun external attempts and the finish reach
/// the durable writer; preparation phase effects stay in owner memory.
#[tokio::test]
async fn only_accept_effect_begins_and_finish_reach_the_durable_writer() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-tel", 60_000))
        .unwrap();
    prepared(&r, "op-tel").await;
    let accepted = Writes {
        accepts: 1,
        ..Default::default()
    };
    assert_eq!(r.sink.writes(), accepted);
    let original = || o("op-tel").as_str().to_owned();
    let owner_only = vec![
        MediaEffect::MediaPhaseBegun {
            original: original(),
            phase: "attach".into(),
        },
        MediaEffect::CandidateActivationBegun {
            original: original(),
        },
        MediaEffect::MediaPhaseRecorded {
            original: original(),
            phase: "attach".into(),
            ok: true,
        },
        MediaEffect::TelephonePhase {
            original: original(),
            phase: "attach".into(),
        },
    ];
    for effect in &owner_only {
        assert_eq!(
            r.carriers.record_durable(effect),
            Err(DurableError::Refused),
            "{effect:?} is owner memory only"
        );
    }
    r.carriers.report(r.slot, owner_only);
    assert_eq!(r.sink.writes(), accepted, "phase effects write nothing");
    // The dial begin commits (Committing plus the attempt) before the path
    // sends its INVITE; the cut begin is a second attempt.
    r.carriers
        .record_durable(&MediaEffect::DialBegun {
            original: original(),
            revision: 3,
            call_id: "call-1@pbx".into(),
        })
        .unwrap();
    let key = submit("op-tel", 0).key;
    let record = r.sink.memory.record(&key).unwrap();
    assert_eq!(record.state, DurableState::Committing);
    assert!(record
        .attempts
        .iter()
        .any(|a| a.provider == "sip-invite" && a.idempotency_key == "call-1@pbx"));
    r.carriers.report(
        r.slot,
        vec![MediaEffect::CutBegun {
            attempt: cut_attempt("op-tel"),
            revision: 4,
        }],
    );
    eventually("cut begin recorded", || r.sink.writes().externals == 2).await;
    assert!(r
        .sink
        .memory
        .record(&key)
        .unwrap()
        .attempts
        .iter()
        .any(|a| a.provider == "telephone-cut"
            && a.idempotency_key == format!("{}:4:2:3", original())));
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 2,
            ..Default::default()
        }
    );
    r.carriers.report(
        r.slot,
        vec![MediaEffect::Finished {
            original: original(),
            outcome: FinishOutcome::Unknown,
        }],
    );
    eventually("finish", || finished(&r, "op-tel").is_some()).await;
    let done = finished(&r, "op-tel").expect("one finish");
    assert_eq!(done.outcome, Some(Finish::Unknown));
    let writes = r.sink.writes();
    assert_eq!(
        (writes.accepts, writes.externals, writes.finishes),
        (1, 2, 1)
    );
    r.stop.cancel();
}

fn prepare_effect(operation: &str) -> Effect {
    Effect::Prepare {
        original: o(operation),
        candidate: c("phone"),
        generation: 1,
        required: vec![audio(Direction::Send)],
    }
}

/// M1: durable effects a media call returns are written on the durable
/// lane. The media call returns while the writer is held, from inside a
/// tokio runtime, without blocking or panicking; the writes land in order
/// once the writer is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_media_effects_never_block_the_media_call() {
    use connect_media::replace::Begun;
    let r = accepted_rig("op-lane").await;
    r.sink.hold_begins.store(true, Ordering::Release);
    r.sink.hold();
    let original = || o("op-lane").as_str().to_owned();
    *r.media.emit.lock().unwrap() = vec![
        MediaEffect::DialBegun {
            original: original(),
            revision: 1,
            call_id: "call-lane".into(),
        },
        MediaEffect::CutBegun {
            attempt: cut_attempt("op-lane"),
            revision: 2,
        },
        MediaEffect::Finished {
            original: original(),
            outcome: FinishOutcome::Cancelled,
        },
    ];
    let started = std::time::Instant::now();
    Carriers::media(&*r.carriers, r.slot, prepare_effect("op-lane"));
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the media call returned without waiting for the writer"
    );
    assert_eq!(r.sink.writes().externals, 0, "held: nothing written yet");
    assert!(
        r.media.sent.lock().unwrap().is_empty(),
        "nothing sent before its record"
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-lane").is_some()).await;
    let writes = r.sink.writes();
    assert_eq!((writes.externals, writes.finishes), (2, 1));
    assert_eq!(
        *r.media.sent.lock().unwrap(),
        vec![
            Begun::Dial {
                revision: 1,
                call_id: "call-lane".into()
            },
            Begun::Cut {
                attempt: cut_attempt("op-lane"),
                revision: 2
            }
        ],
        "each step sent after its own record, in order"
    );
    assert_eq!(
        finished(&r, "op-lane").unwrap().outcome,
        Some(Finish::Cancelled)
    );
    r.stop.cancel();
}

/// Validator 03 finding 4: a media or rvoip thread outside the tokio
/// runtime that returns durable effects still hands them to the durable
/// lane. The call returns at once with nothing written on that thread; the
/// lane writes them, in order, on the service runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_effects_from_a_thread_outside_the_runtime_go_to_the_lane() {
    let r = accepted_rig("op-thread").await;
    r.sink.hold_begins.store(true, Ordering::Release);
    r.sink.hold();
    *r.media.emit.lock().unwrap() = vec![
        MediaEffect::CutBegun {
            attempt: cut_attempt("op-thread"),
            revision: 1,
        },
        MediaEffect::Finished {
            original: o("op-thread").as_str().into(),
            outcome: FinishOutcome::Cancelled,
        },
    ];
    let (carriers, slot) = (r.carriers.clone(), r.slot);
    let (tx, rx) = std::sync::mpsc::channel();
    let caller = std::thread::spawn(move || {
        let outside = tokio::runtime::Handle::try_current().is_err();
        Carriers::media(&*carriers, slot, prepare_effect("op-thread"));
        let _ = tx.send(outside);
    });
    // An inline write would block this thread on the held writer.
    let outside = rx
        .recv_timeout(Duration::from_millis(500))
        .expect("the call returned without waiting for the writer");
    assert!(outside, "the caller was outside the runtime");
    caller.join().unwrap();
    let writes = r.sink.writes();
    assert_eq!(
        (writes.externals, writes.finishes),
        (0, 0),
        "nothing was written on the calling thread"
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-thread").is_some()).await;
    let writes = r.sink.writes();
    assert_eq!((writes.externals, writes.finishes), (1, 1));
    r.stop.cancel();
}

/// M2: a dial whose begin record fails is never sent (no INVITE).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_dial_begin_sends_no_invite() {
    use connect_media::replace::Begun;
    let r = accepted_rig("op-dial").await;
    r.sink.memory.fail_next(DurableError::Refused);
    *r.media.emit.lock().unwrap() = vec![MediaEffect::DialBegun {
        original: o("op-dial").as_str().into(),
        revision: 1,
        call_id: "call-dial".into(),
    }];
    Carriers::media(&*r.carriers, r.slot, prepare_effect("op-dial"));
    eventually("begin outcome", || {
        !r.media.begins.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *r.media.begins.lock().unwrap(),
        vec![(
            Begun::Dial {
                revision: 1,
                call_id: "call-dial".into()
            },
            false
        )]
    );
    assert!(r.media.sent.lock().unwrap().is_empty(), "no INVITE");
    assert_eq!(r.sink.writes().externals, 0);
    r.stop.cancel();
}

/// M2: a cut whose begin record fails is never applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_cut_begin_applies_no_cut() {
    use connect_media::replace::Begun;
    let r = accepted_rig("op-cutfail").await;
    r.sink.memory.fail_next(DurableError::Unknown);
    *r.media.emit.lock().unwrap() = vec![MediaEffect::CutBegun {
        attempt: cut_attempt("op-cutfail"),
        revision: 7,
    }];
    Carriers::media(&*r.carriers, r.slot, prepare_effect("op-cutfail"));
    eventually("begin outcome", || {
        !r.media.begins.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *r.media.begins.lock().unwrap(),
        vec![(
            Begun::Cut {
                attempt: cut_attempt("op-cutfail"),
                revision: 7
            },
            false
        )]
    );
    assert!(r.media.sent.lock().unwrap().is_empty(), "no cut");
    r.stop.cancel();
}
