use super::*;

const OP: &str = "op-1";

/// Feeds a snapshot read's result, as [`Preparation::read`] does after the
/// continuation check.
fn rd(p: &mut Preparation, purpose: ReadFor, result: ReadResult) -> Vec<Action> {
    p.step(Input::Read(purpose, result))
}

fn ev(p: &mut Preparation, event: OwnerEvent) -> Vec<Action> {
    p.event(&event)
}

fn core_free(p: &mut Preparation) -> Vec<Action> {
    ev(
        p,
        OwnerEvent::CoreAvailable {
            original: OP.into(),
        },
    )
}

fn signal(p: &mut Preparation, signal: EndpointSignal) -> Vec<Action> {
    set(p, signal, true)
}

fn lost(p: &mut Preparation, signal: EndpointSignal) -> Vec<Action> {
    set(p, signal, false)
}

fn set(p: &mut Preparation, signal: EndpointSignal, on: bool) -> Vec<Action> {
    ev(
        p,
        OwnerEvent::EndpointMedia {
            original: OP.into(),
            connection: "phone".into(),
            signal,
            on,
        },
    )
}

fn deadline(p: &mut Preparation) -> Vec<Action> {
    ev(
        p,
        OwnerEvent::Deadline {
            original: OP.into(),
        },
    )
}

fn revisions(pairs: &[(&str, u64, u64)]) -> Revisions {
    Revisions {
        by_connection: pairs
            .iter()
            .map(|(id, b, a)| (id.to_string(), (*b, *a)))
            .collect(),
    }
}

fn lease() -> Lease {
    Lease {
        kind: crate::replace::LeaseKind::Preparation,
        original: OP.into(),
        generation: 1,
    }
}

fn readers(purpose: ReadFor) -> Action {
    Action::Read {
        purpose,
        custody: Custody::Readers,
    }
}

const MUTED: Plan = Plan { muted_only: true };
const FULL: Plan = Plan { muted_only: false };

/// Drives the attach phase to its applied capture and returns the machine
/// waiting on the activation plan.
fn attached() -> Preparation {
    let mut p = Preparation::new(OP);
    assert_eq!(p.start(), vec![readers(ReadFor::Attach)]);
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Ok(())),
        vec![begin(OP, Phase::Attach)]
    );
    assert_eq!(
        p.on(Report::Begun {
            phase: Phase::Attach,
            expected: 7
        }),
        vec![readers(ReadFor::Attach)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Ok(())),
        vec![Action::CoreAttach]
    );
    assert_eq!(
        p.on(Report::CoreAttached(Ok(()))),
        vec![record(OP, Phase::Attach, true), Action::PlanActivation]
    );
    p
}

/// Drives a muted activation up to the Core call.
fn muted_core() -> Preparation {
    let mut p = attached();
    assert_eq!(
        p.on(Report::Planned(Ok(MUTED))),
        vec![readers(ReadFor::Activate)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Ok(())),
        vec![Action::Live(MediaEffect::CandidateActivationBegun {
            original: OP.into()
        })]
    );
    assert_eq!(
        p.on(Report::Begun {
            phase: Phase::Activate,
            expected: 8
        }),
        vec![Action::CoreActivate]
    );
    p
}

fn prepared() -> Preparation {
    let mut p = muted_core();
    let acts = p.on(Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)]))));
    assert_eq!(acts.last(), Some(&Action::PrepareEndpoint));
    assert_eq!(
        p.on(Report::Prerolled(Ok(lease()))),
        vec![
            Action::Live(MediaEffect::PreparationSnapshotRegistered { lease: lease() }),
            Action::StartEndpoint
        ]
    );
    // The duplex wait starts with the probe on: nothing shown yet.
    assert_eq!(
        p.on(Report::Prepared(Ok(()))),
        vec![Action::Probe { on: true }]
    );
    p
}

/// Prepared, and the endpoint has shown duplex I/O and decoded media: the
/// probe stops and the signal read is asked for.
fn ready() -> Preparation {
    let mut p = prepared();
    assert_eq!(signal(&mut p, EndpointSignal::DuplexIo), vec![]);
    assert_eq!(
        signal(&mut p, EndpointSignal::DecoderObserved),
        vec![Action::Probe { on: false }, readers(ReadFor::Signal)]
    );
    p
}

#[test]
fn the_attach_records_its_applied_capture_before_planning() {
    let p = attached();
    assert!(!p.finished());
}

#[test]
fn an_admission_refused_after_the_begin_keeps_only_an_uncertain_capture() {
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Attach,
        expected: 3,
    });
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Err(LiveRefusal::Stale)),
        vec![
            record(OP, Phase::Attach, false),
            Action::Fail(LiveRefusal::Stale)
        ]
    );
    assert!(p.finished());
}

#[test]
fn an_admission_refused_before_the_begin_records_nothing() {
    let mut p = Preparation::new(OP);
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Err(LiveRefusal::Forbidden)),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    assert_eq!(
        p.on(Report::BeginRefused(Phase::Attach)),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_refused_core_attach_is_recorded_uncertain() {
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Attach,
        expected: 3,
    });
    rd(&mut p, ReadFor::Attach, Ok(()));
    assert_eq!(
        p.on(Report::CoreAttached(Err(ControlError::MetadataBusy))),
        vec![
            record(OP, Phase::Attach, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_full_plan_reads_with_write_custody_and_keeps_only_after_revisions() {
    let mut p = attached();
    assert_eq!(
        p.on(Report::Planned(Ok(FULL))),
        vec![Action::Read {
            purpose: ReadFor::Activate,
            custody: Custody::Write
        }]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Ok(())),
        vec![begin(OP, Phase::Activate)]
    );
    p.on(Report::Begun {
        phase: Phase::Activate,
        expected: 9,
    });
    let after: BTreeMap<_, _> = [("a".to_string(), 5), ("b".to_string(), 12)].into();
    assert_eq!(
        p.on(Report::CoreActivated(Ok(revisions(&[
            ("a", 4, 5),
            ("b", 11, 12)
        ])))),
        vec![record(OP, Phase::Activate, true), Action::PrepareEndpoint]
    );
    assert_eq!(
        p.activation(),
        Some(&Capture::Applied {
            expected: 9,
            audience: Some(Audience::After(after))
        })
    );
}

#[test]
fn a_muted_plan_uses_the_candidate_begin_and_keeps_both_revisions() {
    let mut p = muted_core();
    let both = revisions(&[("c1", 1, 2)]).by_connection;
    assert_eq!(
        p.on(Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)])))),
        vec![record(OP, Phase::Activate, true), Action::PrepareEndpoint]
    );
    assert_eq!(
        p.activation(),
        Some(&Capture::Applied {
            expected: 8,
            audience: Some(Audience::CandidateOnly(both))
        })
    );
}

#[test]
fn a_busy_muted_activation_retries_under_the_same_attempt() {
    let mut p = muted_core();
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![],
        "a busy Core is waited out by event, not by a timer"
    );
    assert_eq!(core_free(&mut p), vec![Action::PlanActivation]);
    assert_eq!(
        p.on(Report::Planned(Ok(MUTED))),
        vec![readers(ReadFor::Activate)]
    );
    // No second begin: the retry runs straight to Core.
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Ok(())),
        vec![Action::CoreActivate]
    );
    // And the capture still names the first begin's generation.
    let acts = p.on(Report::CoreActivated(Ok(revisions(&[("c1", 2, 3)]))));
    assert_eq!(acts[0], record(OP, Phase::Activate, true));
    assert_eq!(
        p.activation(),
        Some(&Capture::Applied {
            expected: 8,
            audience: Some(Audience::CandidateOnly(
                revisions(&[("c1", 2, 3)]).by_connection
            ))
        })
    );
}

#[test]
fn a_retry_refused_busy_again_waits_for_a_new_core_free() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    core_free(&mut p);
    p.on(Report::Planned(Ok(MUTED)));
    rd(&mut p, ReadFor::Activate, Ok(()));
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![],
        "the Core-free event that started this retry is spent"
    );
    assert_eq!(core_free(&mut p), vec![Action::PlanActivation]);
}

#[test]
fn a_busy_full_activation_is_not_retried() {
    let mut p = attached();
    p.on(Report::Planned(Ok(FULL)));
    rd(&mut p, ReadFor::Activate, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Activate,
        expected: 9,
    });
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_retry_that_plans_a_full_activation_stops_uncertain() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    core_free(&mut p);
    assert_eq!(
        p.on(Report::Planned(Ok(FULL))),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_retry_that_runs_out_of_time_is_expired() {
    // Waiting for Core, re-planning, and re-reading.
    for progress in 0..3 {
        let mut p = muted_core();
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
        if progress > 0 {
            core_free(&mut p);
        }
        if progress > 1 {
            p.on(Report::Planned(Ok(MUTED)));
        }
        assert_eq!(
            deadline(&mut p),
            vec![
                record(OP, Phase::Activate, false),
                Action::Fail(LiveRefusal::Expired)
            ]
        );
    }
}

#[test]
fn a_refused_retry_read_is_recorded_uncertain() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    core_free(&mut p);
    p.on(Report::Planned(Ok(MUTED)));
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Err(LiveRefusal::Stale)),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Stale)
        ]
    );
}

#[test]
fn unreadable_revisions_are_recorded_uncertain() {
    let mut p = muted_core();
    assert_eq!(
        p.on(Report::RevisionsUnreadable),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn the_probe_runs_only_until_real_audio_or_duplex_media() {
    // Real remote audio stops the probe at once; the wait goes on.
    let mut p = prepared();
    assert_eq!(
        signal(&mut p, EndpointSignal::RemoteAudioDelivered),
        vec![Action::Probe { on: false }]
    );
    assert_eq!(signal(&mut p, EndpointSignal::DuplexIo), vec![]);
    assert_eq!(
        signal(&mut p, EndpointSignal::DecoderObserved),
        vec![readers(ReadFor::Signal)]
    );
    // Duplex I/O alone, or the decoder report alone, is not enough.
    let mut p = prepared();
    assert_eq!(signal(&mut p, EndpointSignal::DecoderObserved), vec![]);
    assert_eq!(signal(&mut p, EndpointSignal::DecoderObserved), vec![]);
    assert_eq!(
        signal(&mut p, EndpointSignal::DuplexIo),
        vec![Action::Probe { on: false }, readers(ReadFor::Signal)]
    );
}

#[test]
fn signals_that_came_before_the_wait_are_kept() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Ok(Revisions::default())));
    assert_eq!(signal(&mut p, EndpointSignal::DuplexIo), vec![]);
    assert_eq!(signal(&mut p, EndpointSignal::DecoderObserved), vec![]);
    p.on(Report::Prerolled(Ok(lease())));
    // No probe, straight to the signal read.
    assert_eq!(
        p.on(Report::Prepared(Ok(()))),
        vec![readers(ReadFor::Signal)]
    );
}

#[test]
fn a_pending_confirmation_waits_for_it_to_change() {
    let mut p = ready();
    assert_eq!(
        rd(&mut p, ReadFor::Signal, Ok(())),
        vec![Action::CoreObserve]
    );
    assert_eq!(p.on(Report::Observed(Ok(Confirmation::Pending))), vec![]);
    // Other signals and a Core-free event do not re-ask.
    assert_eq!(signal(&mut p, EndpointSignal::DuplexIo), vec![]);
    assert_eq!(core_free(&mut p), vec![]);
    assert_eq!(
        signal(&mut p, EndpointSignal::ConfirmationChanged),
        vec![readers(ReadFor::Signal)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Signal, Ok(())),
        vec![Action::CoreObserve]
    );
    assert!(!p.finished());
}

#[test]
fn a_busy_observation_waits_for_core_to_be_free() {
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    assert_eq!(
        p.on(Report::Observed(Err(ControlError::MetadataBusy))),
        vec![]
    );
    assert_eq!(signal(&mut p, EndpointSignal::ConfirmationChanged), vec![]);
    assert_eq!(core_free(&mut p), vec![readers(ReadFor::Signal)]);
}

#[test]
fn an_event_that_crossed_a_busy_answer_is_not_lost() {
    // Core freed while the activation was outstanding.
    let mut p = muted_core();
    assert_eq!(core_free(&mut p), vec![]);
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![Action::PlanActivation]
    );
    // A Core-free event from before the call does not count for it.
    let mut p = attached();
    p.on(Report::Planned(Ok(MUTED)));
    core_free(&mut p);
    rd(&mut p, ReadFor::Activate, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Activate,
        expected: 8,
    });
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![]
    );
    // The same for the observation and a confirmation change.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    core_free(&mut p);
    signal(&mut p, EndpointSignal::ConfirmationChanged);
    assert_eq!(
        p.on(Report::Observed(Err(ControlError::MetadataBusy))),
        vec![readers(ReadFor::Signal)]
    );
    rd(&mut p, ReadFor::Signal, Ok(()));
    signal(&mut p, EndpointSignal::ConfirmationChanged);
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::Pending))),
        vec![readers(ReadFor::Signal)]
    );
    // A change from before the observation does not count for it.
    let mut p = prepared();
    signal(&mut p, EndpointSignal::ConfirmationChanged);
    signal(&mut p, EndpointSignal::DuplexIo);
    signal(&mut p, EndpointSignal::DecoderObserved);
    rd(&mut p, ReadFor::Signal, Ok(()));
    assert_eq!(p.on(Report::Observed(Ok(Confirmation::Pending))), vec![]);
}

#[test]
fn the_deadline_ends_every_wait() {
    // The duplex wait: the probe stops before the failure.
    let mut p = prepared();
    assert_eq!(
        deadline(&mut p),
        vec![
            Action::Probe { on: false },
            Action::Fail(LiveRefusal::Expired)
        ]
    );
    // Waiting for a confirmation, and for Core during observation.
    for busy in [false, true] {
        let mut p = ready();
        rd(&mut p, ReadFor::Signal, Ok(()));
        p.on(Report::Observed(if busy {
            Err(ControlError::MetadataBusy)
        } else {
            Ok(Confirmation::Pending)
        }));
        assert_eq!(deadline(&mut p), vec![Action::Fail(LiveRefusal::Expired)]);
    }
}

#[test]
fn a_deadline_while_a_result_is_outstanding_stops_the_next_wait() {
    // The result is taken; the wait it would start ends at once.
    let mut p = muted_core();
    assert_eq!(deadline(&mut p), vec![]);
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Expired)
        ]
    );
    // A result that needs no wait does not go on either: nothing new
    // starts after the deadline.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    deadline(&mut p);
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::NotRequired))),
        vec![Action::Fail(LiveRefusal::Expired)]
    );
}

#[test]
fn a_deadline_during_the_activation_never_reaches_proceed() {
    // The validator's probe: the deadline lands while the muted activation
    // is out, and every later step would answer at once.
    let mut p = muted_core();
    signal(&mut p, EndpointSignal::DuplexIo);
    signal(&mut p, EndpointSignal::DecoderObserved);
    assert_eq!(deadline(&mut p), vec![]);
    // Core applied the activation: that is recorded, then nothing new
    // starts (no preroll Core call).
    assert_eq!(
        p.on(Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)])))),
        vec![
            record(OP, Phase::Activate, true),
            Action::Fail(LiveRefusal::Expired)
        ]
    );
    assert!(matches!(p.activation(), Some(Capture::Applied { .. })));
    assert!(p.finished());
    // Feeding the rest of the happy path can never produce a Core call or
    // Proceed.
    for report in [
        Report::Prerolled(Ok(lease())),
        Report::Prepared(Ok(())),
        Report::Observed(Ok(Confirmation::NotRequired)),
        Report::Begun {
            phase: Phase::Readiness,
            expected: 3,
        },
    ] {
        let actions = p.on(report);
        assert!(!actions.contains(&Action::Proceed), "{actions:?}");
        assert!(
            actions.iter().all(|a| a.lane() != Lane::Media),
            "{actions:?}"
        );
    }
}

#[test]
fn after_the_deadline_each_outstanding_result_settles_and_stops() {
    // Each stage with a result outstanding, the result it gets, and what
    // must come out: only records of what already happened, then the
    // failure, never a Core call, read, begin or Proceed.
    let attach_begun = || {
        let mut p = Preparation::new(OP);
        rd(&mut p, ReadFor::Attach, Ok(()));
        p
    };
    let attach_admit = || {
        let mut p = attach_begun();
        p.on(Report::Begun {
            phase: Phase::Attach,
            expected: 1,
        });
        p
    };
    let attach_core = || {
        let mut p = attach_admit();
        rd(&mut p, ReadFor::Attach, Ok(()));
        p
    };
    let activate_begun = || {
        let mut p = attached();
        p.on(Report::Planned(Ok(FULL)));
        rd(&mut p, ReadFor::Activate, Ok(()));
        p
    };
    let readiness_begun = || {
        let mut p = ready();
        rd(&mut p, ReadFor::Signal, Ok(()));
        p.on(Report::Observed(Ok(Confirmation::NotRequired)));
        rd(&mut p, ReadFor::Signal, Ok(()));
        p
    };
    let preroll = || {
        let mut p = muted_core();
        p.on(Report::CoreActivated(Ok(Revisions::default())));
        p
    };
    let cases: Vec<(Preparation, Input, Vec<Action>)> = vec![
        (
            Preparation::new(OP),
            Input::Read(ReadFor::Attach, Ok(())),
            vec![Action::Fail(LiveRefusal::Expired)],
        ),
        (
            attach_begun(),
            Input::Report(Report::Begun {
                phase: Phase::Attach,
                expected: 1,
            }),
            vec![
                record(OP, Phase::Attach, false),
                Action::Fail(LiveRefusal::Expired),
            ],
        ),
        (
            attach_admit(),
            Input::Read(ReadFor::Attach, Ok(())),
            vec![
                record(OP, Phase::Attach, false),
                Action::Fail(LiveRefusal::Expired),
            ],
        ),
        (
            attach_core(),
            Input::Report(Report::CoreAttached(Ok(()))),
            vec![
                record(OP, Phase::Attach, true),
                Action::Fail(LiveRefusal::Expired),
            ],
        ),
        (
            attached(),
            Input::Report(Report::Planned(Ok(FULL))),
            vec![Action::Fail(LiveRefusal::Expired)],
        ),
        (
            activate_begun(),
            Input::Report(Report::Begun {
                phase: Phase::Activate,
                expected: 2,
            }),
            vec![
                record(OP, Phase::Activate, false),
                Action::Fail(LiveRefusal::Expired),
            ],
        ),
        (
            preroll(),
            Input::Report(Report::Prerolled(Ok(lease()))),
            vec![
                Action::Live(MediaEffect::PreparationSnapshotRegistered { lease: lease() }),
                Action::Fail(LiveRefusal::Expired),
            ],
        ),
        (
            readiness_begun(),
            Input::Report(Report::Begun {
                phase: Phase::Readiness,
                expected: 3,
            }),
            vec![
                record(OP, Phase::Readiness, true),
                Action::Fail(LiveRefusal::Expired),
            ],
        ),
    ];
    for (mut p, input, expected) in cases {
        assert_eq!(deadline(&mut p), vec![], "a result is outstanding");
        assert_eq!(p.step(input), expected);
        assert!(p.finished());
    }
}

#[test]
fn duplex_media_that_goes_away_sends_the_machine_back_to_wait() {
    // Lost before the observation: the probe comes back, no observe.
    let mut p = prepared();
    signal(&mut p, EndpointSignal::DuplexIo);
    signal(&mut p, EndpointSignal::DecoderObserved);
    assert_eq!(
        lost(&mut p, EndpointSignal::DuplexIo),
        vec![],
        "already asked for the read; the read result decides"
    );
    assert_eq!(
        rd(&mut p, ReadFor::Signal, Ok(())),
        vec![Action::Probe { on: true }]
    );
    assert_eq!(
        signal(&mut p, EndpointSignal::DuplexIo),
        vec![Action::Probe { on: false }, readers(ReadFor::Signal)]
    );
    // Lost while waiting for a confirmation: back to the duplex wait.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    p.on(Report::Observed(Ok(Confirmation::Pending)));
    assert_eq!(
        lost(&mut p, EndpointSignal::DecoderObserved),
        vec![Action::Probe { on: true }]
    );
    assert_eq!(signal(&mut p, EndpointSignal::ConfirmationChanged), vec![]);
    assert_eq!(
        signal(&mut p, EndpointSignal::DecoderObserved),
        vec![Action::Probe { on: false }, readers(ReadFor::Signal)]
    );
    // Lost while the observation was out and it came back Pending.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    lost(&mut p, EndpointSignal::DuplexIo);
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::Pending))),
        vec![Action::Probe { on: true }]
    );
    // Lost while the observation was out, Core freed meanwhile, then busy.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    lost(&mut p, EndpointSignal::DuplexIo);
    core_free(&mut p);
    assert_eq!(
        p.on(Report::Observed(Err(ControlError::MetadataBusy))),
        vec![Action::Probe { on: true }]
    );
    // Lost while Core was busy: Core free goes back to the wait.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    p.on(Report::Observed(Err(ControlError::MetadataBusy)));
    lost(&mut p, EndpointSignal::DuplexIo);
    assert_eq!(core_free(&mut p), vec![Action::Probe { on: true }]);
    // Core's NotRequired stays the authority once given.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    lost(&mut p, EndpointSignal::DuplexIo);
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::NotRequired))),
        vec![readers(ReadFor::Signal)]
    );
}

#[test]
fn other_signals_during_the_confirmation_wait_do_not_re_ask_core() {
    // While duplex media holds, only a confirmation change ends the wait:
    // real remote audio arriving, or a ready signal repeated, does not.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    p.on(Report::Observed(Ok(Confirmation::Pending)));
    assert_eq!(signal(&mut p, EndpointSignal::RemoteAudioDelivered), vec![]);
    assert_eq!(signal(&mut p, EndpointSignal::DuplexIo), vec![]);
    assert_eq!(signal(&mut p, EndpointSignal::DecoderObserved), vec![]);
    assert_eq!(lost(&mut p, EndpointSignal::RemoteAudioDelivered), vec![]);
    assert_eq!(
        signal(&mut p, EndpointSignal::ConfirmationChanged),
        vec![readers(ReadFor::Signal)]
    );
}

#[test]
fn remote_audio_that_stops_lets_the_probe_resume() {
    let mut p = prepared();
    assert_eq!(
        signal(&mut p, EndpointSignal::RemoteAudioDelivered),
        vec![Action::Probe { on: false }]
    );
    assert_eq!(
        lost(&mut p, EndpointSignal::RemoteAudioDelivered),
        vec![Action::Probe { on: true }]
    );
    // A confirmation "change" reported off is not an edge.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    p.on(Report::Observed(Ok(Confirmation::Pending)));
    assert_eq!(lost(&mut p, EndpointSignal::ConfirmationChanged), vec![]);
    // Nor does it cancel an edge that already arrived.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    signal(&mut p, EndpointSignal::ConfirmationChanged);
    lost(&mut p, EndpointSignal::ConfirmationChanged);
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::Pending))),
        vec![readers(ReadFor::Signal)]
    );
}

#[test]
fn events_for_another_replace_or_after_the_end_change_nothing() {
    let mut p = prepared();
    for event in [
        OwnerEvent::Deadline {
            original: "op-2".into(),
        },
        OwnerEvent::EndpointMedia {
            original: "op-2".into(),
            connection: "phone".into(),
            signal: EndpointSignal::RemoteAudioDelivered,
            on: true,
        },
        OwnerEvent::TargetLost {
            original: "op-2".into(),
            connection: "phone".into(),
        },
        OwnerEvent::RoleChanged {
            original: OP.into(),
            participant: "p1".into(),
            role: "agent".into(),
        },
    ] {
        assert_eq!(p.event(&event), vec![]);
    }
    assert!(!p.finished());
    deadline(&mut p);
    assert!(p.finished());
    assert_eq!(core_free(&mut p), vec![]);
    assert_eq!(signal(&mut p, EndpointSignal::DuplexIo), vec![]);
    assert_eq!(deadline(&mut p), vec![]);
}

fn target_lost(p: &mut Preparation) -> Vec<Action> {
    ev(
        p,
        OwnerEvent::TargetLost {
            original: OP.into(),
            connection: "phone".into(),
        },
    )
}

#[test]
fn a_lost_target_ends_every_wait_forbidden() {
    // The duplex wait: the probe stops before the failure.
    let mut p = prepared();
    assert_eq!(
        target_lost(&mut p),
        vec![
            Action::Probe { on: false },
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
    // The muted activation waiting for Core: recorded uncertain.
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    assert_eq!(
        target_lost(&mut p),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
    // The confirmation wait.
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    p.on(Report::Observed(Ok(Confirmation::Pending)));
    assert_eq!(
        target_lost(&mut p),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_target_lost_during_a_core_call_records_the_result_then_stops() {
    let mut p = muted_core();
    assert_eq!(target_lost(&mut p), vec![], "the activation is outstanding");
    assert_eq!(
        p.on(Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)])))),
        vec![
            record(OP, Phase::Activate, true),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
    // An attach that Core applied after the loss: recorded, no plan.
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Attach,
        expected: 1,
    });
    rd(&mut p, ReadFor::Attach, Ok(()));
    target_lost(&mut p);
    assert_eq!(
        p.on(Report::CoreAttached(Ok(()))),
        vec![
            record(OP, Phase::Attach, true),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn the_first_stop_decides_the_refusal() {
    // Target lost, then the deadline: still Forbidden.
    let mut p = muted_core();
    target_lost(&mut p);
    deadline(&mut p);
    assert_eq!(
        p.on(Report::CoreActivated(Ok(Revisions::default()))),
        vec![
            record(OP, Phase::Activate, true),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
    // The deadline, then the target lost: still Expired.
    let mut p = muted_core();
    deadline(&mut p);
    target_lost(&mut p);
    assert_eq!(
        p.on(Report::CoreActivated(Ok(Revisions::default()))),
        vec![
            record(OP, Phase::Activate, true),
            Action::Fail(LiveRefusal::Expired)
        ]
    );
    // While re-planning, a lost target stops at once.
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    core_free(&mut p);
    assert_eq!(
        target_lost(&mut p),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_target_lost_for_another_replace_changes_nothing() {
    let mut p = prepared();
    assert_eq!(
        p.event(&OwnerEvent::TargetLost {
            original: "op-2".into(),
            connection: "phone".into(),
        }),
        vec![]
    );
    assert!(!p.finished());
    assert_eq!(
        signal(&mut p, EndpointSignal::DuplexIo),
        vec![],
        "still waiting, not stopped"
    );
    assert_eq!(
        signal(&mut p, EndpointSignal::DecoderObserved),
        vec![Action::Probe { on: false }, readers(ReadFor::Signal)]
    );
}

#[test]
fn phase_effects_carry_the_old_phase_names() {
    let names = |actions: &[Action]| -> Vec<(String, String)> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Live(MediaEffect::MediaPhaseBegun { original, phase }) => {
                    Some((format!("begun {original}"), phase.clone()))
                }
                Action::Live(MediaEffect::MediaPhaseRecorded {
                    original, phase, ..
                }) => Some((format!("recorded {original}"), phase.clone())),
                _ => None,
            })
            .collect()
    };
    let mut seen = Vec::new();
    let mut p = Preparation::new(OP);
    seen.extend(names(&rd(&mut p, ReadFor::Attach, Ok(()))));
    p.on(Report::Begun {
        phase: Phase::Attach,
        expected: 1,
    });
    rd(&mut p, ReadFor::Attach, Ok(()));
    seen.extend(names(&p.on(Report::CoreAttached(Ok(())))));
    p.on(Report::Planned(Ok(FULL)));
    seen.extend(names(&rd(&mut p, ReadFor::Activate, Ok(()))));
    p.on(Report::Begun {
        phase: Phase::Activate,
        expected: 2,
    });
    seen.extend(names(
        &p.on(Report::CoreActivated(Ok(Revisions::default()))),
    ));
    p.on(Report::Prerolled(Ok(lease())));
    p.on(Report::Prepared(Ok(())));
    signal(&mut p, EndpointSignal::DuplexIo);
    signal(&mut p, EndpointSignal::DecoderObserved);
    rd(&mut p, ReadFor::Signal, Ok(()));
    p.on(Report::Observed(Ok(Confirmation::NotRequired)));
    seen.extend(names(&rd(&mut p, ReadFor::Signal, Ok(()))));
    seen.extend(names(&p.on(Report::Begun {
        phase: Phase::Readiness,
        expected: 3,
    })));
    let expect = |what: &str, phase: &str| (format!("{what} op-1"), phase.to_owned());
    assert_eq!(
        seen,
        vec![
            expect("begun", "attach"),
            expect("recorded", "attach"),
            expect("begun", "activate"),
            expect("recorded", "activate"),
            expect("begun", "readiness"),
            expect("recorded", "readiness"),
        ]
    );
    assert_eq!(
        [Phase::Attach, Phase::Activate, Phase::Readiness].map(Phase::name),
        ["attach", "activate", "readiness"]
    );
}

#[test]
fn a_refused_observation_fails_without_a_record() {
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    assert_eq!(
        p.on(Report::Observed(Err(ControlError::Refused("gone")))),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_confirmed_endpoint_records_readiness_then_proceeds() {
    let mut p = ready();
    rd(&mut p, ReadFor::Signal, Ok(()));
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::NotRequired))),
        vec![readers(ReadFor::Signal)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Signal, Ok(())),
        vec![begin(OP, Phase::Readiness)]
    );
    assert_eq!(
        p.on(Report::Begun {
            phase: Phase::Readiness,
            expected: 11
        }),
        vec![record(OP, Phase::Readiness, true), Action::Proceed]
    );
    assert!(p.finished());
}

#[test]
fn a_failed_endpoint_preparation_stops_without_a_record() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Ok(Revisions::default())));
    assert_eq!(
        p.on(Report::Prerolled(Err(LiveRefusal::Stale))),
        vec![Action::Fail(LiveRefusal::Stale)]
    );
    let mut p = muted_core();
    p.on(Report::CoreActivated(Ok(Revisions::default())));
    p.on(Report::Prerolled(Ok(lease())));
    assert_eq!(
        p.on(Report::Prepared(Err(LiveRefusal::Stale))),
        vec![Action::Fail(LiveRefusal::Stale)]
    );
}

#[test]
fn a_report_out_of_order_fails_forbidden_and_invents_no_capture() {
    use Input::Report as R;
    let cases: Vec<(Preparation, Input)> = vec![
        (Preparation::new(OP), R(Report::CoreAttached(Ok(())))),
        (
            attached(),
            R(Report::Begun {
                phase: Phase::Attach,
                expected: 1,
            }),
        ),
        (muted_core(), Input::Read(ReadFor::Signal, Ok(()))),
        (ready(), R(Report::Observed(Ok(Confirmation::NotRequired)))),
        (Preparation::new(OP), Input::Read(ReadFor::Activate, Ok(()))),
    ];
    for (mut p, input) in cases {
        assert_eq!(p.step(input), vec![Action::Fail(LiveRefusal::Forbidden)]);
        assert!(p.finished());
        // Nothing more is accepted once failed.
        assert_eq!(
            rd(&mut p, ReadFor::Attach, Ok(())),
            vec![Action::Fail(LiveRefusal::Forbidden)]
        );
    }
}

/// What a replace may write to connect-durable. Preparation owns none of
/// these; they belong to accept, the physical cut and finish.
#[derive(Debug)]
#[allow(dead_code)]
enum DurableWrite {
    Accept,
    CutBegin,
    Finish,
}

/// Stands in for connect-durable: panics on any write other than accept,
/// cut-begin or finish.
#[derive(Default)]
struct FakeDurable {
    writes: Vec<DurableWrite>,
}

impl FakeDurable {
    fn write(&mut self, action: &Action) {
        // No preparation action maps to Accept, CutBegin or Finish.
        panic!("preparation sent {action:?} to the durable lane");
    }
}

/// Routes actions the way the adapter does, by lane.
fn route(durable: &mut FakeDurable, actions: &[Action]) {
    for action in actions {
        match action.lane() {
            Lane::Durable => durable.write(action),
            Lane::Owner | Lane::Media | Lane::Adapter => {}
        }
    }
}

fn every_input() -> Vec<Input> {
    let mut inputs = Vec::new();
    for purpose in [ReadFor::Attach, ReadFor::Activate, ReadFor::Signal] {
        inputs.push(Input::Read(purpose, Ok(())));
        inputs.push(Input::Read(purpose, Err(LiveRefusal::Stale)));
    }
    for phase in [Phase::Attach, Phase::Activate, Phase::Readiness] {
        inputs.push(Input::Report(Report::Begun { phase, expected: 5 }));
        inputs.push(Input::Report(Report::BeginRefused(phase)));
    }
    inputs.extend(
        [
            Report::Planned(Ok(MUTED)),
            Report::Planned(Ok(FULL)),
            Report::Planned(Err(LiveRefusal::Forbidden)),
            Report::CoreAttached(Ok(())),
            Report::CoreAttached(Err(ControlError::MetadataBusy)),
            Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)]))),
            Report::CoreActivated(Err(ControlError::MetadataBusy)),
            Report::CoreActivated(Err(ControlError::Refused("x"))),
            Report::RevisionsUnreadable,
            Report::Prerolled(Ok(lease())),
            Report::Prerolled(Err(LiveRefusal::Stale)),
            Report::Prepared(Ok(())),
            Report::Prepared(Err(LiveRefusal::Stale)),
            Report::Observed(Ok(Confirmation::NotRequired)),
            Report::Observed(Ok(Confirmation::Pending)),
            Report::Observed(Err(ControlError::MetadataBusy)),
            Report::Observed(Err(ControlError::Refused("x"))),
        ]
        .map(Input::Report),
    );
    inputs.extend([
        Input::CoreFree,
        Input::Stop(LiveRefusal::Expired),
        Input::Stop(LiveRefusal::Forbidden),
    ]);
    for signal in [
        EndpointSignal::DuplexIo,
        EndpointSignal::DecoderObserved,
        EndpointSignal::RemoteAudioDelivered,
        EndpointSignal::ConfirmationChanged,
    ] {
        inputs.push(Input::Endpoint(signal, true));
        inputs.push(Input::Endpoint(signal, false));
    }
    inputs
}

#[test]
fn no_preparation_step_reaches_the_durable_sink() {
    // Breadth-first over every reachable state and every input (results,
    // reads and events), until no new state appears. Every action on every
    // path is routed by lane.
    let inputs = every_input();
    let mut durable = FakeDurable::default();
    let mut frontier = vec![Preparation::new(OP)];
    route(&mut durable, &frontier[0].start());
    let (mut proceeded, mut steps) = (false, 0usize);
    let mut seen = std::collections::BTreeSet::new();
    for _depth in 0..40 {
        let mut next = Vec::new();
        for state in &frontier {
            for input in &inputs {
                let mut p = state.clone();
                let stopped = p.stopped.is_some();
                let actions = p.step(input.clone());
                steps += 1;
                // D2: once stopped (deadline, target lost), nothing new
                // starts.
                if stopped || p.stopped.is_some() {
                    assert!(
                        actions.iter().all(|a| a.settles()
                            || matches!(a, Action::Fail(_) | Action::Probe { on: false })),
                        "after the deadline: {actions:?}"
                    );
                }
                route(&mut durable, &actions);
                proceeded |= actions.contains(&Action::Proceed);
                // Every state reached once, until none is new.
                if !p.finished() && seen.insert(format!("{p:?}")) {
                    next.push(p);
                }
            }
        }
        frontier = next;
    }
    assert!(frontier.is_empty(), "the walk did not cover every state");
    assert!(proceeded, "the walk never reached Proceed");
    assert!(steps > 1000, "only {steps} steps");
    assert!(durable.writes.is_empty());
}

#[test]
fn a_read_must_be_the_one_the_stage_waits_for() {
    let live = ReplaceLive::default();
    let mut p = Preparation::new(OP);
    assert_eq!(
        p.read(ReadFor::Activate, &live, 0),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_read_without_the_scene_of_its_custody_refuses_missing() {
    let live = ReplaceLive::default();
    let mut p = Preparation::new(OP);
    assert_eq!(
        p.read(ReadFor::Attach, &live, 0),
        vec![Action::Fail(LiveRefusal::Missing("scene.plain"))]
    );
    // A full plan's activation read needs the write-custody scene.
    let mut p = attached();
    p.on(Report::Planned(Ok(FULL)));
    assert_eq!(
        p.read(ReadFor::Activate, &live, 0),
        vec![Action::Fail(LiveRefusal::Missing("scene.write"))]
    );
}

#[test]
fn an_expired_continuation_is_expired_and_a_revoked_lease_is_stale() {
    assert_eq!(admit(100, true, 99), Ok(()));
    assert_eq!(admit(100, true, 100), Err(LiveRefusal::Expired));
    assert_eq!(admit(100, false, 99), Err(LiveRefusal::Stale));
    // A cancelled (lease moved) and late replace reports the cancel.
    assert_eq!(admit(100, false, 100), Err(LiveRefusal::Stale));
}

#[test]
fn the_preparation_lease_is_kept_for_later_reads() {
    let p = prepared();
    assert_eq!(p.lease(), Some(&lease()));
    assert_eq!(Preparation::new(OP).lease(), None);
}

// ---- reads over a real owner snapshot -------------------------------------

mod snapshot {
    use super::*;
    use crate::replace::live::{
        ConnectionProjection, NativeMedia, Preparation as Prepared, ReplaceContext, Scene,
        SceneReads, SessionProjection, SourceMedia, TargetMedia,
    };
    use crate::replace::{LeaseKind, LiveGenerations};
    use connect_protocol::provisioning::EndpointTransport;
    use serde_json::json;
    use std::sync::Arc;

    fn session() -> SessionProjection {
        SessionProjection {
            session: serde_json::from_value(json!({
                "id": "s1", "conversation_id": "c1", "state": "active", "media": ["audio"],
                "intent": null, "capabilities_offer": null, "codec_preferences": [],
                "is_main": true, "revision": 1, "topology_revision": 1,
                "created_at": 0, "updated_at": 0, "ended_reason": null
            }))
            .expect("session view"),
            actor: serde_json::from_value(json!({
                "participant_id": "p1", "conversation_id": "c1", "identity_id": "i1",
                "kind": "human", "role": "member", "membership_epoch": 1, "active": true,
                "removal_reason": null
            }))
            .expect("member view"),
            conversation_revision: 1,
            present: true,
        }
    }

    fn connection(id: &str) -> ConnectionProjection {
        ConnectionProjection {
            session: session(),
            connection: serde_json::from_value(json!({
                "connection_id": id, "conversation_id": "c1", "session_id": "s1",
                "participant_id": "p1", "membership_epoch": 1, "endpoint_id": "e1",
                "generation": 1, "revision": 1, "state": "active"
            }))
            .expect("prepared connection"),
            runtime_connection_id: format!("rt-{id}"),
            device_id: "d1".into(),
            endpoint_address: "addr".into(),
            endpoint_transport: EndpointTransport::Quic,
            endpoint_capabilities: vec![],
            accepted_capabilities: json!({}),
            presence_role: "member".into(),
            offer: json!({}),
            private_consultation: None,
            handoff_preparation: false,
            publication_suspended: false,
        }
    }

    fn native(id: &str) -> NativeMedia {
        NativeMedia {
            target: connection(id),
            source: None,
            snapshot_stamp: None,
            packet_epoch: None,
            permits_subscriptions: true,
            expires_at: 1_000,
        }
    }

    fn context() -> ReplaceContext {
        ReplaceContext {
            operation_record_id: "r1".into(),
            conversation_id: "c1".into(),
            session_id: "s1".into(),
            participant_id: "p1".into(),
            identity_id: "i1".into(),
            membership_epoch: 1,
            role: "member".into(),
            source_connection_id: "laptop".into(),
            source_runtime_connection_id: "rt-laptop".into(),
            source_generation: 1,
            retained_connection_id: "laptop".into(),
            retained_runtime_connection_id: "rt-laptop".into(),
            retained_generation: 1,
            candidate_connection_id: Some("phone".into()),
            target_endpoint_id: "e1".into(),
            target_endpoint_revision: 1,
            target_device_id: "d1".into(),
            target_device_kind: "phone".into(),
            target_device_platform: "ios".into(),
            target_transport: EndpointTransport::Quic,
            target_address: "addr".into(),
            target_capabilities: vec![],
            target_secret_ref: None,
            target_route_owner_id: "o1".into(),
            sealed: (),
        }
    }

    fn scene(expires_at: i64) -> Arc<Scene> {
        let prepared = Arc::new(Prepared {
            context: context(),
            caller: session(),
            source: SourceMedia::Native(Box::new(native("laptop"))),
            source_session: session(),
            accepted_capabilities: json!({}),
            retained: native("laptop"),
            expires_at,
        });
        Arc::new(Scene {
            media: Arc::new(TargetMedia {
                source: prepared,
                target: connection("phone"),
                expires_at,
            }),
            existing: Default::default(),
            current_sources: Default::default(),
            receive: Default::default(),
            supports_native_quic_established_cut: true,
            expires_at,
        })
    }

    fn live(owner: &LiveGenerations, expires_at: i64) -> ReplaceLive {
        let scene = scene(expires_at);
        ReplaceLive {
            original: OP.into(),
            leases: owner.snapshot(),
            scene: SceneReads {
                plain: Some(scene.clone()),
                write: Some(scene.clone()),
                commit: Some(scene),
            },
            ..ReplaceLive::default()
        }
    }

    #[test]
    fn a_whole_preparation_runs_over_owner_snapshots() {
        let mut owner = LiveGenerations::default();
        let mut p = Preparation::new(OP);
        assert_eq!(
            p.read(ReadFor::Attach, &live(&owner, 1_000), 10),
            vec![begin(OP, Phase::Attach)]
        );
        p.on(Report::Begun {
            phase: Phase::Attach,
            expected: 1,
        });
        p.read(ReadFor::Attach, &live(&owner, 1_000), 10);
        p.on(Report::CoreAttached(Ok(())));
        p.on(Report::Planned(Ok(FULL)));
        p.read(ReadFor::Activate, &live(&owner, 1_000), 10);
        p.on(Report::Begun {
            phase: Phase::Activate,
            expected: 2,
        });
        p.on(Report::CoreActivated(Ok(Revisions::default())));
        let lease = owner.issue(LeaseKind::Preparation, OP);
        p.on(Report::Prerolled(Ok(lease)));
        p.on(Report::Prepared(Ok(())));
        signal(&mut p, EndpointSignal::DuplexIo);
        signal(&mut p, EndpointSignal::DecoderObserved);
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 1_000), 10),
            vec![Action::CoreObserve]
        );
        p.on(Report::Observed(Ok(Confirmation::NotRequired)));
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 1_000), 10),
            vec![begin(OP, Phase::Readiness)]
        );
    }

    #[test]
    fn an_expired_continuation_refuses_expired() {
        let owner = LiveGenerations::default();
        let mut p = Preparation::new(OP);
        assert_eq!(
            p.read(ReadFor::Attach, &live(&owner, 10), 10),
            vec![Action::Fail(LiveRefusal::Expired)]
        );
    }

    #[test]
    fn a_read_after_the_owner_revoked_the_preparation_lease_refuses_stale() {
        let mut owner = LiveGenerations::default();
        let mut p = prepared_with(owner.issue(LeaseKind::Preparation, OP));
        owner.revoke(LeaseKind::Preparation, OP);
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 1_000), 10),
            vec![Action::Fail(LiveRefusal::Stale)]
        );
    }

    #[test]
    fn a_cancelled_and_late_replace_refuses_stale_not_expired() {
        let mut owner = LiveGenerations::default();
        let mut p = prepared_with(owner.issue(LeaseKind::Preparation, OP));
        owner.revoke(LeaseKind::Preparation, OP);
        // The continuation has also expired at `now`.
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 10), 10),
            vec![Action::Fail(LiveRefusal::Stale)]
        );
    }

    fn prepared_with(lease: Lease) -> Preparation {
        let mut p = muted_core();
        p.on(Report::CoreActivated(Ok(Revisions::default())));
        p.on(Report::Prerolled(Ok(lease)));
        p.on(Report::Prepared(Ok(())));
        signal(&mut p, EndpointSignal::DuplexIo);
        signal(&mut p, EndpointSignal::DecoderObserved);
        p
    }
}
