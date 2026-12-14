use super::*;

fn dial(call_id: &str) -> Begun {
    Begun::Dial {
        revision: 4,
        call_id: call_id.into(),
    }
}

/// Counter: while the DialBegun record is unconfirmed no INVITE may go out:
/// the submission's report is refused, and only a committed record returns
/// [`Dispatch::Invite`], once.
#[test]
fn no_invite_before_the_dial_record_is_confirmed() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    assert!(leg.dial_pending() && !leg.invite_sent());
    assert_eq!(leg.submitted(&[call("c1")]), Err(Refusal::Forbidden));
    // A record for another call is not this dial's.
    assert_eq!(leg.recorded(&dial("c2"), true), Err(Refusal::Forbidden));
    assert_eq!(
        leg.recorded(&dial("c1"), true),
        Ok((
            Dispatch::Invite {
                call_id: "c1".into()
            },
            None
        ))
    );
    assert!(leg.invite_sent());
    assert_eq!(
        leg.recorded(&dial("c1"), true),
        Err(Refusal::Forbidden),
        "once"
    );
    assert!(leg.submitted(&[call("c1")]).is_ok());
}

/// Counter: a DialBegun record that failed sends nothing; the replace
/// finishes failed at the submission with nothing to tear down, and no
/// later report can make the INVITE count.
#[test]
fn a_failed_dial_record_sends_no_invite_and_finishes_failed() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    let _ = leg.take_durable();
    assert_eq!(
        leg.recorded(&dial("c1"), false),
        Ok((
            Dispatch::Nothing,
            Some(Progress::TelephoneUncertain {
                stage: Stage::Submission
            })
        ))
    );
    assert!(!leg.invite_sent());
    assert_eq!(
        leg.take_durable(),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Submission,
            problem: FinishProblem::Uncertain
        })]
    );
    assert_eq!(leg.submitted(&[call("c1")]), Err(Refusal::Forbidden));
    assert_eq!(
        leg.abandon(),
        Err(Refusal::Forbidden),
        "nothing to tear down"
    );
}

/// A replace cancelled while its dial record is being written sends no
/// INVITE when the record commits; the call never existed, so it finishes
/// cancelled without a teardown.
#[test]
fn a_dial_recorded_after_a_cancel_sends_nothing() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    let _ = leg.take_durable();
    assert_eq!(leg.cancel(), Ok(Progress::Ended));
    assert_eq!(leg.abandon(), Err(Refusal::Forbidden));
    assert_eq!(leg.torn_down(true), Err(Refusal::Forbidden));
    let (dispatch, _) = leg.recorded(&dial("c1"), true).unwrap();
    assert_eq!(dispatch, Dispatch::Nothing);
    assert!(!leg.invite_sent());
    assert_eq!(leg.take_durable(), vec![Durable::Finish(Finish::Cancelled)]);
}

/// Counter: while the CutBegun record is unconfirmed no cut happens: the
/// programme and the cut are refused. A failed record sends no cut, tears
/// the dialed call down and finishes failed `not_published` at the commit.
#[test]
fn no_cut_before_its_record_is_confirmed_and_none_after_it_failed() {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    leg.bind_cut(&live(), &cut_attempt("op-1")).unwrap();
    let _ = leg.take_durable();
    assert_eq!(leg.programme_staged(), Err(Refusal::Forbidden));
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Err(Refusal::Forbidden)
    );
    let (dispatch, progress) = leg
        .recorded(
            &Begun::Cut {
                attempt: cut_attempt("op-1"),
                revision: 4,
            },
            false,
        )
        .unwrap();
    assert_eq!(dispatch, Dispatch::Nothing);
    assert_eq!(
        progress,
        Some(Progress::TelephoneAbandoned {
            call_id: "c1".into()
        })
    );
    assert_eq!(leg.programme_staged(), Err(Refusal::Forbidden));
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg.take_durable(), vec![], "waits for the teardown");
    leg.torn_down(true).unwrap();
    assert_eq!(
        leg.take_durable(),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Commit,
            problem: FinishProblem::NotPublished
        })]
    );
    // The confirmed path: the record returns the cut once.
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    leg.bind_cut(&live(), &cut_attempt("op-1")).unwrap();
    assert_eq!(
        leg.recorded(
            &Begun::Cut {
                attempt: cut_attempt("op-1"),
                revision: 4
            },
            true
        ),
        Ok((Dispatch::Cut, None))
    );
    assert_eq!(
        leg.recorded(
            &Begun::Cut {
                attempt: cut_attempt("op-1"),
                revision: 4
            },
            true
        ),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn stale_or_unbound_acknowledgements_cannot_dispatch_either_external_effect() {
    let mut dial = leg_until(Stage::Submission);
    dial.begin(&live(), &gate(), Stage::Submission).unwrap();
    let before = dial.clone();
    for written in [true, false] {
        let stale = Begun::Dial {
            revision: 3,
            call_id: "c1".into(),
        };
        assert_eq!(dial.recorded(&stale, written), Err(Refusal::Forbidden));
        assert_eq!(dial, before);
    }
    dial_recorded(&mut dial);
    let mut cut = leg_until(Stage::Commit);
    cut.begin(&live(), &gate(), Stage::Commit).unwrap();
    let current = Begun::Cut {
        attempt: cut_attempt("op-1"),
        revision: 4,
    };
    assert_eq!(cut.recorded(&current, true), Err(Refusal::Forbidden));
    cut.bind_cut(&live(), &cut_attempt("op-1")).unwrap();
    let before = cut.clone();
    for written in [true, false] {
        assert_eq!(
            cut.recorded(
                &Begun::Cut {
                    attempt: cut_attempt("op-1"),
                    revision: 5
                },
                written
            ),
            Err(Refusal::Forbidden)
        );
    }
    let premature = cut_result("op-1", CutOutcome::Unpublished);
    assert_eq!(cut.event(&live(), &premature), Ok(None));
    assert_eq!(cut, before);
    assert_eq!(cut.recorded(&current, true), Ok((Dispatch::Cut, None)));
}

#[test]
fn independent_control_rechecks_route_scope() {
    let mut current = route();
    current.credential_scopes.clear();
    assert_eq!(
        control_authority(&current, &scope(), &facts(), &context(), &resolved()),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn independent_control_rechecks_source_identity() {
    let mut f = facts();
    f.source.identity_id = "peer".into();
    assert_eq!(
        control(&f, &scope(), &context(), &resolved()),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn independent_control_rechecks_context_epoch() {
    let mut x = context();
    x.membership_epoch += 1;
    assert_eq!(
        control(&facts(), &scope(), &x, &resolved()),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn independent_allocated_rechecks_recorded_participant() {
    let mut saved = replacement(preparation(context()));
    saved.target_member.participant_id = "p-other".into();
    let x = ReplaceLive {
        telephone_replacement: Some(Arc::new(saved)),
        ..live()
    };
    assert_eq!(allocated(&x), Err(Refusal::Forbidden));
}

#[test]
fn independent_cut_cannot_be_bound_to_an_unrelated_live_original() {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    let mut swapped = live();
    swapped.original = "op-other".into();
    assert_eq!(
        leg.bind_cut(&swapped, &cut_attempt("op-other")),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn independent_published_callback_cannot_be_reversed_by_unpublished() {
    let mut leg = committing();
    leg.programme_staged().unwrap();
    assert_eq!(
        leg.event(&live(), &cut_result("op-1", CutOutcome::Published)),
        Ok(None)
    );
    let before = leg.clone();
    let _ = leg.event(&live(), &cut_result("op-1", CutOutcome::Unpublished));
    assert_eq!(leg, before);
}

#[test]
fn independent_submitted_is_not_cancelled_as_a_real_call_before_dispatch() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    assert!(!leg.invite_sent());
    assert!(!matches!(
        leg.cancel(),
        Ok(Progress::TelephoneAbandoned { .. })
    ));
}

#[test]
fn independent_foreign_movement_is_never_committed() {
    let mut leg = committing();
    leg.programme_staged().unwrap();
    let mut movement = published(CutRole::Observer);
    if let CutObservation::Published { movement: m, .. } = &mut movement {
        m.session_id = "foreign-session".into();
        m.generation = 99;
    }
    let outcome = leg.cut(movement);
    assert_ne!(outcome, Ok(Progress::RoutePublicationPrepared));
}
