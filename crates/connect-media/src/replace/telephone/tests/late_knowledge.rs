//! A step of the phone's line was recorded as uncertain. Whatever is learned
//! about that step afterwards changes nothing: it is not applied late, the
//! next step does not begin, and the cut is never reached.
use super::*;

/// Report a good result for `stage`, as its worker would have in time.
fn good_result(leg: &mut Leg, stage: Stage) -> Result<Progress, Refusal> {
    match stage {
        Stage::Resources => leg.resources(&acceptance(), &resources_ok()),
        Stage::Phase(step) => leg.phase(step, true),
        _ => unreachable!("only the steps after the dial"),
    }
}

#[test]
fn a_good_result_after_a_step_was_recorded_uncertain_changes_nothing() {
    let steps = [
        Stage::Resources,
        Stage::Phase(Step::Attach),
        Stage::Phase(Step::Activate),
        Stage::Phase(Step::Readiness),
    ];
    for (position, stage) in steps.into_iter().enumerate() {
        for failed_as_refusal in [false, true] {
            let mut leg = leg_until(stage);
            leg.begin(&live(), &gate(), stage).unwrap();
            if failed_as_refusal && matches!(stage, Stage::Phase(_)) {
                // The step itself reported that it did not apply.
                let Stage::Phase(step) = stage else {
                    unreachable!()
                };
                assert_eq!(leg.phase(step, false), Err(Refusal::ReconciliationRequired));
            } else {
                leg.uncertain(stage).unwrap();
            }
            assert_eq!(leg.status(stage), Some(Status::Uncertain), "{stage:?}");
            let before = leg.clone();

            assert_eq!(
                good_result(&mut leg, stage),
                Err(Refusal::Forbidden),
                "{stage:?}: applied late"
            );
            assert_eq!(leg, before, "{stage:?}: the late result left a trace");
            assert_eq!(
                leg.begin(&live(), &gate(), stage),
                Err(Refusal::Forbidden),
                "{stage:?}: run a second time"
            );
            for later in steps.into_iter().skip(position + 1) {
                assert_eq!(
                    leg.begin(&live(), &gate(), later),
                    Err(Refusal::Forbidden),
                    "{stage:?}: {later:?} began after it"
                );
            }
            assert_eq!(
                leg.begin(&live(), &gate(), Stage::Commit),
                Err(Refusal::Forbidden),
                "{stage:?}: the cut began after it"
            );
            assert_eq!(leg, before, "{stage:?}");
            assert!(!leg.finished(), "{stage:?}: finished before the teardown");
            // The dialled call is torn down; the move then ends as failed,
            // never as completed.
            leg.abandon().unwrap();
            leg.torn_down(true).unwrap();
            assert_eq!(
                finish_of(&mut leg),
                vec![Durable::Finish(Finish::Failed {
                    stage,
                    problem: FinishProblem::Uncertain
                })],
                "{stage:?}"
            );
            assert_eq!(
                good_result(&mut leg, stage),
                Err(Refusal::Forbidden),
                "{stage:?}: applied after the end"
            );
        }
    }
}
