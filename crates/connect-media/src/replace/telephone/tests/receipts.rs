use super::*;

#[test]
fn a_receipt_or_observation_for_another_cut_cannot_release_or_finish_this_attempt() {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    let mut invalidated = live();
    invalidated.leases.clear();
    let attempt = cut_attempt("op-1");
    assert_eq!(
        leg.bind_cut(&invalidated, &attempt),
        Err(Refusal::Forbidden)
    );
    assert!(leg
        .take_durable()
        .iter()
        .all(|d| !matches!(d, Durable::BeginCut { .. })));
    leg.bind_cut(&live(), &attempt).unwrap();
    let before = leg.clone();
    let mut stale = attempt.clone();
    stale.sequence += 1;
    for recorded in [true, false] {
        assert_eq!(
            leg.recorded(
                &Begun::Cut {
                    attempt: stale.clone(),
                    revision: 4
                },
                recorded
            ),
            Err(Refusal::Forbidden)
        );
        assert_eq!(leg, before);
    }
    acknowledge_cut(&mut leg);
    leg.programme_staged().unwrap();
    let before = leg.clone();
    let mut foreign = published(CutRole::Observer);
    if let CutObservation::Published { attempt, .. } = &mut foreign {
        *attempt = stale.clone();
    }
    for reply in [foreign, CutObservation::Unknown { attempt: stale }] {
        assert_eq!(leg.cut(reply), Err(Refusal::Forbidden));
        assert_eq!(leg, before);
    }
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Ok(Progress::RoutePublicationPrepared)
    );
    assert_eq!(
        leg.connection_absent(("other", 2), ("other", 2), false),
        Err(Refusal::ReconciliationRequired)
    );
    assert!(leg
        .connection_absent(("phone", 2), ("phone", 2), false)
        .is_ok());
}

#[test]
fn a_foreign_movement_on_the_right_token_cannot_publish_a_route() {
    let changes: &[fn(&mut Movement)] = &[
        |m| m.operation_id.push('x'),
        |m| m.session_id.push('x'),
        |m| m.participant_id.push('x'),
        |m| m.membership_epoch += 1,
        |m| m.source.push('x'),
        |m| m.retained.push('x'),
        |m| m.candidate.push('x'),
        |m| m.endpoint_id.push('x'),
        |m| m.device_id.push('x'),
        |m| m.generation += 1,
    ];
    for change in changes {
        let mut leg = committing();
        leg.programme_staged().unwrap();
        let mut observed = published(CutRole::Observer);
        if let CutObservation::Published { movement, .. } = &mut observed {
            change(movement);
        }
        assert_eq!(
            leg.cut(observed),
            Ok(Progress::TelephoneUncertain {
                stage: Stage::Commit
            })
        );
        assert_eq!(finish_of(&mut leg), vec![Durable::Finish(Finish::Unknown)]);
    }
}

#[test]
fn every_ending_while_the_dial_is_unacknowledged_sends_nothing() {
    for (name, end, finish) in endings() {
        for recorded in [true, false] {
            let mut leg = leg_until(Stage::Submission);
            leg.begin(&live(), &gate(), Stage::Submission).unwrap();
            let _ = leg.take_durable();
            assert_eq!(end(&mut leg), Ok(Progress::Ended), "{name}");
            assert_eq!(leg.abandon(), Err(Refusal::Forbidden), "{name}");
            assert_eq!(
                leg.recorded(
                    &Begun::Dial {
                        revision: 4,
                        call_id: "c1".into()
                    },
                    recorded
                )
                .unwrap()
                .0,
                Dispatch::Nothing
            );
            assert_eq!(leg.take_durable(), vec![Durable::Finish(finish.clone())]);
            assert!(!leg.invite_sent());
        }
    }
}

#[test]
fn control_rechecks_exact_credential_recipients_and_expiry() {
    let changes: &[fn(&mut LiveRoute)] = &[
        |r| r.identity_id.push('x'),
        |r| r.credential_id.push('x'),
        |r| r.expires_at = NOW,
        |r| {
            r.recipients.remove("alice");
        },
        |r| {
            r.recipients.remove("bob");
        },
    ];
    for change in changes {
        let mut current = route();
        change(&mut current);
        assert_eq!(
            control_authority(&current, &scope(), &facts(), &context(), &resolved()),
            Err(Refusal::Forbidden)
        );
    }
}

fn changed_target(candidate: &str, generation: u64) -> ReplaceLive {
    let mut facts = live();
    let saved = Arc::make_mut(facts.telephone_replacement.as_mut().unwrap());
    saved.candidate = Some(candidate.into());
    saved.generation = Some(generation);
    facts
}

#[test]
fn independent_commit_ignores_another_candidates_loss_even_with_the_same_call_id() {
    let mut leg = committing();
    let before = leg.clone();
    assert_eq!(
        leg.event(&changed_target("other", 2), &lost("op-1", "other")),
        Ok(None)
    );
    assert_eq!(leg, before);
}

#[test]
fn independent_commit_ignores_another_generations_loss_even_with_the_same_call_id() {
    let mut leg = committing();
    let before = leg.clone();
    assert_eq!(
        leg.event(&changed_target("phone", 3), &lost("op-1", "phone")),
        Ok(None)
    );
    assert_eq!(leg, before);
}

#[test]
fn independent_cut_cannot_bind_after_candidate_changed() {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    let before = leg.clone();
    assert_eq!(
        leg.bind_cut(&changed_target("other", 2), &cut_attempt("op-1")),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg, before);
}

#[test]
fn independent_cut_cannot_bind_after_candidate_generation_changed() {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    let before = leg.clone();
    assert_eq!(
        leg.bind_cut(&changed_target("phone", 3), &cut_attempt("op-1")),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg, before);
}
