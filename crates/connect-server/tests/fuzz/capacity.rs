//! A refused first use must be absent before a later command can reuse its name.
use super::*;

// This extra observation is for a sequential signed offer. Compound
// invitations and concurrent commands do not have that single-name boundary.
fn sequential_offer(case: &Case, at: usize) -> bool {
    case.steps[at].kind == CONNECT
        && !case.steps[at].with_next
        && (at == 0 || (!case.steps[at - 1].with_next && case.steps[at - 1].kind != KILL))
}

pub(super) async fn check_refusal(
    world: &World,
    case: &Case,
    seen: &Observation,
    findings: &mut Vec<Finding>,
) {
    if !matches!(&seen.outcome, Outcome::Refused { code } if code == "capacity-exceeded") {
        return;
    }
    if !sequential_offer(case, seen.step) {
        return;
    }
    let step = &case.steps[seen.step];
    let Some(operation) = step.operation.as_deref() else {
        return;
    };
    if case.steps[..seen.step]
        .iter()
        .any(|s| s.actor == step.actor && s.operation == step.operation)
    {
        return;
    }
    let read = async {
        let member = &world.members[step.actor];
        let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
        client
            .operation_get(
                operation,
                CommandScope {
                    conversation_id: Some(world.cid.clone()),
                    ..Default::default()
                },
            )
            .await
    };
    let result = tokio::time::timeout(STEP_DEADLINE, read).await;
    if !matches!(&result, Ok(Err(ClientError::Application(error))) if error.code == "forbidden") {
        findings.push(Finding {
            check: "C11".into(),
            step: seen.step,
            what: format!(
                "no confirmed negative operation.get immediately after refusal of {operation}"
            ),
        });
    } else if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
        eprintln!(
            "fuzz capacity refusal step {} {operation}: no visible receipt",
            seen.step
        );
    }
}

/// At settlement, only the exact record returned to a later submission by
/// this actor can explain a visible receipt under a previously refused name.
pub(super) fn later_receipt(
    case: &Case,
    run: &[Observation],
    at: usize,
    operation: &str,
    record: Option<&str>,
) -> bool {
    let Some(record) = record.filter(|id| !id.is_empty()) else {
        return false;
    };
    if !sequential_offer(case, at) {
        return false;
    }
    let first = &case.steps[at];
    run.iter().filter(|seen| seen.step > at).any(|seen| {
        let later = &case.steps[seen.step];
        later.actor == first.actor
            && later.operation.as_deref() == Some(operation)
            && later.kind != "operation.get"
            && matches!(&seen.outcome, Outcome::Reply { record: Some(id), .. } if id == record)
    })
}

#[test]
fn refused_name_requires_an_exact_later_submission_to_explain_a_receipt() {
    let mut case =
        Case::from_json(include_str!("regressions/reuse-after-refused-offer.json")).unwrap();
    let run = [Observation {
        step: 2,
        outcome: Outcome::Reply {
            state: "completed".into(),
            record: Some("leave".into()),
            problem: None,
        },
        pre: None,
        alive: true,
        settled: None,
        in_scope: true,
        after_restart: false,
    }];
    assert!(later_receipt(&case, &run, 1, "op-2", Some("leave")));
    assert!(!later_receipt(&case, &run, 1, "op-2", Some("offer")));
    assert!(!later_receipt(&case, &run, 1, "op-2", None));
    assert!(!later_receipt(&case, &run, 1, "other", Some("leave")));
    assert!(!later_receipt(&case, &run, 2, "op-2", Some("leave")));
    case.steps[2].actor = 0;
    assert!(!later_receipt(&case, &run, 1, "op-2", Some("leave")));
    case.steps[2].actor = 1;
    case.steps[2].kind = "operation.get".into();
    assert!(!later_receipt(&case, &run, 1, "op-2", Some("leave")));
}

pub(super) fn valid_offer_case(case: &Case, reuse: bool) -> bool {
    if case.steps.len() != if reuse { 3 } else { 2 } || !sequential_offer(case, 1) {
        return false;
    }
    let offer = &case.steps[1];
    if offer.operation.as_deref().is_none_or(str::is_empty)
        || case.steps[0].kind != FILL
        || case.steps[0].operation.is_some()
    {
        return false;
    }
    if !reuse {
        return true;
    }
    let leave = &case.steps[2];
    leave.actor == offer.actor
        && leave.operation == offer.operation
        && leave.kind == "session.update"
        && leave.payload["kind"] == "participant-leave"
        && leave.payload["details"]["participant_id"] == format!("$p{}", offer.actor)
}

#[test]
fn require_the_same_actor_and_name_for_the_sequential_leave() {
    let case = Case::from_json(include_str!("regressions/reuse-after-refused-offer.json")).unwrap();
    assert!(valid_offer_case(&case, true));
    assert!(!valid_offer_case(&case, false));
    let mut changed = case.clone();
    changed.steps.pop();
    assert!(!valid_offer_case(&changed, true));
    let mut changed = case.clone();
    changed.steps[1].with_next = true;
    assert!(!valid_offer_case(&changed, true));
    let mut changed = case.clone();
    changed.steps[2].actor = 0;
    assert!(!valid_offer_case(&changed, true));
    let mut changed = case.clone();
    changed.steps[2].operation = Some("new".into());
    assert!(!valid_offer_case(&changed, true));
    let mut changed = case;
    changed.steps[2].payload["kind"] = json!("other");
    assert!(!valid_offer_case(&changed, true));
}

#[test]
fn a_fill_cannot_consume_the_first_use_of_the_offer_name() {
    let mut case = Case::from_json(include_str!("regressions/offer-at-full-journal.json")).unwrap();
    assert!(valid_offer_case(&case, false));
    case.steps[0].operation = case.steps[1].operation.clone();
    assert!(!valid_offer_case(&case, false));
}
