//! A refused first use must be absent before a later command can reuse its name.
use super::*;

pub(super) async fn check_refusal(
    world: &World,
    case: &Case,
    seen: &Observation,
    findings: &mut Vec<Finding>,
) {
    if !matches!(&seen.outcome, Outcome::Refused { code } if code == "capacity-exceeded") {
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
