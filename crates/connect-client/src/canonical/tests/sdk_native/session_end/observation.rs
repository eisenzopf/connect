//! A receipt for an outstanding or unsuccessful Session End must remain
//! observable without conferring success or suppressing the original media.
use super::*;
use sdk::OperationState as State;

#[derive(Clone, Copy, Debug)]
pub(in crate::canonical) enum Step {
    Observe(State),
    Advance {
        from: State,
        to: State,
        allowed: bool,
    },
    Complete,
    ChangeFirstRecord,
    ChangeRecord,
    ChangeRevision,
    ChangeReason,
    ReusedRevision,
    OlderRevision,
    ReviveFailure,
    Invalid(&'static str),
}

fn first(step: Step) -> State {
    match step {
        Step::Observe(state) | Step::Advance { from: state, .. } => state,
        Step::ReviveFailure => State::Failed,
        _ => State::Accepted,
    }
}

async fn send(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    request: &Envelope,
    value: Value,
) {
    assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(request.scope(Scope::Session), Some("session_one"));
    assert!(request.scope(Scope::Connection).is_none());
    write(writer, signer, request, "operation.updated", value, true).await;
    write(writer, signer, request, "ack", json!({}), true).await;
}

pub(super) async fn emit(
    step: Step,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
    original: Envelope,
    mut completed: Value,
) {
    let state = first(step);
    let mut ack = json!({"operation_id":"end-original","command_type":"session.end","record_id":"record-original",
        "expected_revision":3,"revision":1,"state":state});
    if matches!(step, Step::OlderRevision) {
        ack["revision"] = json!(2);
    }
    if state == State::Failed {
        ack["problem"] = json!({"code":"interrupted"});
    }
    if let Step::Invalid(field) = step {
        match field {
            "operation_id" => ack[field] = json!("other"),
            "command_type" => ack[field] = json!("session.accept"),
            "expected_revision" => ack[field] = json!(2),
            "problem" => ack[field] = json!({"code":"conflict"}),
            missing => {
                ack.as_object_mut()
                    .unwrap()
                    .remove(missing.strip_prefix("missing-").unwrap())
                    .unwrap();
            }
        }
        send(writer, signer, &original, ack).await;
        return;
    }
    send(writer, signer, &original, ack.clone()).await;
    let query = read(reader).await;
    assert_eq!(query.kind(), "operation.get");
    assert_eq!(query.original()["payload"]["operation_id"], "end-original");
    if let Step::Advance { to, .. } = step {
        ack["revision"] = json!(2);
        ack["state"] = json!(to);
        if matches!(to, State::Completed) {
            ack["result"] = completed["result"].clone();
        }
        send(writer, signer, &query, ack).await;
        return;
    }
    if matches!(step, Step::ChangeFirstRecord) {
        ack["record_id"] = json!("record-other");
        send(writer, signer, &query, ack).await;
        return;
    }
    send(writer, signer, &query, ack.clone()).await;
    if matches!(step,Step::Observe(state) if !matches!(state,State::Failed|State::Cancelled)) {
        return;
    }
    let query = read(reader).await;
    assert_eq!(query.kind(), "operation.get");
    assert_eq!(query.original()["payload"]["operation_id"], "end-original");
    if matches!(step, Step::Observe(_)) {
        send(writer, signer, &query, ack).await;
        return;
    }
    completed["record_id"] = json!("record-original");
    completed["command_type"] = json!("session.end");
    completed["expected_revision"] = json!(3);
    match step {
        Step::ReusedRevision => completed["revision"] = json!(1),
        Step::OlderRevision => completed["revision"] = json!(1),
        Step::ChangeRecord => completed["record_id"] = json!("record-other"),
        Step::ChangeRevision => {
            completed["expected_revision"] = json!(5);
            completed["result"]["data"]["session"]["topology_revision"] = json!(6);
        }
        Step::ChangeReason => {
            completed["result"]["data"]["session"]["ended_reason"] = json!("changed")
        }
        _ => (),
    }
    send(writer, signer, &query, completed).await;
}

async fn exercise(step: Step) {
    let (c, s, host) = client(Case::SessionEnd(Mode::Observed(step))).await;
    let connection = end::ready(&s).await;
    let mut request = mutation();
    request.operation_id = "end-original".parse().unwrap();
    let response = s
        .end(
            200,
            "done".into(),
            sdk::TopologyRevision::try_from(3).unwrap(),
            request,
        )
        .await;
    assert!(connection.native_negotiation().unwrap().is_some());
    if let Step::Invalid(field) = step {
        assert!(
            matches!(response,Err(e) if e.kind==sdk::ErrorKind::Protocol),
            "{field}"
        );
    } else if let Step::Advance { to, allowed, .. } = step {
        let operation = response.unwrap();
        let observed = operation.clone().status(options()).await;
        if allowed {
            let observed = observed.unwrap();
            assert_eq!(observed.state, to);
            assert_eq!(observed.revision, 2);
            assert_eq!(observed.record_id.unwrap().as_str(), "record-original");
        } else {
            assert!(
                matches!(observed,Err(e) if e.kind==sdk::ErrorKind::Protocol),
                "{step:?}"
            );
        }
    } else if matches!(step, Step::ChangeFirstRecord) {
        let operation = response.unwrap();
        assert!(
            matches!(operation.status(options()).await,Err(e) if e.kind==sdk::ErrorKind::Protocol)
        );
    } else {
        let operation = response.unwrap_or_else(|e| panic!("{step:?}: {:?}", e.kind));
        let receipt = operation.status(options()).await.unwrap();
        let state = first(step);
        assert_eq!(receipt.key.command, "session.end");
        assert_eq!(receipt.key.operation_id.as_str(), "end-original");
        assert_eq!(
            receipt.record_id.as_ref().unwrap().as_str(),
            "record-original"
        );
        assert_eq!(
            receipt.revision,
            if matches!(step, Step::OlderRevision) {
                2
            } else {
                1
            }
        );
        assert_eq!(receipt.state, state);
        assert_eq!(
            receipt.problem,
            (state == State::Failed).then(|| json!({"code":"interrupted"}))
        );
        assert!(connection.native_negotiation().unwrap().is_some());
        match step {
            Step::Observe(State::Failed | State::Cancelled) => {
                let Err(e) = operation.wait(options()).await else {
                    panic!("unexpected completion")
                };
                assert_eq!(e.certainty, sdk::Certainty::Recorded);
                assert_eq!(e.observation.unwrap().state, state);
            }
            Step::Observe(_) => (),
            Step::Complete => {
                let end = operation.wait(options()).await.unwrap();
                assert_eq!(end.snapshot.state, State::Completed);
                assert_eq!(end.snapshot.record_id, receipt.record_id);
                assert_eq!(end.value.receipt_snapshot().unwrap().state, "ended");
            }
            _ => assert!(
                matches!(operation.clone().status(options()).await,Err(e) if e.kind==sdk::ErrorKind::Protocol),
                "{step:?}"
            ),
        }
    }
    assert_eq!(
        connection.native_negotiation().unwrap().is_none(),
        matches!(
            step,
            Step::Complete
                | Step::Advance {
                    to: State::Completed,
                    allowed: true,
                    ..
                }
        ),
        "{step:?}"
    );
    close(c, host).await;
}

#[tokio::test]
async fn each_incomplete_end_ack_preserves_the_original_status_and_live_route() {
    for state in [
        State::Accepted,
        State::Preparing,
        State::Ready,
        State::Committing,
        State::Interrupted,
        State::Unknown,
    ] {
        exercise(Step::Observe(state)).await;
    }
}

#[tokio::test]
async fn failed_or_cancelled_end_waits_report_the_exact_recorded_outcome() {
    exercise(Step::Observe(State::Failed)).await;
    exercise(Step::Observe(State::Cancelled)).await;
}

#[tokio::test]
async fn only_a_matching_later_completion_retires_an_accepted_end() {
    exercise(Step::Complete).await;
}

#[tokio::test]
async fn conflicting_later_completion_preserves_media() {
    for step in [
        Step::ChangeFirstRecord,
        Step::ChangeRecord,
        Step::ChangeRevision,
        Step::ChangeReason,
        Step::ReusedRevision,
        Step::OlderRevision,
        Step::ReviveFailure,
    ] {
        exercise(step).await;
    }
}

#[tokio::test]
async fn incomplete_receipts_require_exact_correlation_and_cannot_claim_an_outcome() {
    for field in [
        "operation_id",
        "command_type",
        "expected_revision",
        "problem",
        "missing-record_id",
        "missing-command_type",
        "missing-expected_revision",
    ] {
        exercise(Step::Invalid(field)).await;
    }
}

#[test]
fn wire_rejects_subscription_or_success_in_an_accepted_end() {
    let mut frame = envelope(
        "operation.updated",
        json!({"operation_id":"end-original","command_type":"session.end","record_id":"record-original",
        "expected_revision":3,"revision":1,"state":"accepted"}),
    );
    frame["cid"] = json!("conv_one");
    frame["sid"] = json!("session_one");
    frame["operation_id"] = json!("end-original");
    frame["in_reply_to"] = json!("request");
    assert!(Envelope::from_value(frame.clone()).is_ok());
    for (field, value) in [
        ("subscription_record_id", json!("other")),
        ("result", json!({"kind":"session_control"})),
    ] {
        let mut bad = frame.clone();
        bad["payload"][field] = value;
        assert!(Envelope::from_value(bad).is_err(), "{field}");
    }
}

#[tokio::test]
async fn later_observations_cannot_restart_an_unknown_end() {
    for to in [
        State::Preparing,
        State::Ready,
        State::Committing,
        State::Interrupted,
    ] {
        exercise(Step::Advance {
            from: State::Unknown,
            to,
            allowed: false,
        })
        .await;
    }
}
#[tokio::test]
async fn accepted_is_never_a_return_state_for_an_end() {
    exercise(Step::Advance {
        from: State::Committing,
        to: State::Accepted,
        allowed: false,
    })
    .await;
}
#[tokio::test]
async fn an_interrupted_end_can_resume_and_an_unknown_end_can_resolve() {
    for (from, to) in [
        (State::Interrupted, State::Preparing),
        (State::Unknown, State::Completed),
        (State::Unknown, State::Cancelled),
    ] {
        exercise(Step::Advance {
            from,
            to,
            allowed: true,
        })
        .await;
    }
}
