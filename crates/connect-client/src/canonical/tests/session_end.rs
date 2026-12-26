//! Direct signed and HTTP Session commands must distinguish a correlated
//! operation receipt from proof of a completed topology change.
use super::*;
use connect_protocol::{
    session_control::{Action, Request},
    Outcome,
};
use payloads::OperationState as State;
use sdk_movements::write;

mod http;

#[derive(Clone, Copy, Debug)]
pub(in crate::canonical) enum Case {
    Completed,
    /// The Session's revision after the end, where the end named 3.
    At(u64),
    Observed(State),
    Missing(&'static str),
    Command,
    Revision,
    Foreign,
    Active,
    Reason,
    Subscription,
    EarlyResult,
    FailedResult,
    DeniedAfterObservation,
    Problem,
    Duplicate,
    MissingAck,
    Denied,
}

fn command() -> Request {
    Request {
        operation_id: "end-original".into(),
        conversation_id: "conv_one".into(),
        session_id: "session_one".into(),
        by_participant: None,
        expected_revision: Some(3),
        action: Action::End {
            reason_code: 200,
            reason: "done".into(),
        },
    }
}

fn sent(frame: &Envelope) {
    assert_eq!(frame.kind(), "session.end");
    assert_eq!(frame.scope(Scope::Operation), Some("end-original"));
    assert_eq!(frame.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(frame.scope(Scope::Session), Some("session_one"));
    assert!(frame.scope(Scope::Connection).is_none());
    assert_eq!(frame.expected_revision(), Some(3));
    assert_eq!(frame.original()["payload"]["reason"], "done");
    assert_eq!(frame.original()["payload"]["reason_code"], 200);
}

fn update(case: Case) -> Value {
    let mut value = json!({
        "operation_id":"end-original", "command_type":"session.end","revision":2,
        "record_id":"record-original", "expected_revision":3, "state":"completed",
        "result":{"kind":"session_control","data":{
            "operation_id":"end-original","action":"session.end",
            "session":{"id":"session_one","conversation_id":"conv_one",
                "state":"ended","media":["audio"],"intent":"test",
                "capabilities_offer":null,"codec_preferences":[],"is_main":false,
                "revision":15,"topology_revision":4,"created_at":1,"updated_at":3,
                "ended_reason":"done"}
        }}
    });
    match case {
        Case::Observed(state) => {
            value["state"] = json!(state);
            value.as_object_mut().unwrap().remove("result");
            if matches!(state, State::Unknown | State::Failed) {
                value["problem"] = json!({"code":"private-problem"});
            }
        }
        Case::Missing(field) => {
            value.as_object_mut().unwrap().remove(field).unwrap();
        }
        Case::At(revision) => {
            value["result"]["data"]["session"]["topology_revision"] = json!(revision);
        }
        Case::Command => value["command_type"] = json!("session.accept"),
        Case::Revision => value["expected_revision"] = json!(2),
        Case::Foreign => value["result"]["data"]["session"]["id"] = json!("sibling"),
        Case::Active => value["result"]["data"]["session"]["state"] = json!("active"),
        Case::Reason => value["result"]["data"]["session"]["ended_reason"] = json!("other"),
        Case::Subscription => value["subscription_record_id"] = json!("selector"),
        Case::EarlyResult => value["state"] = json!("unknown"),
        Case::FailedResult => value["state"] = json!("failed"),
        Case::DeniedAfterObservation => return update(Case::Observed(State::Failed)),
        Case::Problem => value["problem"] = json!({"code":"conflict"}),
        Case::Completed | Case::Duplicate | Case::MissingAck | Case::Denied => {}
    }
    value
}

pub(super) async fn emit(
    case: Case,
    request: &Envelope,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
) {
    sent(request);
    if matches!(
        case,
        Case::EarlyResult | Case::FailedResult | Case::Subscription
    ) {
        // These contradictions are rejected at the wire parser itself.
        // Send a complete signed batch and exercise the client parser.
        // The ordinary fixture emitter rejects these before writing.
        let mut bytes = Vec::new();
        for (kind, payload) in [("operation.updated", update(case)), ("ack", json!({}))] {
            let mut frame = envelope(kind, payload);
            for field in ["cid", "sid", "operation_id"] {
                frame[field] = request.original()[field].clone();
            }
            frame["in_reply_to"] = json!(request.id());
            let signed = signer.sign(&frame).unwrap();
            let raw = serde_json::to_vec(&signed).unwrap();
            assert_eq!(Envelope::parse(&raw).is_ok(), kind == "ack");
            bytes.extend_from_slice(&(raw.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&raw);
        }
        writer.write_all(&bytes).await.unwrap();
        return;
    }
    if matches!(case, Case::Denied | Case::DeniedAfterObservation) {
        if matches!(case, Case::DeniedAfterObservation) {
            write(writer, signer, request, "operation.updated", update(case)).await;
        }
        write(
            writer,
            signer,
            request,
            "error",
            json!({"code":403,"category":"application","reason":"forbidden"}),
        )
        .await;
        return;
    }
    write(writer, signer, request, "operation.updated", update(case)).await;
    if matches!(case, Case::Duplicate) {
        write(writer, signer, request, "operation.updated", update(case)).await;
    }
    if matches!(case, Case::MissingAck) {
        writer.finish().unwrap();
    } else {
        write(writer, signer, request, "ack", json!({})).await;
    }
}

async fn signed(case: Case) -> Result<Outcome> {
    let (mut client, peer, _) = controlled(Fault::SessionEnd(case)).await;
    let result = client.session_command(command()).await;
    client.close();
    tokio::time::timeout(Duration::from_secs(3), peer)
        .await
        .unwrap()
        .unwrap();
    result
}

fn completed(result: Result<Outcome>) {
    let Outcome::SessionControl(control) = result.unwrap() else {
        panic!("missing Session completion")
    };
    assert_eq!(control.session.state, "ended");
    assert_eq!(control.session.topology_revision, 4);
    assert_eq!(control.session.ended_reason.as_deref(), Some("done"));
}

fn observed(result: Result<Outcome>, state: State) {
    let error = result.unwrap_err();
    assert!(error.to_string().contains(&format!("{state:?}")), "{error}");
    let ClientError::SessionEnd(observation) = &error else {
        panic!("missing Session end receipt")
    };
    assert_eq!(
        serde_json::to_value(observation).unwrap(),
        update(Case::Observed(state))
    );
    for field in ["private-problem", "record-original", "end-original"] {
        assert!(!format!("{error:?} {error}").contains(field));
    }
}

#[tokio::test]
async fn signed_session_end_preserves_each_noncompleted_state() {
    for state in [
        State::Accepted,
        State::Preparing,
        State::Ready,
        State::Committing,
        State::Interrupted,
        State::Unknown,
        State::Failed,
        State::Cancelled,
    ] {
        observed(signed(Case::Observed(state)).await, state);
    }
}

#[tokio::test]
async fn signed_session_end_may_follow_the_record_of_one_handoff() {
    for (revision, may) in [(3, false), (4, true), (5, true), (6, false)] {
        let result = signed(Case::At(revision)).await;
        if may {
            let Outcome::SessionControl(control) = result.unwrap() else {
                panic!("missing Session completion")
            };
            assert_eq!(control.session.topology_revision, revision);
        } else {
            assert!(matches!(result, Err(ClientError::Protocol)), "{revision}");
        }
    }
}

#[tokio::test]
async fn signed_session_end_retains_authority_refusal_and_requires_ack() {
    completed(signed(Case::Completed).await);
    for case in [Case::Denied, Case::DeniedAfterObservation] {
        assert!(
            matches!(signed(case).await, Err(ClientError::Application(e)) if e.code == "forbidden")
        );
    }
    assert!(matches!(
        signed(Case::MissingAck).await,
        Err(ClientError::Protocol | ClientError::Transport)
    ));
}

#[tokio::test]
async fn signed_session_end_refuses_unsupported_completions() {
    let mut accepted = Vec::new();
    for case in [
        Case::Missing("record_id"),
        Case::Missing("command_type"),
        Case::Missing("expected_revision"),
        Case::Command,
        Case::Revision,
        Case::Foreign,
        Case::Active,
        Case::Reason,
        Case::Subscription,
        Case::EarlyResult,
        Case::FailedResult,
        Case::Problem,
        Case::Duplicate,
    ] {
        match signed(case).await {
            Err(ClientError::Protocol) => {}
            Ok(_) => accepted.push(case),
            Err(error) => panic!("{case:?} yielded {error:?}"),
        }
    }
    assert!(accepted.is_empty(), "unsupported completions {accepted:?}");
}

#[tokio::test]
async fn direct_end_requires_an_original_topology_revision_before_sending() {
    let (mut client, peer, _) = controlled(Fault::SessionEnd(Case::Completed)).await;
    for revision in [None, Some(9_007_199_254_740_991)] {
        let mut request = command();
        request.expected_revision = revision;
        assert!(matches!(
            client.session_command(request).await,
            Err(ClientError::Application(e)) if e.code == "invalid-request"
        ));
    }
    completed(client.session_command(command()).await);
    client.close();
    tokio::time::timeout(Duration::from_secs(3), peer)
        .await
        .unwrap()
        .unwrap();
}
