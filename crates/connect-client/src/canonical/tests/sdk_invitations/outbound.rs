//! SDK-007 uses one signed command for creation and additional invitations.
use super::*;
use sdk::{Certainty, MutationOptions, NonEmpty, SessionMedium, TopologyRevision};

fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}

fn offer() -> Value {
    json!({"audio":["g.711-mu"]})
}

async fn reply(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    request: Envelope,
    id: &str,
    expected: Option<u64>,
    topology: u64,
) -> Value {
    let solo = id == "create-solo";
    let addressed = id == "create-addressed";
    let sid = if addressed {
        "session_two"
    } else {
        "session_one"
    };
    let targets = if solo {
        json!([])
    } else {
        json!(["part_target"])
    };
    assert_eq!(request.kind(), "session.invite");
    assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(request.scope(Scope::Session), Some(sid));
    assert_eq!(request.scope(Scope::Operation), Some(id));
    assert!(request.scope(Scope::Connection).is_none());
    assert!(request.original().get("in_reply_to").is_none());
    assert_eq!(
        request.original().get("expected_revision"),
        expected.map(Value::from).as_ref()
    );
    assert_eq!(
        request.original()["payload"],
        json!({"to":targets,"medium":"voice","intent":"conference","capabilities_offer":offer()})
    );
    let state = if addressed { "invited" } else { "accepted" };
    let update = json!({
        "operation_id":id,"record_id":format!("record-{id}"),"state":"completed","revision":1,
        "command_type":"session.invite","expected_revision": (if id=="wrong-echo" {Some(0)} else {expected}),
        "result":{"kind":"session_control","data":{
            "operation_id":id,"action":"session.invite",
            "session":{"id":sid,"conversation_id":"conv_one","state":state,
                "media":["audio"],"intent":"conference","capabilities_offer":offer(),
                "codec_preferences":[],"is_main":!addressed,"revision":topology,
                "topology_revision":topology,"created_at":1,"updated_at":3,
                "ended_reason":null}
        }}
    });
    respond(writer, signer, &request, &update).await;
    update
}

async fn respond(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    request: &Envelope,
    update: &Value,
) {
    for (kind, payload) in [("operation.updated", update.clone()), ("ack", json!({}))] {
        let mut frame = envelope(kind, payload);
        frame["cid"] = json!("conv_one");
        frame["sid"] = json!(request.scope(Scope::Session).unwrap());
        if let Some(id) = request.scope(Scope::Operation) {
            frame["operation_id"] = json!(id);
        }
        frame["in_reply_to"] = json!(request.id());
        raw(writer, signer, frame).await;
    }
}

const BAD_STATUS_FIELDS: [(&str, Option<&str>); 4] = [
    ("record_id", Some("another-record")),
    ("command_type", Some("session.accept")),
    ("record_id", None),
    ("command_type", None),
];

pub(super) async fn emit(
    case: Case,
    first: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
) {
    if matches!(case, Case::AnsweredFirst) {
        // A person can answer before the caller's own receipt is written.
        let mut early = super::answer("session.accept", first.id());
        early["operation_id"] = json!("add-participant");
        raw(writer, signer, early).await;
        reply(writer, signer, first, "add-participant", Some(0), 1).await;
        return;
    }
    if matches!(case, Case::StaleReceipt) {
        // Duplicate targets must have failed locally. This is the first submission.
        reply(writer, signer, first, "add-stale", Some(7), 7).await;
        return;
    }
    if matches!(case, Case::WrongInvitationEcho) {
        reply(writer, signer, first, "wrong-echo", Some(7), 8).await;
        return;
    }
    if let Case::InvitationStatus { additional } = case {
        let (id, expected, topology) = if additional {
            ("add-participant", Some(0), 1)
        } else {
            ("create-solo", None, 0)
        };
        let admitted = reply(writer, signer, first, id, expected, topology).await;
        let unknown = json!({"operation_id":id,"state":"unknown","revision":1});
        let broken = BAD_STATUS_FIELDS.map(|(field, replacement)| {
            let mut update = admitted.clone();
            if let Some(value) = replacement {
                update[field] = json!(value);
            } else {
                update.as_object_mut().unwrap().remove(field);
            }
            update
        });
        for update in broken.into_iter().chain([
            unknown.clone(),
            admitted.clone(),
            unknown,
            json!({"operation_id":id, "state":"unknown", "revision":1,
                    "command_type":"session.invite", "record_id":admitted["record_id"]}),
            admitted,
        ]) {
            let query = read(reader).await.unwrap();
            assert_eq!(query.kind(), "operation.get");
            assert_eq!(query.scope(Scope::Conversation), Some("conv_one"));
            assert_eq!(query.scope(Scope::Session), Some("session_one"));
            assert!(query.scope(Scope::Operation).is_none());
            assert_eq!(query.original()["payload"]["operation_id"], id);
            respond(writer, signer, &query, &update).await;
        }
        return;
    }
    reply(writer, signer, first, "create-solo", None, 0).await;
    let add = read(reader).await.unwrap();
    reply(writer, signer, add, "add-participant", Some(0), 1).await;
    let addressed = read(reader).await.unwrap();
    reply(writer, signer, addressed, "create-addressed", None, 0).await;
}

#[tokio::test]
async fn direct_invitation_status_pins_the_signed_record_without_changing_portable_references() {
    for additional in [false, true] {
        let (client, host, _) = setup(Case::InvitationStatus { additional }).await;
        let room = client.conversation_by_id("conv_one".parse().unwrap());
        let session = room.session_by_id("session_one".parse().unwrap());
        let op = if additional {
            session
                .invite_participants(
                    NonEmpty {
                        first: "part_target".parse().unwrap(),
                        rest: vec![],
                    },
                    SessionMedium::Voice,
                    "conference".into(),
                    offer(),
                    TopologyRevision::try_from(0).unwrap(),
                    mutation("add-participant"),
                )
                .await
        } else {
            room.invite(
                session.id().clone(),
                vec![],
                SessionMedium::Voice,
                "conference".into(),
                offer(),
                mutation("create-solo"),
            )
            .await
        }
        .unwrap();
        let reference = op.reference();
        let saved = op.reference_json();
        // Crossed and missing fields, then an unidentified unknown. Even
        // the first read on a clone must respect the signed admission.
        for _ in 0..=BAD_STATUS_FIELDS.len() {
            let err = op.clone().status(options()).await.err().unwrap();
            assert_eq!(err.kind, ErrorKind::Protocol);
            assert_eq!(err.certainty, Certainty::ReadOnly);
            assert_eq!(err.operation.as_ref(), Some(reference.key()));
            assert!(err.observation.is_none());
        }
        let status = op.status(options()).await.unwrap();
        assert_eq!(status.state, sdk::OperationState::Completed);
        assert_eq!(
            status.record_id.unwrap().as_str(),
            format!("record-{}", reference.key().operation_id.as_str())
        );
        assert_eq!(op.reference_json(), saved);
        let restored = client
            .restore(saved, client.operation_kinds().session_invite)
            .unwrap();
        let error = restored.status(options()).await.err().unwrap();
        assert_eq!(error.kind, ErrorKind::Protocol);
        assert_eq!(error.certainty, Certainty::ReadOnly);
        assert!(error.observation.is_none());
        let status = restored.status(options()).await.unwrap();
        assert_eq!(status.state, sdk::OperationState::Unknown);
        assert_eq!(
            status.record_id,
            restored.status(options()).await.unwrap().record_id
        );
        assert!(status.record_id.is_some());
        close(client, host).await;
    }
}

#[tokio::test]
async fn solo_addressed_and_additional_invitations_share_one_scoped_descriptor() {
    let (client, host, _) = setup(Case::Outbound).await;
    let room = client.conversation_by_id("conv_one".parse().unwrap());
    let session = room.session_by_id("session_one".parse().unwrap());
    let solo = room
        .invite(
            session.id().clone(),
            vec![],
            SessionMedium::Voice,
            "conference".into(),
            offer(),
            mutation("create-solo"),
        )
        .await
        .unwrap();
    let additional = session
        .invite_participants(
            NonEmpty {
                first: "part_target".parse().unwrap(),
                rest: vec![],
            },
            SessionMedium::Voice,
            "conference".into(),
            offer(),
            TopologyRevision::try_from(0).unwrap(),
            mutation("add-participant"),
        )
        .await
        .unwrap();
    let addressed = room
        .invite(
            "session_two".parse().unwrap(),
            vec!["part_target".parse().unwrap()],
            SessionMedium::Voice,
            "conference".into(),
            offer(),
            mutation("create-addressed"),
        )
        .await
        .unwrap();
    for (op, id, sid) in [
        (solo, "create-solo", "session_one"),
        (additional, "add-participant", "session_one"),
        (addressed, "create-addressed", "session_two"),
    ] {
        let saved = op.reference_json();
        assert_eq!(
            saved,
            json!({"schema":"connect-operation-reference/1","operation_id":id,
                "command":"session.invite","scope":{"conversation_id":"conv_one","session_id":sid}})
        );
        let restored = client
            .restore(saved.clone(), client.operation_kinds().session_invite)
            .unwrap();
        assert_eq!(restored.reference_json(), saved);
        assert!(client
            .restore(saved, client.operation_kinds().session_accept)
            .is_err());
    }
    close(client, host).await;
}

#[tokio::test]
async fn an_answer_before_the_invitations_own_reply_does_not_disturb_it() {
    let (client, host, _) = setup(Case::AnsweredFirst).await;
    let operation = client
        .conversation_by_id("conv_one".parse().unwrap())
        .session_by_id("session_one".parse().unwrap())
        .invite_participants(
            NonEmpty {
                first: "part_target".parse().unwrap(),
                rest: vec![],
            },
            SessionMedium::Voice,
            "conference".into(),
            offer(),
            TopologyRevision::try_from(0).unwrap(),
            mutation("add-participant"),
        )
        .await
        .unwrap();
    assert_eq!(
        operation.reference().key().operation_id.as_str(),
        "add-participant"
    );
    close(client, host).await;
}

#[tokio::test]
async fn additional_invitation_refuses_duplicate_targets_and_nonadvancing_receipt() {
    let (client, host, _) = setup(Case::StaleReceipt).await;
    let session = client
        .conversation_by_id("conv_one".parse().unwrap())
        .session_by_id("session_one".parse().unwrap());
    for (id, rest, kind, certainty) in [
        (
            "duplicate",
            vec!["part_target".parse().unwrap()],
            ErrorKind::Validation,
            Certainty::NotSubmitted,
        ),
        (
            "add-stale",
            vec![],
            ErrorKind::Protocol,
            Certainty::Uncertain,
        ),
    ] {
        let error = session
            .invite_participants(
                NonEmpty {
                    first: "part_target".parse().unwrap(),
                    rest,
                },
                SessionMedium::Voice,
                "conference".into(),
                offer(),
                TopologyRevision::try_from(7).unwrap(),
                mutation(id),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind, kind);
        assert_eq!(error.certainty, certainty);
        if certainty == Certainty::Uncertain {
            let key = error.operation.unwrap();
            assert_eq!(key.operation_id.as_str(), id);
            assert_eq!(key.command, "session.invite");
            assert_eq!(key.scope.session_id.as_ref(), Some(session.id()));
        }
    }
    close(client, host).await;
}

#[tokio::test]
async fn advancing_receipt_with_a_different_invitation_precondition_stays_uncertain() {
    let (client, host, _) = setup(Case::WrongInvitationEcho).await;
    let session = client
        .conversation_by_id("conv_one".parse().unwrap())
        .session_by_id("session_one".parse().unwrap());
    let err = session
        .invite_participants(
            NonEmpty {
                first: "part_target".parse().unwrap(),
                rest: vec![],
            },
            SessionMedium::Voice,
            "conference".into(),
            offer(),
            TopologyRevision::try_from(7).unwrap(),
            mutation("wrong-echo"),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind, ErrorKind::Protocol);
    assert_eq!(err.certainty, Certainty::Uncertain);
    assert_eq!(err.operation.unwrap().operation_id.as_str(), "wrong-echo");
    close(client, host).await;
}
