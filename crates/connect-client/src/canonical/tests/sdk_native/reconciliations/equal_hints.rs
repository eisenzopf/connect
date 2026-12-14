//! Two explicit subscriptions and their routing-only children preserve the
//! stream counter. Only the later parent has been observed as completed.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::canonical) enum Trial {
    Single,
    Parked,
    Refused,
}

async fn announce(writer: &mut quinn::SendStream, signer: &Sig9421Signer, prior: bool) {
    let (id, record, parent) = if prior {
        ("prior-routing", "opr_old", "opr_selector")
    } else {
        ("live-routing", "opr_live", "opr_next")
    };
    send_hint(
        writer,
        signer,
        Case::RouteEqual,
        json!({
            "operation_id":id,"record_id":record,"command_type":"stream.reconcile",
            "expected_revision":1,"state":"completed","revision":1,
            "subscription_record_id":parent,"stream_revision":1,
            "journal_hint":true,"resources_changed":false
        }),
    )
    .await;
}

async fn completed(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    request: &Envelope,
    id: &str,
) {
    let mut result = selection();
    result["stream_revision"] = json!(1);
    let mut body = json!({
        "operation_id":id,"record_id":"opr_next","command_type":"stream.subscribe",
        "expected_revision":1,"revision":1,"state":"completed","result":result
    });
    match id {
        "selector" => {
            body["record_id"] = json!("opr_selector");
            body["revision"] = json!(2);
        }
        "selector-next" => (),
        "live-routing" => {
            body["record_id"] = json!("opr_live");
            body["command_type"] = json!("stream.reconcile");
            body["subscription_record_id"] = json!("opr_next");
            body["result"]["command_type"] = json!("stream.reconcile");
            body["result"]["server_reconciliation"] = json!(true);
            body["result"]["subscription_record_id"] = json!("opr_next");
        }
        other => panic!("unexpected read {other}"),
    }
    write(writer, signer, request, "operation.updated", body, true).await;
    write(writer, signer, request, "ack", json!({}), true).await;
}

pub(super) async fn emit(
    trial: Trial,
    reader: &mut quinn::RecvStream,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    signal: &Notify,
) {
    let mut reads = 0;
    let mut subscriptions = 0;
    while let Some(request) = selections::maybe_read(reader).await {
        assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
        assert_eq!(request.scope(Scope::Session), Some("session_one"));
        assert_eq!(request.scope(Scope::Connection), Some("connection_one"));
        if request.kind() == "stream.subscribe" {
            subscriptions += 1;
            assert_eq!(request.expected_revision(), Some(1));
            match request.scope(Scope::Operation).unwrap() {
                "selector" => {
                    reply(
                        writer,
                        signer,
                        &request,
                        true,
                        "accepted",
                        Case::RouteEqual,
                        false,
                    )
                    .await
                }
                "selector-next" => {
                    if trial != Trial::Single {
                        announce(writer, signer, true).await;
                    }
                    completed(writer, signer, &request, "selector-next").await;
                }
                id => panic!("unexpected subscription {id}"),
            }
            continue;
        }
        assert_eq!(request.kind(), "operation.get");
        let id = request.original()["payload"]["operation_id"]
            .as_str()
            .unwrap();
        match id {
            "selector-next" => {
                assert_eq!(subscriptions, 2);
                announce(writer, signer, false).await;
                completed(writer, signer, &request, id).await;
            }
            "live-routing" => {
                reads += 1;
                assert_eq!(reads, 1);
                if trial == Trial::Refused {
                    write(
                        writer,
                        signer,
                        &request,
                        "error",
                        json!({
                            "code":403,"category":"authorization","reason":"current read refused"
                        }),
                        true,
                    )
                    .await;
                } else {
                    completed(writer, signer, &request, id).await;
                }
                signal.notify_one();
            }
            "selector" => {
                assert_eq!(reads, 1);
                completed(writer, signer, &request, id).await;
            }
            other => panic!("unexpected automatic read {other}"),
        }
    }
    assert_eq!((subscriptions, reads), (2, 1));
}

async fn exercise(trial: Trial) {
    let (client, c, prior, host, sent) = submitting(Case::EqualHints(trial)).await;
    let latest = c
        .subscribe(
            NonEmpty {
                first: StreamSelector::Participant {
                    participant_id: "part_remote".parse().unwrap(),
                    kinds: None,
                },
                rest: vec![],
            },
            sdk::StreamRevision::try_from(1).unwrap(),
            MutationOptions {
                operation_id: "selector-next".parse().unwrap(),
                request: options(),
                extensions: None,
            },
        )
        .await
        .unwrap();
    assert!(c.native_reconciliation().unwrap().is_none());
    latest.wait(options()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), sent.notified())
        .await
        .expect("pending prior hint hid the eligible current selector");
    let state = phase(
        &c,
        if trial == Trial::Refused {
            Phase::Unresolved
        } else {
            Phase::Recorded
        },
    )
    .await;
    assert_eq!(state.key.operation_id.as_str(), "live-routing");
    if trial == Trial::Refused {
        assert!(!state.bindings_adopted);
        assert!(state.record_id.is_none());
        assert!(state.error.is_some());
    } else {
        assert!(state.bindings_adopted);
        assert_eq!(state.record_id.unwrap().as_str(), "opr_live");
        assert_eq!(state.subscription_record_id.unwrap().as_str(), "opr_next");
    }
    // A late receipt of the first parent cannot reissue a superseded hint.
    prior.wait(options()).await.unwrap();
    assert_eq!(
        c.native_negotiation()
            .unwrap()
            .unwrap()
            .stream_revision
            .get(),
        1
    );
    assert_eq!(
        c.native_reconciliation()
            .unwrap()
            .unwrap()
            .key
            .operation_id
            .as_str(),
        "live-routing"
    );
    assert_eq!(count(&c), 3);
    close(client, host).await;
}

#[tokio::test]
async fn one_live_equal_revision_hint_requires_one_current_read() {
    exercise(Trial::Single).await;
}

#[tokio::test]
async fn a_parked_hint_cannot_hide_a_newly_authorized_equal_revision_parent() {
    exercise(Trial::Parked).await;
}

#[tokio::test]
async fn equal_revision_promotion_still_requires_a_current_journal_grant() {
    exercise(Trial::Refused).await;
}
