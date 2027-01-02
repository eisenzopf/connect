//! C10 observes the signed receiving device independently of local queue admission.
use super::*;
use rvoip_uctp::v2::Scope as WireScope;

/// C009 and the SDK Data decoder require explicit local admission on the
/// actual publishing connection. A delivered frame cannot replace this proof.
fn admitted(send: &Step, source: &str, result: Option<&Value>) -> bool {
    result.is_some_and(|value| {
        value["core_queue_admission"] == true
            && value["connection_id"].as_str() == Some(source)
            && send.payload["msg_id"].is_string()
            && value["message_id"] == send.payload["msg_id"]
    })
}

/// Inspect completed signed replies and their original operation.get records
/// before the generic outcome model discards the command-specific result.
pub(super) fn check_admission(
    world: &World,
    index: usize,
    send: &Step,
    result: Option<&Value>,
    observation: &str,
) {
    if !world.data || send.kind != "message.send" || send.transport != Transport::Signed {
        return;
    }
    let valid = send.connection.as_ref().is_some_and(|name| {
        let moved = world.moved.lock().unwrap();
        admitted(send, moved.get(name).unwrap_or(name), result)
    });
    if !valid {
        world.data_findings.lock().unwrap().push(Finding {
            check: "C10".into(),
            step: index,
            what: format!("{observation} completed {:?} without matching core_queue_admission, message_id and connection_id", send.operation),
        });
    }
}

pub(super) struct Delivery(Envelope);

impl Delivery {
    fn name(&self) -> &str {
        self.0.original()["payload"]["msg_id"]
            .as_str()
            .unwrap_or_default()
    }

    fn target(&self) -> Option<&str> {
        self.0.scope(WireScope::Connection)
    }

    /// The native writer scopes the frame to the receiving device, supplies
    /// its authenticated publisher and preserves the original wire audience.
    /// A history reply with the same message ID is not a live delivery.
    fn matches(
        &self,
        send: &Step,
        conversation: &str,
        target: &str,
        sender: &str,
        reader: &str,
        audience: &Value,
    ) -> bool {
        let frame = &self.0;
        let payload = &frame.original()["payload"];
        frame.kind() == "message.send"
            && frame.scope(WireScope::Conversation) == Some(conversation)
            && frame.scope(WireScope::Session) == Some(SESSION)
            && self.target() == Some(target)
            && frame.scope(WireScope::Reply).is_none()
            && frame.expected_revision().is_none()
            && send.operation.is_some()
            && frame.scope(WireScope::Operation) == send.operation.as_deref()
            && payload["from"] == sender
            && &payload["to"] == audience
            && audience
                .as_array()
                .is_some_and(|ids| ids.iter().any(|id| id == reader))
            && payload.get("in_reply_to_msg").is_none()
            && payload
                .get("attachments")
                .is_none_or(|a| a.as_array().is_some_and(Vec::is_empty))
            && payload
                .get("reliability")
                .is_none_or(|r| *r == json!({"mode":"reliable_ordered"}))
            && payload["body_encoding"].as_str().unwrap_or("utf8")
                == send.payload["body_encoding"].as_str().unwrap_or("utf8")
            && ["msg_id", "label", "content_type", "body"]
                .iter()
                .all(|&key| send.payload[key].is_string() && payload[key] == send.payload[key])
    }
}

pub(super) fn note(member: &Member, frame: &Envelope) {
    // An ACK, read receipt or operation update can name the same message.
    if frame.kind() != "message.send" {
        return;
    }
    let delivery = Delivery(frame.clone());
    if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
        eprintln!(
            "fuzz message {} on {:?}",
            delivery.name(),
            delivery.target()
        );
    }
    member.inbox.lock().unwrap().push(delivery);
}

/// The verified event stream includes any frames the client already buffered.
/// Await it directly. Cancelling an unfinished frame retires this peer.
pub(super) async fn inbox(member: &Member, step: &Step) -> Outcome {
    let wanted: Vec<_> = step.payload["await"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let until = tokio::time::Instant::now()
        + Duration::from_millis(step.payload["ms"].as_u64().unwrap_or(2000).min(10_000));
    let mut slot = member.signed.lock().await;
    loop {
        let messages: Vec<_> = member
            .inbox
            .lock()
            .unwrap()
            .iter()
            .map(|delivery| delivery.name().to_owned())
            .collect();
        if tokio::time::Instant::now() >= until
            || wanted
                .iter()
                .all(|name| messages.iter().any(|got| got == name))
        {
            return Outcome::Inbox { messages };
        }
        // Only the device that subscribed can witness delivery. Reconnecting
        // as the same principal would prove nothing about that device.
        let Some(client) = slot.as_mut() else {
            return Outcome::Inbox { messages };
        };
        match tokio::time::timeout_at(until, client.receive()).await {
            Ok(Ok(frame)) => note(member, &frame),
            _ => {
                retire(&mut slot);
                return Outcome::Inbox { messages };
            }
        }
    }
}

/// Resolve a reader's selected alias to the actual connection the server
/// allocated. An old device of the same actor cannot stand in for a new one.
pub(super) fn verify_deliveries(
    case: &Case,
    world: &World,
    run: &[Observation],
    findings: &mut Vec<Finding>,
) {
    for (actor, member) in world.members.iter().enumerate() {
        let recipient = format!("$p{actor}");
        let mut received = std::collections::BTreeSet::new();
        for delivery in member.inbox.lock().unwrap().iter() {
            let name = delivery.name();
            let sent =
                case.steps.iter().enumerate().find(|(_, step)| {
                    step.kind == "message.send" && step.payload["msg_id"] == name
                });
            let valid = sent.is_some_and(|(at, send)| {
                let selected = case.steps[..at].iter().enumerate().rev().find(|(i, step)| {
                    step.actor == actor
                        && step.kind == "stream.subscribe"
                        && run.iter().any(|o| o.step == *i && matches!(&o.outcome, Outcome::Reply {state, ..} if state == "completed"))
                        && step.payload["subscriptions"]
                            .as_array()
                            .is_some_and(|list| {
                                list.iter().any(|s| s["strm_id"] == send.payload["label"])
                            })
                });
                let Some(alias) = selected.and_then(|(_,step)| step.connection.as_ref()) else {
                    return false;
                };
                let Some(sender) = world.members.get(send.actor) else { return false };
                let audience = resolve(world, &send.payload["to"]);
                let moved = world.moved.lock().unwrap();
                send.payload["to"]
                    .as_array()
                    .is_some_and(|to| to.iter().any(|p| p == recipient.as_str()))
                    && delivery.matches(
                        send, &world.cid, moved.get(alias).unwrap_or(alias),
                        &sender.participant, &member.participant, &audience,
                    )
                    && received.insert(name.to_owned())
            });
            if !valid {
                findings.push(Finding {
                    check: "C10".into(),
                    step: sent.map_or(0, |(at, _)| at),
                    what: format!("unexpected, duplicate or mismatched Data frame {name} for actor {actor} on {:?}", delivery.target()),
                });
            }
        }
    }
}

/// This two-device regression is a positive probe. Unlike an arbitrary
/// generated command, no failed setup, absent result or skipped step suffices.
pub(super) fn prove_move(case: &Case, run: &[Observation]) -> Result<(), String> {
    if !case.data {
        return Err("replay did not offer Data".into());
    }
    let mut next = 0;
    for (op, kind, actor, connection) in [
        ("op-mv", MOVE, 0, "a0-c0"),
        ("op-mv-unmute", "connection.update", 0, "a0-c1"),
        ("op-mv-receive", "stream.subscribe", 0, "a0-c1"),
        ("op-mv-retained-receive", "stream.subscribe", 1, "a1-c0"),
        ("op-m3", "message.send", 0, "a0-c1"),
        ("op-m4", "message.send", 1, "a1-c0"),
    ] {
        let (at, step) = case
            .steps
            .iter()
            .enumerate()
            .skip(next)
            .find(|(_, s)| s.operation.as_deref() == Some(op))
            .ok_or_else(|| format!("missing {op}"))?;
        let reply = run.iter().find(|o| o.step == at);
        let stream = if actor == 0 {
            "a0-c1-data"
        } else {
            "a1-c0-data"
        };
        let peer = if actor == 0 {
            "a1-c0-data"
        } else {
            "a0-c1-data"
        };
        let payload_matches = match kind {
            MOVE => step.payload["as"] == "a0-c1" && step.payload["retained_connid"] == "a1-c0",
            "connection.update" => {
                step.payload["action"] == "unmute" && step.payload["streams"] == json!([stream])
            }
            "stream.subscribe" => step.payload["subscriptions"] == json!([{"strm_id": peer}]),
            "message.send" => {
                step.payload["label"] == stream
                    && step.payload["to"] == json!([format!("$p{}", 1 - actor)])
            }
            _ => false,
        };
        if !payload_matches
            || step.kind != kind
            || step.actor != actor
            || step.connection.as_deref() != Some(connection)
            || (kind != MOVE && step.transport != Transport::Signed)
            || !reply.is_some_and(|o| {
                matches!(&o.outcome,
                Outcome::Reply {state, ..} if state == "completed")
                    && o.settled.as_deref() == Some("completed")
            })
        {
            return Err(format!("{op} was not confirmed on {connection}: {reply:?}"));
        }
        next = at + 1;
        if kind == "message.send" {
            let (reader, name) = if actor == 0 { (1, "m-3") } else { (0, "m-4") };
            let inbox = run.iter().find(|o| o.step == next);
            if step.payload["msg_id"] != name
                || !case.steps.get(next).is_some_and(|s| {
                    s.actor == reader && s.kind == INBOX && s.payload["await"] == json!([name])
                })
                || !matches!(inbox.map(|o| &o.outcome), Some(Outcome::Inbox { messages })
                    if messages.iter().filter(|id| id.as_str() == name).count() == 1)
            {
                return Err(format!(
                    "missing unique receipt of {name} at actor {reader}: {inbox:?}"
                ));
            }
            next += 1;
        }
    }
    Ok(())
}

#[test]
fn c10_requires_the_move_controls_sends_and_both_recipient_reads() {
    let case = Case::from_json(include_str!("regressions/data-to-a-moved-device.json")).unwrap();
    let cut = case.steps.iter().position(|s| s.kind == MOVE).unwrap();
    let run: Vec<_> = case
        .steps
        .iter()
        .enumerate()
        .skip(cut)
        .map(|(step, s)| Observation {
            step,
            outcome: if s.kind == INBOX {
                Outcome::Inbox {
                    messages: serde_json::from_value(s.payload["await"].clone()).unwrap(),
                }
            } else {
                Outcome::Reply {
                    state: "completed".into(),
                    record: s.operation.clone(),
                    problem: None,
                }
            },
            settled: Some("completed".into()),
            pre: None,
            after_restart: false,
            alive: true,
            in_scope: true,
        })
        .collect();
    prove_move(&case, &run).unwrap();
    for (i, seen) in run.iter().enumerate() {
        if case.steps[seen.step].kind == TALK {
            continue;
        }
        let mut broken = run.clone();
        broken.remove(i);
        assert!(prove_move(&case, &broken).is_err());
        let mut broken = run.clone();
        broken[i].outcome = Outcome::NotSent {
            why: "missing device".into(),
        };
        assert!(prove_move(&case, &broken).is_err());
        broken[i].outcome = Outcome::Refused {
            code: "capacity-exceeded".into(),
        };
        assert!(prove_move(&case, &broken).is_err());
        if let Outcome::Inbox { messages } = &seen.outcome {
            broken[i].outcome = Outcome::Inbox {
                messages: messages.iter().chain(messages.iter()).cloned().collect(),
            };
            assert!(prove_move(&case, &broken).is_err());
        } else {
            broken[i] = seen.clone();
            broken[i].settled = None;
            assert!(prove_move(&case, &broken).is_err());
        }
    }
}

#[test]
fn c10_rejects_a_stale_device_different_operation_or_corrupted_body() {
    let case = Case::from_json(include_str!("regressions/data-to-a-moved-device.json")).unwrap();
    for (op, target, sender, reader) in [
        ("op-m3", "a1-c0", "p0", "p1"),
        ("op-m4", "successor", "p1", "p0"),
    ] {
        let send = case
            .steps
            .iter()
            .find(|s| s.operation.as_deref() == Some(op))
            .unwrap();
        let mut wire = json!({
            "v":2, "type":"message.send", "id":"frame", "ts":"2026-12-29T00:00:00Z",
            "cid":"room", "sid":SESSION, "connid":target, "operation_id":op,
            "payload":send.payload,
        });
        wire["payload"]["from"] = json!(sender);
        wire["payload"]["to"] = json!([reader]);
        let matches = |value: Value| {
            Delivery(Envelope::from_value(value).unwrap()).matches(
                send,
                "room",
                target,
                sender,
                reader,
                &json!([reader]),
            )
        };
        assert!(matches(wire.clone()));
        for (field, value) in [
            ("cid", json!("elsewhere")),
            ("sid", json!("another-session")),
            ("connid", json!("a0-c0")),
            ("operation_id", json!("another")),
            ("in_reply_to", json!("history-query")),
            ("expected_revision", json!(1)),
        ] {
            let mut wrong = wire.clone();
            wrong[field] = value;
            assert!(!matches(wrong), "unexpected {field} accepted");
        }
        for (field, value) in [
            ("from", json!("impostor")),
            ("to", json!(["elsewhere"])),
            ("to", json!([reader, "extra"])),
            ("to", json!("all")),
            ("in_reply_to_msg", json!("earlier")),
            ("body", json!("wrong")),
        ] {
            let mut wrong = wire.clone();
            wrong["payload"][field] = value;
            assert!(!matches(wrong), "unexpected payload {field} accepted");
        }
        wire["payload"].as_object_mut().unwrap().remove("from");
        assert!(!matches(wire));
    }
}

#[test]
fn c10_completed_data_needs_explicit_admission_for_the_publishing_connection_and_message() {
    let case = Case::from_json(include_str!("regressions/data-to-a-moved-device.json")).unwrap();
    for (operation, source, message) in [("op-m3", "successor", "m-3"), ("op-m4", "a1-c0", "m-4")] {
        let send = case
            .steps
            .iter()
            .find(|s| s.operation.as_deref() == Some(operation))
            .unwrap();
        let result =
            json!({"core_queue_admission": true, "connection_id": source, "message_id": message});
        assert!(admitted(send, source, Some(&result)));
        assert!(!admitted(send, source, None));
        for field in ["core_queue_admission", "message_id", "connection_id"] {
            let mut missing = result.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(!admitted(send, source, Some(&missing)));
        }
        for (field, value) in [
            ("core_queue_admission", json!(false)),
            ("core_queue_admission", json!("true")),
            ("connection_id", json!("a0-c0")),
            ("message_id", json!("unrelated")),
        ] {
            let mut wrong = result.clone();
            wrong[field] = value;
            assert!(!admitted(send, source, Some(&wrong)));
        }
    }
}
