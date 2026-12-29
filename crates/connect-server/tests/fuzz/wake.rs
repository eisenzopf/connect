//! A notice schedules a public read. Only the initiator's authenticated HTTP
//! operation.get can prove preparation or settlement, including after a kill.
use super::*;
use connect_store::{StoreChange, StoreChangeSignal};
use rvoip_uctp::v2::Scope as WireScope;
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Prepare,
    Finish,
}

impl Phase {
    fn relevant(self, state: &str, progress: bool) -> bool {
        matches!(
            state,
            "completed"
                | "cancelled"
                | "failed"
                | "interrupted"
                | "unknown"
                | "expired"
                | "rejected"
        ) || (matches!(self, Self::Prepare) && state == "preparing" && progress)
    }

    fn notified(self, frame: &Envelope, operation: &str, record: &str, conversation: &str) -> bool {
        let payload = &frame.original()["payload"];
        frame.kind() == "operation.updated"
            && frame.scope(WireScope::Reply).is_none()
            && frame.scope(WireScope::Operation) == Some(operation)
            && frame
                .scope(WireScope::Conversation)
                .is_none_or(|id| id == conversation)
            && frame
                .scope(WireScope::Session)
                .is_none_or(|id| id == SESSION)
            && payload["operation_id"] == operation
            && (payload["record_id"].is_null() || payload["record_id"] == record)
            && payload["state"]
                .as_str()
                .is_some_and(|s| self.relevant(s, true))
    }

    fn observed(self, status: &Value) -> bool {
        !matches!(
            status["state"].as_str(),
            Some("accepted" | "preparing" | "ready" | "committing")
        ) || (matches!(self, Self::Prepare) && status["native_replacement_prepared"] == true)
    }
}

struct Signal {
    identity: String,
    conversation: String,
    operation: String,
    phase: Phase,
    sender: tokio::sync::broadcast::Sender<String>,
}

impl StoreChangeSignal for Signal {
    fn changed(&self, change: &StoreChange) {
        let row = match change {
            StoreChange::Operation(row) if self.phase.relevant(&row.state, row.progress) => row,
            StoreChange::OperationLost(row) => row,
            _ => return,
        };
        if row.owner_id == self.identity
            && row.operation_id == self.operation
            && row
                .conversation_id
                .as_ref()
                .is_none_or(|id| id == &self.conversation)
            && row.session_id.as_deref().is_none_or(|id| id == SESSION)
        {
            let _ = self.sender.send(row.record_id.clone());
        }
    }
}

enum Wake<'a> {
    Local {
        _signal: Arc<dyn StoreChangeSignal>,
        changes: tokio::sync::broadcast::Receiver<String>,
    },
    Signed {
        slot: tokio::sync::MutexGuard<'a, Option<CanonicalClient>>,
        original: String,
    },
}

impl<'a> Wake<'a> {
    async fn arm(
        world: &World,
        member: &'a Member,
        operation: &str,
        connection: Option<&str>,
        phase: Phase,
    ) -> Option<Self> {
        if let Some(server) = &world.server {
            // Same pre-read registration as the public replacement fixture.
            let (sender, changes) = tokio::sync::broadcast::channel(8);
            let signal: Arc<dyn StoreChangeSignal> = Arc::new(Signal {
                identity: member.identity.clone(),
                conversation: world.cid.clone(),
                operation: operation.into(),
                phase,
                sender,
            });
            if server.store.register_store_changes(&signal).is_ok() {
                return Some(Self::Local {
                    _signal: signal,
                    changes,
                });
            }
        }

        // A separately running server has no in-process listener. Arm the
        // existing physical peer before the HTTP read. An advisory frame
        // coalesced during the signed ACK is covered by that later read.
        let mut slot = member.signed.lock().await;
        let client = slot.as_mut()?;
        client.start_signaling_reader().ok()?;
        let status = client
            .operation_get(
                operation,
                CommandScope {
                    conversation_id: Some(world.cid.clone()),
                    connection_id: connection.map(str::to_owned),
                    ..Default::default()
                },
            )
            .await
            .ok()?;
        let original = status.record_id?.as_str().to_owned();
        Some(Self::Signed { slot, original })
    }

    async fn changed(
        &mut self,
        member: &Member,
        conversation: &str,
        operation: &str,
        record: &str,
        phase: Phase,
    ) -> bool {
        match self {
            Self::Local { changes, .. } => loop {
                match changes.recv().await {
                    Ok(id) if id != record => continue,
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        return true
                    }
                    Err(_) => return false,
                }
            },
            Self::Signed { slot, original } => {
                if original.as_str() != record {
                    return false;
                }
                let Some(client) = slot.as_mut() else {
                    return false;
                };
                // Only the owned reader consumes partial frames. Expiring
                // this inbox wait does not tear down the old media channel.
                while let Ok(frame) = client.receive().await {
                    note(member, &frame);
                    if phase.notified(&frame, operation, record, conversation) {
                        return true;
                    }
                }
                false
            }
        }
    }
}

/// Keep the original observation deadline. A missing hint permits one
/// bounded final HTTP read, never a sequence of timer-driven reads.
pub(super) async fn observe(
    world: &World,
    member: &Member,
    operation: &str,
    connection: Option<&str>,
    phase: Phase,
    within: Duration,
) -> Result<Value, Outcome> {
    let until = Instant::now() + within;
    let mut wake = timeout_at(
        until,
        Wake::arm(world, member, operation, connection, phase),
    )
    .await
    .ok()
    .flatten();
    let mut original = match &wake {
        Some(Wake::Signed { original, .. }) => Some(original.clone()),
        _ => None,
    };
    let mut final_read = wake.is_none();
    loop {
        let status = if let Some(connection) = connection {
            record(world, member, operation, connection)
                .await
                .ok_or(Outcome::Timeout)?
        } else {
            let read = async {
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
            let status = tokio::time::timeout(Duration::from_secs(10), read)
                .await
                .map_err(|_| Outcome::Timeout)?
                .map_err(client_error)?;
            serde_json::to_value(status).map_err(|_| client_error(ClientError::Protocol))?
        };
        let id = status["record_id"]
            .as_str()
            .ok_or_else(|| client_error(ClientError::Protocol))?;
        if status["operation_id"] != operation
            || original.as_deref().is_some_and(|first| first != id)
        {
            return Err(client_error(ClientError::Protocol));
        }
        if phase.observed(&status) || final_read || Instant::now() >= until {
            return Ok(status);
        }
        original.get_or_insert_with(|| id.to_owned());
        let Some(reader) = &mut wake else {
            return Ok(status);
        };
        final_read = !matches!(
            timeout_at(
                until,
                reader.changed(member, &world.cid, operation, id, phase)
            )
            .await,
            Ok(true)
        );
    }
}

#[test]
fn preparation_notice_is_never_the_preparation_proof() {
    let mut status = json!({"state":"preparing","revision":2});
    assert!(!Phase::Prepare.observed(&status));
    status["native_replacement_prepared"] = json!(false);
    assert!(!Phase::Prepare.observed(&status));
    status["native_replacement_prepared"] = json!(true);
    assert!(Phase::Prepare.observed(&status));
    assert!(!Phase::Finish.observed(&status));
    for state in ["failed", "unknown", "cancelled", "completed"] {
        assert!(Phase::Prepare.observed(&json!({"state":state})));
        assert!(Phase::Finish.observed(&json!({"state":state})));
    }
}

#[test]
fn preparing_wake_during_a_read_survives_only_for_the_scoped_owner() {
    let (sender, mut changes) = tokio::sync::broadcast::channel(8);
    let signal = Signal {
        identity: "actor".into(),
        conversation: "room".into(),
        operation: "move".into(),
        phase: Phase::Prepare,
        sender,
    };
    let exact = connect_store::OperationStateChange {
        owner_id: "actor".into(),
        operation_id: "move".into(),
        record_id: "original".into(),
        state: "preparing".into(),
        revision: 2,
        conversation_id: Some("room".into()),
        session_id: Some(SESSION.into()),
        progress: true,
    };
    for changed in [
        connect_store::OperationStateChange {
            owner_id: "other".into(),
            ..exact.clone()
        },
        connect_store::OperationStateChange {
            operation_id: "other".into(),
            ..exact.clone()
        },
        connect_store::OperationStateChange {
            conversation_id: Some("other".into()),
            ..exact.clone()
        },
        connect_store::OperationStateChange {
            session_id: Some("other".into()),
            ..exact.clone()
        },
        connect_store::OperationStateChange {
            progress: false,
            ..exact.clone()
        },
    ] {
        signal.changed(&StoreChange::Operation(changed));
    }
    assert!(changes.try_recv().is_err());
    signal.changed(&StoreChange::Operation(exact));
    assert_eq!(changes.try_recv().unwrap(), "original");
    assert!(changes.try_recv().is_err());
}

#[test]
fn only_an_unsolicited_signed_notice_can_wake_the_expected_phase() {
    let hint = json!({"v":2,"type":"operation.updated","id":"hint","ts":chrono::Utc::now(),
        "operation_id":"move","payload":{"operation_id":"move","state":"preparing","revision":2}});
    let matches = |value, phase: Phase, name: &str| {
        phase.notified(
            &Envelope::from_value(value).unwrap(),
            name,
            "original",
            "room",
        )
    };
    assert!(matches(hint.clone(), Phase::Prepare, "move"));
    assert!(!matches(hint.clone(), Phase::Finish, "move"));
    assert!(!matches(hint.clone(), Phase::Prepare, "other"));
    let mut response = hint;
    response["in_reply_to"] = json!("request");
    assert!(!matches(response, Phase::Prepare, "move"));
}
