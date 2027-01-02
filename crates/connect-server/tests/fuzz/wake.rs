//! A notice schedules a public read. Only the initiator's authenticated HTTP
//! operation.get can prove preparation or settlement, including after a kill.
use super::*;
use connect_store::{StoreChange, StoreChangeSignal};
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

    fn observed(self, status: &Value) -> bool {
        match status["state"].as_str() {
            Some("completed" | "cancelled" | "failed" | "expired" | "rejected") => true,
            Some("preparing") => {
                matches!(self, Self::Prepare) && status["native_replacement_prepared"] == true
            }
            // Missing and uncertain outcomes cannot discharge the wait.
            _ => false,
        }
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
            // Loss requires an authorized reread, never an inferred result.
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

struct Wake {
    _signal: Arc<dyn StoreChangeSignal>,
    changes: tokio::sync::broadcast::Receiver<String>,
}

impl Wake {
    fn arm(world: &World, member: &Member, operation: &str, phase: Phase) -> Option<Self> {
        // A child process has no local signal. Its incumbent peer carries
        // live media and cannot be borrowed for a cancellable status request.
        let server = world.server.as_ref()?;
        let (sender, changes) = tokio::sync::broadcast::channel(8);
        let signal: Arc<dyn StoreChangeSignal> = Arc::new(Signal {
            identity: member.identity.clone(),
            conversation: world.cid.clone(),
            operation: operation.into(),
            phase,
            sender,
        });
        server.store.register_store_changes(&signal).ok()?;
        Some(Self {
            _signal: signal,
            changes,
        })
    }

    async fn changed(&mut self, record: &str) -> bool {
        loop {
            match self.changes.recv().await {
                Ok(id) if id != record => continue,
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => return true,
                Err(_) => return false,
            }
        }
    }
}

pub(super) async fn observe(
    world: &World,
    member: &Member,
    operation: &str,
    movement: Option<(&str, &str)>,
    phase: Phase,
    within: Duration,
) -> Result<Value, Outcome> {
    let until = Instant::now() + within;
    let wake = Wake::arm(world, member, operation, phase);
    wait(
        wake,
        operation,
        movement.map(|(_, original)| original),
        phase,
        until,
        || async {
            if let Some((connection, original)) = movement {
                return record(world, member, operation, connection, original)
                    .await
                    .ok_or(Outcome::Timeout);
            }
            let mut client = CanonicalHttpClient::open(world.http(&member.http_token))
                .await
                .map_err(client_error)?;
            let status = client
                .operation_get(
                    operation,
                    CommandScope {
                        conversation_id: Some(world.cid.clone()),
                        ..Default::default()
                    },
                )
                .await
                .map_err(client_error)?;
            serde_json::to_value(status).map_err(|_| client_error(ClientError::Protocol))
        },
    )
    .await
}

/// Reserve the last second for a single recovery read. The first read,
/// event-driven reads and recovery all share the caller's absolute deadline.
async fn wait<F, Fut>(
    mut wake: Option<Wake>,
    operation: &str,
    expected: Option<&str>,
    phase: Phase,
    until: Instant,
    mut read: F,
) -> Result<Value, Outcome>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Value, Outcome>>,
{
    let reserve = Duration::from_secs(1).min(until.saturating_duration_since(Instant::now()) / 4);
    let final_at = until - reserve;
    let mut original = expected.map(str::to_owned);
    let mut final_read = false;
    loop {
        if Instant::now() >= until {
            return Err(Outcome::Timeout);
        }
        let result = timeout_at(if final_read { until } else { final_at }, read()).await;
        let status = match result {
            Ok(answer) => answer?,
            Err(_) if !final_read => {
                final_read = true;
                continue;
            }
            Err(_) => return Err(Outcome::Timeout),
        };
        let id = status["record_id"]
            .as_str()
            .ok_or_else(|| client_error(ClientError::Protocol))?;
        if status["operation_id"] != operation
            || original.as_deref().is_some_and(|first| first != id)
        {
            return Err(client_error(ClientError::Protocol));
        }
        if phase.observed(&status) {
            return Ok(status);
        }
        original.get_or_insert_with(|| id.to_owned());
        // A fast recovery read may still race a publication. Keep the
        // listener armed through the last second without another timer read.
        let boundary = if final_read { until } else { final_at };
        if let Some(reader) = &mut wake {
            if matches!(timeout_at(boundary, reader.changed(id)).await, Ok(true))
                && Instant::now() < boundary
            {
                continue;
            }
        }
        tokio::time::sleep_until(boundary).await;
        if final_read {
            return status["state"]
                .is_string()
                .then_some(status)
                .ok_or(Outcome::Timeout);
        }
        final_read = true;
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
    for state in ["unknown", "interrupted", "accepted", "ready"] {
        let unresolved = json!({"state":state,"native_replacement_prepared":true});
        assert!(!Phase::Prepare.observed(&unresolved));
        assert!(!Phase::Finish.observed(&unresolved));
    }
    assert!(!Phase::Finish.observed(&json!({})));
    for state in ["failed", "cancelled", "completed"] {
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

#[tokio::test(start_paused = true)]
async fn absent_or_lost_signal_has_only_one_final_read_and_no_early_settlement() {
    for state in [
        Value::Null,
        json!("interrupted"),
        json!("unknown"),
        json!("preparing"),
    ] {
        for missing in [true, false] {
            let begin = Instant::now();
            let until = begin + Duration::from_secs(10);
            let mut reads = Vec::new();
            let listener = (!missing).then(|| {
                let (sender, changes) = tokio::sync::broadcast::channel(8);
                let signal = Arc::new(Signal {
                    identity: "actor".into(),
                    conversation: "room".into(),
                    operation: "move".into(),
                    phase: Phase::Finish,
                    sender,
                });
                signal.changed(&StoreChange::OperationLost(
                    connect_store::OperationStateChange {
                        owner_id: "actor".into(),
                        operation_id: "move".into(),
                        record_id: "original".into(),
                        state: "completed".into(),
                        revision: 1,
                        conversation_id: None,
                        session_id: None,
                        progress: false,
                    },
                ));
                Wake {
                    _signal: signal,
                    changes,
                }
            });
            let result = wait(
                listener,
                "move",
                Some("original"),
                Phase::Finish,
                until,
                || {
                    reads.push(Instant::now() - begin);
                    std::future::ready(Ok(
                        json!({"operation_id":"move","record_id":"original","state":state}),
                    ))
                },
            )
            .await;
            assert_eq!(reads[0], Duration::ZERO);
            if missing {
                assert_eq!(reads.len(), 2);
            } else {
                assert_eq!(reads.len(), 3);
                assert_eq!(reads[1], Duration::ZERO, "loss prompts an immediate reread");
            }
            let last = *reads.last().unwrap();
            assert!(last >= Duration::from_secs(9) && last < Duration::from_secs(10));
            assert!(Instant::now() >= until);
            if state.is_null() {
                assert_eq!(result, Err(Outcome::Timeout));
            } else {
                assert_eq!(result.unwrap()["state"], state);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn neither_phase_accepts_a_different_move_receipt() {
    for phase in [Phase::Prepare, Phase::Finish] {
        let until = Instant::now() + Duration::from_secs(10);
        let result = wait(None, "move", Some("original"), phase, until, || {
            std::future::ready(Ok(json!({"operation_id":"move","record_id":"different",
                "state":"completed","native_replacement_prepared":true})))
        })
        .await;
        assert!(result.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_first_and_last_http_reads_share_the_original_deadline() {
    let mut reads = 0;
    let until = Instant::now() + Duration::from_secs(10);
    let result = wait(None, "offer", None, Phase::Finish, until, || {
        reads += 1;
        std::future::pending()
    })
    .await;
    assert_eq!(reads, 2);
    assert_eq!(result, Err(Outcome::Timeout));
    assert!(Instant::now() >= until && Instant::now() < until + Duration::from_millis(10));
}

#[tokio::test(start_paused = true)]
async fn a_matching_wake_during_the_first_read_schedules_an_immediate_authorized_read() {
    let (sender, changes) = tokio::sync::broadcast::channel(8);
    let signal = Arc::new(Signal {
        identity: "actor".into(),
        conversation: "room".into(),
        operation: "move".into(),
        phase: Phase::Prepare,
        sender: sender.clone(),
    });
    let wake = Wake {
        _signal: signal,
        changes,
    };
    let begin = Instant::now();
    let mut reads = 0;
    let result = wait(
        Some(wake),
        "move",
        Some("original"),
        Phase::Prepare,
        begin + Duration::from_secs(10),
        || {
            reads += 1;
            if reads == 1 {
                sender.send("other".into()).unwrap();
                sender.send("original".into()).unwrap();
            }
            std::future::ready(Ok(json!({"operation_id":"move","record_id":"original",
            "state":"preparing","native_replacement_prepared":reads == 2})))
        },
    )
    .await;
    assert_eq!(result.unwrap()["native_replacement_prepared"], true);
    assert_eq!(reads, 2);
    assert_eq!(Instant::now(), begin);
}

#[tokio::test(start_paused = true)]
async fn a_scoped_change_after_the_recovery_read_can_still_settle() {
    let (sender, changes) = tokio::sync::broadcast::channel(8);
    let signal = Arc::new(Signal {
        identity: "actor".into(),
        conversation: "room".into(),
        operation: "move".into(),
        phase: Phase::Finish,
        sender,
    });
    let wake = Wake {
        _signal: signal.clone(),
        changes,
    };
    let begin = Instant::now();
    let until = begin + Duration::from_secs(10);
    let changed = tokio::spawn(async move {
        tokio::time::sleep_until(begin + Duration::from_millis(9500)).await;
        signal.changed(&StoreChange::Operation(
            connect_store::OperationStateChange {
                owner_id: "actor".into(),
                operation_id: "move".into(),
                record_id: "original".into(),
                state: "completed".into(),
                revision: 3,
                conversation_id: None,
                session_id: None,
                progress: false,
            },
        ));
    });
    let mut reads = 0;
    let result = wait(
        Some(wake),
        "move",
        Some("original"),
        Phase::Finish,
        until,
        || {
            reads += 1;
            let state = if reads == 3 { "completed" } else { "unknown" };
            std::future::ready(Ok(
                json!({"operation_id":"move","record_id":"original","state":state}),
            ))
        },
    )
    .await;
    changed.await.unwrap();
    assert_eq!(result.unwrap()["state"], "completed");
    assert_eq!(reads, 3);
    assert!(Instant::now() < until);
}
