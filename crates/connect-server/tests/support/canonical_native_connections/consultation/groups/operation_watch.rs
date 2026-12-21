//! Test observers register before reading. Only the owner's current
//! authorized answer counts. A coalesced or lost notice never proves a cut.
use super::*;
use connect_store::{StoreChange, StoreChangeSignal};
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

struct Watch {
    owner: String,
    operation: String,
    operation_changed: tokio::sync::Notify,
    authority_changed: tokio::sync::Notify,
}

impl StoreChangeSignal for Watch {
    fn changed(&self, event: &StoreChange) {
        match event {
            StoreChange::Operation(row) | StoreChange::OperationLost(row)
                if row.owner_id == self.owner && row.operation_id == self.operation =>
            {
                self.operation_changed.notify_one();
            }
            StoreChange::PeerAuthority | StoreChange::SessionAuthority => {
                self.authority_changed.notify_one();
            }
            _ => {}
        }
    }
}

enum Need {
    Current,
    Applied,
    Completed,
}

impl Need {
    fn satisfied(&self, record: &OperationRecord) -> bool {
        match self {
            Self::Current => true,
            Self::Completed => record.state == OperationState::Completed,
            Self::Applied => record
                .effects
                .first()
                .is_some_and(|e| e.state == EffectState::Confirmed),
        }
    }
}

async fn read(
    f: &Fixture,
    key: &str,
    operation: &str,
) -> connect_protocol::Result<OperationRecord> {
    // Runtime movement belongs to the Service dispatcher. Every other
    // observation retains the original Store credential and operation key.
    let action = OperationAction::Get {
        operation_id: operation.to_owned(),
    };
    if let Some(record) = f
        .server
        .service
        .replace_operation_for_test(key, action.clone())
        .await?
    {
        return Ok(record);
    }
    let store = f.server.store.clone();
    let key = key.to_owned();
    tokio::task::spawn_blocking(move || store.execute_operation_action(&key, action))
        .await
        .unwrap()
}

async fn observe(
    f: &Fixture,
    key: &str,
    operation: &str,
    need: Need,
    budget: Duration,
) -> OperationRecord {
    let until = Instant::now() + budget;
    let watch = Arc::new(Watch {
        owner: f
            .server
            .store
            .credential_metadata(key)
            .unwrap()
            .actor
            .identity_id,
        operation: operation.to_owned(),
        operation_changed: Default::default(),
        authority_changed: Default::default(),
    });
    let subscriber: Arc<dyn StoreChangeSignal> = watch.clone();
    f.server.store.register_store_changes(&subscriber).unwrap();
    let mut final_read = false;
    loop {
        let busy = match read(f, key, operation).await {
            Ok(record) => {
                assert_eq!(record.operation_id, operation);
                if need.satisfied(&record) {
                    return record;
                }
                assert!(
                    !final_read
                        && !matches!(
                            record.state,
                            OperationState::Failed | OperationState::Cancelled
                        ),
                    "{operation} did not settle: {record:?}"
                );
                false
            }
            Err(error) if !final_read && error.code == "authority-busy" => true,
            Err(error) => panic!("{operation} observation refused: {error:?}"),
        };
        final_read = Instant::now() >= until
            || timeout_at(until, async {
                tokio::select! {
                    _ = watch.operation_changed.notified() => (),
                    _ = watch.authority_changed.notified(), if busy => (),
                }
            })
            .await
            .is_err();
    }
}

pub(super) async fn status(f: &Fixture, key: &str, operation: &str) -> OperationRecord {
    observe(f, key, operation, Need::Current, Duration::from_secs(3)).await
}

pub(super) async fn wait_state(
    f: &Fixture,
    key: &str,
    operation: &str,
    complete: bool,
) -> OperationRecord {
    let need = if complete {
        Need::Completed
    } else {
        Need::Applied
    };
    observe(f, key, operation, need, Duration::from_secs(15)).await
}
