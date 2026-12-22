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

pub(in super::super) enum Need {
    State(OperationState),
    ReplacementPrepared,
    CapturedCommit,
    Current,
    Applied,
    Completed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    Session,
    Store,
}

impl Need {
    fn satisfied(&self, reader: Reader, record: &OperationRecord) -> bool {
        match self {
            Self::ReplacementPrepared => {
                assert_eq!(record.command_type, "connection.replace");
                // Session progress_state exposes Preparing only after the
                // worker confirms this exact target. Store preparations have
                // a separate provider receipt, which must itself be confirmed.
                match reader {
                    Reader::Session => {
                        record.state == OperationState::Preparing && record.result.is_none()
                    }
                    Reader::Store => record.effects.iter().any(|e| {
                        e.provider == "native-replacement-prepare"
                            && e.state == EffectState::Confirmed
                    }),
                }
            }
            Self::CapturedCommit => record.effects.iter().any(|e| {
                e.provider == "native-replacement-commit" && e.state == EffectState::Confirmed
            }),
            Self::Current => true,
            Self::State(state) => record.state == *state,
            Self::Completed => {
                if record.command_type == "connection.replace" {
                    assert_ne!(record.state, OperationState::Unknown);
                }
                record.state == OperationState::Completed
            }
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
) -> connect_protocol::Result<(Reader, OperationRecord)> {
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
        return Ok((Reader::Session, record));
    }
    let store = f.server.store.clone();
    let key = key.to_owned();
    tokio::task::spawn_blocking(move || store.execute_operation_action(&key, action))
        .await
        .unwrap()
        .map(|record| (Reader::Store, record))
}

pub(in super::super) async fn observe(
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
    let mut original = None;
    loop {
        let busy = match read(f, key, operation).await {
            Ok((reader, record)) => {
                assert_eq!(record.operation_id, operation);
                let (source, pinned) =
                    original.get_or_insert_with(|| (reader, record.record_id.clone()));
                assert_eq!(record.record_id, *pinned);
                if matches!(need, Need::ReplacementPrepared | Need::CapturedCommit) {
                    assert_eq!(*source, reader);
                    assert_ne!(
                        record.state,
                        OperationState::Unknown,
                        "{operation}: {record:?}"
                    );
                }
                if need.satisfied(reader, &record) {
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

pub(in super::super) async fn status(f: &Fixture, key: &str, operation: &str) -> OperationRecord {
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

/// Setup does not change the public operation state. A commit or an
/// authority notification is only a hint to read the same evidence again.
/// The last read at the original deadline covers coalesced and lost hints.
pub(super) async fn checkpoint<T>(
    f: &Fixture,
    operation: &str,
    until: Instant,
    mut inspect: impl FnMut() -> Option<T>,
) -> T {
    struct Hint {
        operation: String,
        event: tokio::sync::Notify,
    }
    impl StoreChangeSignal for Hint {
        fn changed(&self, event: &StoreChange) {
            match event {
                StoreChange::Operation(r) | StoreChange::OperationLost(r)
                    if r.operation_id == self.operation =>
                {
                    self.event.notify_one()
                }
                StoreChange::PeerAuthority
                | StoreChange::SessionAuthority
                | StoreChange::SessionLifecycle => self.event.notify_one(),
                _ => {}
            }
        }
        fn committed(&self) {
            self.event.notify_one();
        }
    }
    let hint = Arc::new(Hint {
        operation: operation.into(),
        event: Default::default(),
    });
    let listener: Arc<dyn StoreChangeSignal> = hint.clone();
    f.server.store.register_store_changes(&listener).unwrap();
    loop {
        if let Some(answer) = inspect() {
            return answer;
        }
        if Instant::now() >= until || timeout_at(until, hint.event.notified()).await.is_err() {
            return inspect().unwrap_or_else(|| panic!("{operation} did not reach its checkpoint"));
        }
    }
}
