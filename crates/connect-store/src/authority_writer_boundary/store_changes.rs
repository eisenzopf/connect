//! Committed-change hints, so background work waits instead of polling.
//!
//! TEMP triggers on the writer collect a change with the statement that made
//! it, at no extra read. They are announced after COMMIT, when the SQL Unit
//! ends. A hint may be spurious (a rolled-back savepoint) or dropped (the
//! bound below); the Store stays authoritative and a receiver re-reads it.
use super::*;

const OPERATION: &str = "connect_store_operation_state_v1";
const LIFECYCLE: &str = "connect_store_session_lifecycle_v1";
const MAX_OPERATIONS: usize = 256;

/// One committed operation state. Routing facts only; it grants nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationStateChange {
    pub owner_id: String,
    pub operation_id: String,
    pub state: String,
    pub revision: u64,
    pub conversation_id: Option<String>,
    pub session_id: Option<String>,
    /// A step a client waits for inside one state, such as a video phase.
    pub progress: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreChange {
    /// Identity, credential, signing key, device, delegation or enrollment.
    PeerAuthority,
    /// A Session lifecycle fact is waiting for delivery.
    SessionLifecycle,
    Operation(OperationStateChange),
}

/// Called under SQL custody: implementations must not block or reenter Store.
pub trait StoreChangeSignal: Send + Sync {
    fn changed(&self, change: &StoreChange);
    /// Something was committed, whatever it was. A command that changed no row
    /// may announce itself too.
    fn committed(&self) {}
}

#[derive(Default)]
pub(super) struct Pending {
    lifecycle: bool,
    operations: Vec<OperationStateChange>,
}

impl Pending {
    pub(super) fn clear(&mut self) {
        self.lifecycle = false;
        self.operations.clear();
    }
    pub(super) fn commit(&mut self, committed: &mut Vec<StoreChange>) {
        if std::mem::take(&mut self.lifecycle) {
            push(committed, StoreChange::SessionLifecycle);
        }
        for change in self.operations.drain(..) {
            push(committed, StoreChange::Operation(change));
        }
    }
}

pub(super) fn push(committed: &mut Vec<StoreChange>, change: StoreChange) {
    if !committed.contains(&change) {
        committed.push(change);
    }
}

impl State {
    pub(super) fn register_store_changes(self: &Arc<Self>, db: &Connection) -> Result<()> {
        let state = self.clone();
        db.create_scalar_function(LIFECYCLE, 0, FunctionFlags::SQLITE_UTF8, move |_| {
            if let Ok(mut slot) = state.slot.lock() {
                slot.pending_changes.lifecycle = true;
            }
            Ok(1_i64)
        })
        .map_err(|_| Error::storage())?;
        let state = self.clone();
        db.create_scalar_function(OPERATION, 7, FunctionFlags::SQLITE_UTF8, move |row| {
            let mut change = OperationStateChange {
                owner_id: row.get(0)?,
                operation_id: row.get(1)?,
                state: row.get(2)?,
                revision: row.get(3)?,
                conversation_id: row.get(4)?,
                session_id: row.get(5)?,
                progress: row.get(6)?,
            };
            if let Ok(mut slot) = state.slot.lock() {
                let pending = &mut slot.pending_changes.operations;
                // Several statements may move one operation in a transaction.
                // Only its last state is worth announcing.
                pending.retain(|old| {
                    let other =
                        old.owner_id != change.owner_id || old.operation_id != change.operation_id;
                    change.progress |= !other && old.progress;
                    other
                });
                if pending.len() < MAX_OPERATIONS {
                    pending.push(change);
                }
            }
            Ok(1_i64)
        })
        .map_err(|_| Error::storage())
    }
}

impl crate::Store {
    /// Announce progress that a client waits for and no row records, such as a
    /// keyframe its decoder can be matched with. Like every hint it grants and
    /// says nothing: the owner reads the operation under its own authority.
    pub fn announce_operation_progress(&self, record: &str) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let change = {
            let c = self.connection()?;
            let row = crate::transitions::operation_notice(&c, record)?;
            StoreChange::Operation(row)
        };
        owner.store_changed(&[change], false);
        Ok(())
    }
}

/// TEMP triggers are connection-local, so every writable handle installs them.
pub(crate) fn install_store_change_triggers(db: &Connection) -> Result<()> {
    // A signed video phase is written once and never changed. The client reads it
    // through the operation, whose own state stays `preparing` throughout.
    let phases = [
        "native_replacement_public_video_phases",
        "native_replacement_public_video_bridge",
        "native_replacement_public_video_terminals",
    ]
    .map(|table| {
        format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_change_{table}
             AFTER INSERT ON main.{table}
             BEGIN SELECT {OPERATION}(owner_id,operation_id,state,revision,conversation_id,
                 session_id,1) FROM main.operations WHERE record_id=NEW.operation_record_id; END;"
        )
    })
    .concat();
    db.execute_batch(&format!(
        "{phases}
         CREATE TEMP TRIGGER IF NOT EXISTS connect_change_operation_state
         AFTER UPDATE OF state,revision ON main.operations WHEN OLD.state IS NOT NEW.state
         BEGIN SELECT {OPERATION}(NEW.owner_id,NEW.operation_id,NEW.state,NEW.revision,
             NEW.conversation_id,NEW.session_id,0); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_change_session_lifecycle
         AFTER INSERT ON main.session_lifecycle_hints
         BEGIN SELECT {LIFECYCLE}(); END;"
    ))
    .map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_committed_states_and_facts_are_announced_and_each_operation_once() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE operations(record_id TEXT PRIMARY KEY,owner_id,operation_id,state,revision,conversation_id,session_id);
             CREATE TABLE session_lifecycle_hints(sequence INTEGER PRIMARY KEY,kind);
             CREATE TABLE native_replacement_public_video_phases(operation_record_id);
             CREATE TABLE native_replacement_public_video_bridge(operation_record_id);
             CREATE TABLE native_replacement_public_video_terminals(operation_record_id);
             INSERT INTO operations VALUES('r','me','op','accepted',1,'c','s');",
        )
        .unwrap();
        state.register(&db).unwrap();
        install_store_change_triggers(&db).unwrap();
        let taken = || std::mem::take(&mut state.slot.lock().unwrap().committed_changes);

        db.execute_batch(
            "BEGIN; UPDATE operations SET state='preparing',revision=2;
             INSERT INTO session_lifecycle_hints(kind) VALUES('session_started'); ROLLBACK;",
        )
        .unwrap();
        db.execute_batch("UPDATE operations SET session_id='s'")
            .unwrap();
        assert_eq!(taken(), vec![], "rolled back or unchanged");

        db.execute_batch(
            "BEGIN; UPDATE operations SET state='committing',revision=2;
             UPDATE operations SET state='completed',revision=3;
             INSERT INTO session_lifecycle_hints(kind) VALUES('session_started'); COMMIT;",
        )
        .unwrap();
        assert_eq!(
            taken(),
            vec![
                StoreChange::SessionLifecycle,
                StoreChange::Operation(OperationStateChange {
                    owner_id: "me".into(),
                    operation_id: "op".into(),
                    state: "completed".into(),
                    revision: 3,
                    conversation_id: Some("c".into()),
                    session_id: Some("s".into()),
                    progress: false,
                }),
            ]
        );

        // A phase is announced as progress, even when the state also moved.
        db.execute_batch(
            "BEGIN; INSERT INTO native_replacement_public_video_phases VALUES('r');
             UPDATE operations SET state='ready',revision=4; COMMIT;",
        )
        .unwrap();
        let changes = taken();
        let [StoreChange::Operation(change)] = &changes[..] else {
            panic!("one announcement: {changes:?}")
        };
        assert!(change.progress && change.state == "ready" && change.revision == 4);
    }
}
