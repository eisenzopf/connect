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
    /// A terminal record or its retention deadline may need attention.
    RecordWork,
    /// A native attempt or codec batch changed its recovery needs. The coordinator
    /// must still read the committed original before doing any work.
    NativeStreamWork,
    /// Recheck the indicated original under the normal close authority.
    IdleDeadline {
        conversation: String,
        second: i64,
    },
    RecoverIdleDeadlines,
    /// Identity, credential, signing key, device, delegation or enrollment.
    PeerAuthority,
    /// A Session lifecycle fact is waiting for delivery.
    SessionLifecycle,
    Operation(OperationStateChange),
    /// Recheck this Session under current authority after the writer releases.
    SessionInput(String),
    /// The bounded transaction coalescer overflowed. Recover from the journal.
    RecoverSessions,
    /// An endpoint, membership or conversation grant may have lapsed.
    SessionAuthority,
}

/// Called under SQL custody: implementations must not block or reenter Store.
pub trait StoreChangeSignal: Send + Sync {
    fn changed(&self, change: &StoreChange);
    /// Something was committed, whatever it was. A command that changed no row
    /// may announce itself too.
    fn committed(&self) {}
    /// Only a policy worker currently waiting on blockers asks for these.
    fn wants_conversation_changes(&self) -> bool {
        false
    }
    fn conversation_changed(&self, _id: &str) {}
}

#[derive(Default)]
pub(super) struct Pending {
    records: bool,
    native_streams: bool,
    idle: Vec<(String, i64)>,
    recover_idle: bool,
    lifecycle: bool,
    operations: Vec<OperationStateChange>,
    sessions: BTreeSet<String>,
    recover_sessions: bool,
    pub(super) session_authority: bool,
}

impl Pending {
    pub(super) fn session(&mut self, sid: String) {
        if self.sessions.len() < MAX_OPERATIONS {
            self.sessions.insert(sid);
        } else if !self.sessions.contains(&sid) {
            self.recover_sessions = true;
        }
    }

    pub(super) fn clear(&mut self) {
        self.records = false;
        self.native_streams = false;
        self.idle.clear();
        self.recover_idle = false;
        self.lifecycle = false;
        self.operations.clear();
        self.sessions.clear();
        self.recover_sessions = false;
        self.session_authority = false;
    }
    pub(super) fn commit(&mut self, committed: &mut Vec<StoreChange>) {
        if std::mem::take(&mut self.recover_idle) {
            self.idle.clear();
            push(committed, StoreChange::RecoverIdleDeadlines);
        } else {
            committed.extend(self.idle.drain(..).map(|(conversation, second)| {
                StoreChange::IdleDeadline {
                    conversation,
                    second,
                }
            }));
        }
        if std::mem::take(&mut self.native_streams) {
            push(committed, StoreChange::NativeStreamWork);
        }
        if std::mem::take(&mut self.records) {
            push(committed, StoreChange::RecordWork);
        }
        if std::mem::take(&mut self.session_authority) {
            push(committed, StoreChange::SessionAuthority);
        }
        if std::mem::take(&mut self.lifecycle) {
            push(committed, StoreChange::SessionLifecycle);
        }
        for change in self.operations.drain(..) {
            push(committed, StoreChange::Operation(change));
        }
        if std::mem::take(&mut self.recover_sessions) {
            self.sessions.clear();
            push(committed, StoreChange::RecoverSessions);
        } else {
            committed.extend(
                std::mem::take(&mut self.sessions)
                    .into_iter()
                    .map(StoreChange::SessionInput),
            );
        }
    }
}

pub(super) fn push(committed: &mut Vec<StoreChange>, change: StoreChange) {
    if !committed.contains(&change) {
        committed.push(change);
    }
}

impl State {
    /// Issuing, settling or losing a stream can change the nearest deadline.
    /// Coalesce with its original insertion and publish only on commit.
    pub(crate) fn schedule_native_recovery(&self) -> Result<()> {
        self.slot
            .lock()
            .map_err(|_| Error::storage())?
            .pending_changes
            .native_streams = true;
        Ok(())
    }

    pub(crate) fn schedule_idle(&self, conversation: &str, second: i64) -> Result<()> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        let pending = &mut slot.pending_changes;
        if pending.idle.len() < MAX_OPERATIONS {
            pending.idle.push((conversation.to_owned(), second));
        } else {
            pending.recover_idle = true;
        }
        Ok(())
    }

    pub(super) fn register_store_changes(self: &Arc<Self>, db: &Connection) -> Result<()> {
        // These are rowid tables. This also catches record intents created
        // by a Session trigger. Do not issue SQL from SQLite's callback.
        let state = self.clone();
        db.update_hook(Some(
            move |action: rusqlite::hooks::Action, schema: &str, table: &str, _: i64| {
                if schema != "main" {
                    return;
                }
                let records = matches!(
                    table,
                    "session_record_intents" | "session_records" | "record_retention_jobs"
                );
                let native = action == rusqlite::hooks::Action::SQLITE_INSERT
                    && matches!(
                        table,
                        "native_stream_operations"
                            | "session_codec_batches"
                            | "session_codec_targets"
                    );
                if records || native {
                    if let Ok(mut slot) = state.slot.lock() {
                        slot.pending_changes.records |= records;
                        slot.pending_changes.native_streams |= native;
                    }
                }
            },
        ));
        let state = self.clone();
        db.create_scalar_function(LIFECYCLE, 1, FunctionFlags::SQLITE_UTF8, move |row| {
            let sid = row.get::<Option<String>>(0)?;
            if let Ok(mut slot) = state.slot.lock() {
                slot.pending_changes.lifecycle = true;
                if let Some(sid) = sid {
                    slot.pending_changes.session(sid);
                }
            }
            Ok(1_i64)
        })
        .map_err(|_| Error::storage())?;
        let state = self.clone();
        db.create_scalar_function(OPERATION, 8, FunctionFlags::SQLITE_UTF8, move |row| {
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
                if row.get::<bool>(7)? {
                    if let Some(sid) = &change.session_id {
                        slot.pending_changes.session(sid.clone());
                    }
                }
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
        owner.store_changed(&[change], false, &[]);
        Ok(())
    }
}

/// TEMP triggers are connection-local, so every writable handle installs them.
pub(crate) fn install_store_change_triggers(db: &Connection) -> Result<()> {
    let lifecycle = [
        "session_participant_facts",
        "session_started_facts",
        "session_terminal_facts",
        "record_ready_facts",
    ]
    .map(|table| {
        format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_change_{table}
             AFTER INSERT ON main.{table}
             BEGIN SELECT {LIFECYCLE}(NEW.session_id); END;"
        )
    })
    .concat();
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
                 session_id,1,0) FROM main.operations WHERE record_id=NEW.operation_record_id; END;"
        )
    })
    .concat();
    db.execute_batch(&format!(
        "{lifecycle}
         {phases}
         CREATE TEMP TRIGGER IF NOT EXISTS connect_change_operation_state
         AFTER UPDATE OF state,revision,cancel_requested,expires_at ON main.operations
         WHEN OLD.state IS NOT NEW.state OR (NEW.session_id IS NOT NULL
            AND NEW.command_type IN ('connection.replace','connection.offer')
            AND (OLD.cancel_requested IS NOT NEW.cancel_requested OR OLD.expires_at IS NOT NEW.expires_at))
         BEGIN SELECT {OPERATION}(NEW.owner_id,NEW.operation_id,NEW.state,NEW.revision,
             NEW.conversation_id,NEW.session_id,0,COALESCE(NEW.command_type IN ('connection.replace','connection.offer'),0)); END;"
    ))
    .map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_coordinator_only_wakes_on_committed_work_not_own_progress_or_unrelated_rows() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE native_stream_operations(id);
                          CREATE TABLE session_codec_batches(id);
                          CREATE TABLE unrelated(id);",
        )
        .unwrap();
        state.register(&db).unwrap();
        let taken = || std::mem::take(&mut state.slot.lock().unwrap().committed_changes);
        db.execute_batch("BEGIN; INSERT INTO session_codec_batches VALUES(1);")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("ROLLBACK; INSERT INTO unrelated VALUES(1);")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch(
            "BEGIN; INSERT INTO native_stream_operations VALUES(1),(2);
                          INSERT INTO session_codec_batches VALUES(2); COMMIT;",
        )
        .unwrap();
        assert_eq!(taken(), vec![StoreChange::NativeStreamWork]);
        db.execute_batch(
            "UPDATE native_stream_operations SET id=3; DELETE FROM session_codec_batches;",
        )
        .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("INSERT INTO session_codec_batches VALUES(4);")
            .unwrap();
        assert_eq!(taken(), vec![StoreChange::NativeStreamWork]);
    }

    #[test]
    fn terminal_record_trigger_is_coalesced_on_commit_and_discarded_on_rollback() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE sessions(id,ended);
            CREATE TABLE session_record_intents(id);
            CREATE TABLE session_records(id);
            CREATE TABLE record_retention_jobs(id);
            CREATE TRIGGER record_end AFTER UPDATE OF ended ON sessions WHEN new.ended=1
            BEGIN INSERT INTO session_record_intents VALUES(new.id); END;
            INSERT INTO sessions VALUES('a',0),('b',0);",
        )
        .unwrap();
        state.register(&db).unwrap();
        let taken = || std::mem::take(&mut state.slot.lock().unwrap().committed_changes);
        db.execute_batch("BEGIN; UPDATE sessions SET ended=1;")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("ROLLBACK; UPDATE sessions SET ended=0;")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("UPDATE sessions SET ended=1;").unwrap();
        assert_eq!(taken(), vec![StoreChange::RecordWork]);
        db.execute_batch(
            "BEGIN; INSERT INTO session_records VALUES('a');
            INSERT INTO record_retention_jobs VALUES('a'); COMMIT;",
        )
        .unwrap();
        assert_eq!(taken(), vec![StoreChange::RecordWork]);
    }

    #[test]
    fn only_committed_states_and_facts_are_announced_and_each_operation_once() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE operations(record_id TEXT PRIMARY KEY,owner_id,operation_id,state,revision,conversation_id,session_id,cancel_requested,expires_at,command_type);
             CREATE TABLE session_participant_facts(session_id);
             CREATE TABLE session_started_facts(session_id);
             CREATE TABLE session_terminal_facts(session_id);
             CREATE TABLE record_ready_facts(session_id);
             CREATE TABLE native_replacement_public_video_phases(operation_record_id);
             CREATE TABLE native_replacement_public_video_bridge(operation_record_id);
             CREATE TABLE native_replacement_public_video_terminals(operation_record_id);
             INSERT INTO operations VALUES('r','me','op','accepted',1,'c','s',0,100,'connection.offer');",
        )
        .unwrap();
        state.register(&db).unwrap();
        install_store_change_triggers(&db).unwrap();
        let taken = || std::mem::take(&mut state.slot.lock().unwrap().committed_changes);

        db.execute_batch(
            "BEGIN; UPDATE operations SET state='preparing',revision=2;
             INSERT INTO session_started_facts VALUES('s'); ROLLBACK;",
        )
        .unwrap();
        db.execute_batch("UPDATE operations SET session_id='s'")
            .unwrap();
        assert_eq!(taken(), vec![], "rolled back or unchanged");

        db.execute_batch(
            "BEGIN; UPDATE operations SET state='committing',revision=2;
             UPDATE operations SET state='completed',revision=3;
             INSERT INTO session_participant_facts VALUES('s');
             INSERT INTO session_started_facts VALUES('s');
             INSERT INTO session_terminal_facts VALUES('s');
             INSERT INTO record_ready_facts VALUES('s'); COMMIT;",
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
                StoreChange::SessionInput("s".into()),
            ]
        );

        // A phase is announced as progress, even when the state also moved.
        db.execute_batch(
            "BEGIN; INSERT INTO native_replacement_public_video_phases VALUES('r');
             UPDATE operations SET state='ready',revision=4; COMMIT;",
        )
        .unwrap();
        let changes = taken();
        let [StoreChange::Operation(change), StoreChange::SessionInput(_)] = &changes[..] else {
            panic!("one announcement: {changes:?}")
        };
        assert!(change.progress && change.state == "ready" && change.revision == 4);
        db.execute_batch("UPDATE operations SET cancel_requested=1")
            .unwrap();
        assert!(
            matches!(&taken()[..],[StoreChange::Operation(c), StoreChange::SessionInput(s)] if c.session_id.as_deref()==Some("s") && s=="s")
        );
    }

    #[test]
    fn coalescing_is_bounded_and_overflow_requests_recovery() {
        let mut pending = Pending::default();
        let mut announced = vec![];
        for _ in 0..=MAX_OPERATIONS {
            pending.session("one".into());
        }
        pending.commit(&mut announced);
        assert_eq!(announced, [StoreChange::SessionInput("one".into())]);
        announced.clear();
        for n in 0..=MAX_OPERATIONS {
            pending.session(n.to_string());
        }
        pending.commit(&mut announced);
        assert_eq!(announced, [StoreChange::RecoverSessions]);
    }
}
