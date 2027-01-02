//! Committed-change hints, so background work waits instead of polling.
//!
//! TEMP triggers on the writer collect a change with the statement that made
//! it, at no extra read. They are announced after COMMIT, when the SQL Unit
//! ends. Restore operation notices on savepoint rollback. Receivers recheck
//! current authority and state. Never discard a final operation wake.
use super::*;

const OPERATION: &str = "connect_store_operation_state_v1";
const LIFECYCLE: &str = "connect_store_session_lifecycle_v1";
const MAX_OPERATIONS: usize = 256;
const VIDEO_TABLES: [&str; 3] = [
    "native_replacement_public_video_phases",
    "native_replacement_public_video_bridge",
    "native_replacement_public_video_terminals",
];
type VideoOrigin = (&'static str, i64);
type Progress = std::collections::BTreeMap<String, VideoOrigin>;

/// A rollback hook cannot distinguish a commit veto from a later rollback
/// in the same SQL unit. Only those ambiguous candidates need confirmation.
#[derive(Default)]
pub(super) struct Uncertain(Vec<(OperationStateChange, Option<VideoOrigin>)>);

impl Uncertain {
    fn persisted(
        db: &Connection,
        op: &OperationStateChange,
        video: Option<VideoOrigin>,
    ) -> rusqlite::Result<bool> {
        let matched = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE record_id=?1 AND owner_id=?2
                    AND operation_id=?3 AND state=?4 AND revision=?5
                    AND conversation_id IS ?6 AND session_id IS ?7)",
            rusqlite::params![
                op.record_id,
                op.owner_id,
                op.operation_id,
                op.state,
                op.revision,
                op.conversation_id,
                op.session_id
            ],
            |r| r.get::<_, bool>(0),
        )?;
        if let (true, Some((table, row))) = (matched, video) {
            return db.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE operation_record_id=?1 AND rowid=?2)"),
                rusqlite::params![op.record_id, row], |r| r.get::<_, bool>(0),
            );
        }
        Ok(matched)
    }

    pub(super) fn resolve(self, db: Option<&Connection>, changes: &mut Vec<StoreChange>) {
        if db.is_none() {
            // Failed transaction cleanup can also leave the final proposed
            // change in the ordinary vector without running a rollback hook.
            for change in changes.iter_mut() {
                if let StoreChange::Operation(op) = change {
                    *change = StoreChange::OperationLost(op.clone());
                }
            }
        }
        for (op, video) in self.0 {
            match db.and_then(|db| Self::persisted(db, &op, video).ok()) {
                Some(true) => changes.push(StoreChange::Operation(op)),
                Some(false) => {}
                None => changes.push(StoreChange::OperationLost(op)),
            }
        }
    }
}

pub(crate) struct OperationMark {
    journal: connect_durable::JournalMark,
    journal_owner_keys: BTreeSet<established::Key>,
    journal_appended: bool,
    established_changes: BTreeSet<established::Key>,
    occupancy: crate::session_control::ending::budget::occupancy::Delta,
    physical: usize,
    operations: std::collections::BTreeMap<String, OperationStateChange>,
    progress: Progress,
}

/// One committed operation state. Routing facts only; it grants nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationStateChange {
    pub owner_id: String,
    pub operation_id: String,
    pub record_id: String,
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
    /// Ephemeral bytes now expire at this second, before any other.
    PayloadExpiry(i64),
    /// A native stream attempt changed its recovery needs. The coordinator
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
    /// Unconfirmed candidate. Use its identity only to invalidate the exact
    /// wait. Its state and revision must never be published to a peer.
    OperationLost(OperationStateChange),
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
    /// The journal has something new to read. Unlike `committed`, a read
    /// never causes this.
    fn journal_grew(&self) {}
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
    operations: std::collections::BTreeMap<String, OperationStateChange>,
    progress: Progress,
    proposed: std::ops::Range<usize>,
    proposed_progress: Progress,
    uncertain: Uncertain,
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
        self.progress.clear();
        self.sessions.clear();
        self.recover_sessions = false;
        self.session_authority = false;
    }
    pub(super) fn rollback(&mut self, committed: &mut Vec<StoreChange>) {
        self.clear();
        let range = std::mem::take(&mut self.proposed);
        if range.end <= committed.len() {
            for notice in committed.drain(range) {
                if let StoreChange::Operation(op) = notice {
                    let evidence = self.proposed_progress.remove(&op.record_id);
                    self.uncertain.0.push((op, evidence));
                }
            }
        }
        self.proposed_progress.clear();
    }
    pub(super) fn finish(&mut self) -> Uncertain {
        self.proposed = 0..0;
        self.proposed_progress.clear();
        std::mem::take(&mut self.uncertain)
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
        // One wake per original in this transaction. The transport has its
        // own bounded queue. Dropping a large commit here would strand
        // readers before the transport can apply its per-reader fallback.
        let first = committed.len();
        committed.extend(
            std::mem::take(&mut self.operations)
                .into_values()
                .map(StoreChange::Operation),
        );
        self.proposed = first..committed.len();
        self.proposed_progress = std::mem::take(&mut self.progress);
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
    /// SQLite does not run the transaction rollback hook for ROLLBACK TO.
    pub(crate) fn operation_mark(&self) -> Result<OperationMark> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        slot.journal_owner_changes.next_transaction();
        Ok(OperationMark {
            journal_owner_keys: slot.journal_owner_changes.staged.clone(),
            journal_appended: slot.journal_owner_changes.appended,
            established_changes: slot.established_changes.clone(),
            journal: slot
                .journal_order()
                .map(|order| order.mark(slot.connection))
                .transpose()
                .map_err(|_| Error::storage())?
                .unwrap_or_default(),
            occupancy: slot.occupancy.pending,
            physical: slot.occupancy.physical.len(),
            operations: slot.pending_changes.operations.clone(),
            progress: slot.pending_changes.progress.clone(),
        })
    }

    pub(crate) fn restore_operations(&self, mark: OperationMark) -> Result<()> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if let Some(order) = slot.journal_order() {
            order
                .rewind(slot.connection, mark.journal)
                .map_err(|_| Error::storage())?;
        }
        slot.restore_debit(mark.occupancy)?;
        slot.restore_physical(mark.physical)?;
        slot.journal_owner_changes.staged = mark.journal_owner_keys;
        slot.journal_owner_changes.appended = mark.journal_appended;
        slot.established_changes = mark.established_changes;
        slot.pending_changes.operations = mark.operations;
        slot.pending_changes.progress = mark.progress;
        Ok(())
    }

    pub(crate) fn movement_notice(&self, change: OperationStateChange) -> Result<()> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active || slot.failed || !slot.owner.as_ref().is_some_and(|o| o.current()) {
            return Err(Error::forbidden());
        }
        let pending = &mut slot.pending_changes;
        if let Some(sid) = &change.session_id {
            pending.session(sid.clone());
        }
        pending.operations.insert(change.record_id.clone(), change);
        Ok(())
    }

    /// Called with the installation write transaction open. Both signals
    /// are coalesced by the normal commit hook and discarded on rollback.
    pub(crate) fn record_notice(&self, session: &str, ready: bool) -> Result<()> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        let pending = &mut slot.pending_changes;
        pending.records = true;
        if ready {
            pending.lifecycle = true;
            pending.session(session.into());
        }
        Ok(())
    }

    pub(crate) fn schedule_session(&self, sid: &str) -> Result<()> {
        self.slot
            .lock()
            .map_err(|_| Error::storage())?
            .pending_changes
            .session(sid.to_owned());
        Ok(())
    }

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
                    && table == "native_stream_operations";
                let historical = matches!(table, "operations" | "session_record_intents");
                let appended = action == rusqlite::hooks::Action::SQLITE_INSERT
                    && table == "durable_journal_facts";
                if records || native || historical || appended {
                    if let Ok(mut slot) = state.slot.lock() {
                        if appended {
                            slot.journal_owner_changes.next_transaction();
                            slot.journal_owner_changes.appended = true;
                        }
                        if historical {
                            if let Some(writer) =
                                slot.owner.as_ref().and_then(|o| o.session_writer.get())
                            {
                                writer.snapshot_history.ordinary_write(table);
                            }
                        }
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
        db.create_scalar_function(OPERATION, 10, FunctionFlags::SQLITE_UTF8, move |row| {
            let mut change = OperationStateChange {
                owner_id: row.get(0)?,
                operation_id: row.get(1)?,
                record_id: row.get(8)?,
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
                if change.progress {
                    let table = *VIDEO_TABLES
                        .get(row.get::<usize>(6)?.wrapping_sub(1))
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    slot.pending_changes
                        .progress
                        .insert(change.record_id.clone(), (table, row.get(9)?));
                }
                let pending = &mut slot.pending_changes.operations;
                // Several statements may move one operation in a transaction.
                // Only its last state is worth announcing.
                if let Some(old) = pending.get(&change.record_id) {
                    change.progress |= old.progress;
                }
                pending.insert(change.record_id.clone(), change);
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
    // The runtime publishes Session lifecycle hints directly from its
    // receipt lane. This writer owns only the separate record-ready event.
    // A signed video phase is written once and never changed. The client reads it
    // through the operation, whose own state stays `preparing` throughout.
    let phases = VIDEO_TABLES.iter().enumerate().map(|(index, table)| {
        let source = index + 1;
        format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_change_{table}
             AFTER INSERT ON main.{table}
             BEGIN SELECT {OPERATION}(owner_id,operation_id,state,revision,conversation_id,
                 session_id,{source},0,record_id,NEW.rowid) FROM main.operations WHERE record_id=NEW.operation_record_id; END;"
        )
    })
    .collect::<String>();
    db.execute_batch(&format!(
        "CREATE TEMP TRIGGER IF NOT EXISTS connect_change_record_ready_facts
         AFTER INSERT ON main.record_ready_facts
         BEGIN SELECT {LIFECYCLE}(NEW.session_id); END;
         {phases}
         CREATE TEMP TRIGGER IF NOT EXISTS connect_change_operation_state
         AFTER UPDATE OF state,revision,cancel_requested,expires_at ON main.operations
         WHEN OLD.state IS NOT NEW.state OR (NEW.session_id IS NOT NULL
            AND NEW.command_type IN ('connection.replace','connection.offer')
            AND (OLD.cancel_requested IS NOT NEW.cancel_requested OR OLD.expires_at IS NOT NEW.expires_at))
         BEGIN SELECT {OPERATION}(NEW.owner_id,NEW.operation_id,NEW.state,NEW.revision,
             NEW.conversation_id,NEW.session_id,0,COALESCE(NEW.command_type IN ('connection.replace','connection.offer'),0),NEW.record_id,NULL); END;"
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
                          CREATE TABLE unrelated(id);",
        )
        .unwrap();
        state.register(&db).unwrap();
        let taken = || std::mem::take(&mut state.slot.lock().unwrap().committed_changes);
        db.execute_batch("BEGIN; INSERT INTO native_stream_operations VALUES(1);")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("ROLLBACK; INSERT INTO unrelated VALUES(1);")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("BEGIN; INSERT INTO native_stream_operations VALUES(1),(2); COMMIT;")
            .unwrap();
        assert_eq!(taken(), vec![StoreChange::NativeStreamWork]);
        db.execute_batch("UPDATE native_stream_operations SET id=3; DELETE FROM unrelated;")
            .unwrap();
        assert!(taken().is_empty());
        // The retired codec queue is no longer a source of wakes. The
        // transition writer explicitly schedules a changed lease deadline.
        db.execute_batch("BEGIN; UPDATE native_stream_operations SET id=4;")
            .unwrap();
        state.schedule_native_recovery().unwrap();
        assert!(taken().is_empty());
        db.execute_batch("ROLLBACK; INSERT INTO unrelated VALUES(3);")
            .unwrap();
        assert!(taken().is_empty());
        db.execute_batch("BEGIN; UPDATE native_stream_operations SET id=5;")
            .unwrap();
        state.schedule_native_recovery().unwrap();
        state.schedule_native_recovery().unwrap();
        db.execute_batch("COMMIT;").unwrap();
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

    fn operation_db(state: &Arc<State>) -> Connection {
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
        db
    }

    #[test]
    fn journal_owner_keys_survive_an_empty_later_rollback_after_append() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE durable_journal_facts(seq INTEGER PRIMARY KEY)")
            .unwrap();
        state.register(&db).unwrap();
        let key = established::Key::new("credential", "candidate", None);
        for (end, expected) in [("ROLLBACK", false), ("COMMIT", true)] {
            db.execute_batch("BEGIN IMMEDIATE; INSERT INTO durable_journal_facts DEFAULT VALUES")
                .unwrap();
            {
                let mut slot = state.slot.lock().unwrap();
                slot.established_changes.insert(key.clone());
                slot.journal_owner_changes.staged.insert(key.clone());
            }
            db.execute_batch(end).unwrap();
            db.execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
            let mut slot = state.slot.lock().unwrap();
            assert_eq!(slot.journal_owner_changes.finish().contains(&key), expected);
        }
    }

    #[test]
    fn veto_and_savepoint_restore_only_committed_operation_notices() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = operation_db(&state);
        let take = || {
            let mut slot = state.slot.lock().unwrap();
            let uncertain = slot.pending_changes.finish();
            let mut changes = std::mem::take(&mut slot.committed_changes);
            drop(slot);
            uncertain.resolve(Some(&db), &mut changes);
            changes
                .into_iter()
                .filter_map(|c| match c {
                    StoreChange::Operation(change) => Some(change),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        db.execute_batch("BEGIN; UPDATE operations SET state='committing',revision=2;")
            .unwrap();
        let mark = state.operation_mark().unwrap();
        db.execute_batch(
            "SAVEPOINT child;
            UPDATE operations SET state='completed',revision=3;
            INSERT INTO native_replacement_public_video_phases VALUES('r');
            ROLLBACK TO child; RELEASE child;",
        )
        .unwrap();
        state.restore_operations(mark).unwrap();
        db.execute_batch("COMMIT;").unwrap();
        let committed = take();
        assert!(
            matches!(&committed[..], [c] if c.state=="committing" && c.revision==2 && !c.progress)
        );
        let candidate = committed[0].clone();
        let broken = Connection::open_in_memory().unwrap();
        for connection in [None, Some(&broken)] {
            let mut changes = vec![];
            Uncertain(vec![(candidate.clone(), None)]).resolve(connection, &mut changes);
            assert_eq!(changes, [StoreChange::OperationLost(candidate.clone())]);
        }
        let mut dirty = vec![
            StoreChange::Operation(candidate.clone()),
            StoreChange::RecordWork,
        ];
        Uncertain::default().resolve(None, &mut dirty);
        assert_eq!(
            dirty,
            [
                StoreChange::OperationLost(candidate),
                StoreChange::RecordWork
            ]
        );

        // A veto after promotion triggers SQLite's rollback hook. Neither a
        // terminal update nor progress at an unchanged revision may escape.
        let boundary = state.clone();
        db.commit_hook(Some(move || {
            assert!(!boundary.before_commit());
            true
        }));
        for sql in [
            "UPDATE operations SET state='completed',revision=3",
            "INSERT INTO native_replacement_public_video_bridge VALUES('r')",
        ] {
            assert!(db.execute_batch(sql).is_err());
            assert!(take().is_empty());
        }
        let boundary = state.clone();
        db.commit_hook(Some(move || boundary.before_commit()));
        // A later rollback in this same unit cannot erase an earlier commit.
        db.execute_batch(
            "INSERT INTO native_replacement_public_video_terminals VALUES('r');
            BEGIN; UPDATE operations SET state='failed',revision=3; ROLLBACK;",
        )
        .unwrap();
        assert!(matches!(&take()[..], [c] if c.state=="committing" && c.revision==2 && c.progress));
    }

    #[test]
    fn only_committed_states_and_facts_are_announced_and_each_operation_once() {
        let registry = crate::media_authorization::Registry::new(|_| Ok(()));
        let state = State::new(&registry);
        let db = operation_db(&state);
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
                    record_id: "r".into(),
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

    #[test]
    fn large_operation_commits_keep_each_original_and_rollback_discards_them() {
        let mut pending = Pending::default();
        let mut committed = Vec::new();
        for rollback in [true, false] {
            for i in 0..=MAX_OPERATIONS {
                pending.operations.insert(
                    i.to_string(),
                    OperationStateChange {
                        owner_id: "me".into(),
                        operation_id: format!("op_{i}"),
                        record_id: i.to_string(),
                        state: "completed".into(),
                        revision: 2,
                        conversation_id: None,
                        session_id: None,
                        progress: false,
                    },
                );
            }
            if rollback {
                pending.clear();
            }
            pending.commit(&mut committed);
            pending.commit(&mut committed);
            if rollback {
                assert!(committed.is_empty());
            }
        }
        assert_eq!(committed.len(), MAX_OPERATIONS + 1);
        assert!(committed.iter().any(
            |c| matches!(c, StoreChange::Operation(o) if o.record_id == MAX_OPERATIONS.to_string())
        ));
    }
}
