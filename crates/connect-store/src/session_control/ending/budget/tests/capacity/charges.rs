//! Each Store writer states what its own write changes in the budget. No
//! trigger watches the tables. These checks compare every charge with a
//! direct count of the same rows.
use super::*;
use crate::authority_facts::Interval;
use crate::authority_writer_boundary::{occupancy as charge, State};
use crate::operations::{update_operation, Prior};
use connect_protocol::transitions::OperationState::{self, *};

const STATES: [OperationState; 9] = [
    Accepted,
    Preparing,
    Ready,
    Committing,
    Completed,
    Cancelled,
    Failed,
    Interrupted,
    Unknown,
];

/// Only the columns that the count and the charges read.
const TABLES: &str = "
 CREATE TABLE operations(record_id TEXT PRIMARY KEY,state,ledger_version,cancel_requested);
 CREATE TABLE tasks(state); CREATE TABLE journal(id); CREATE TABLE task_events(id);
 CREATE TABLE task_requests(id); CREATE TABLE messages(body);
 CREATE TABLE native_offer_operations(operation_record_id TEXT PRIMARY KEY,terminal_reserve);
 CREATE TABLE native_replacement_lifetimes(operation_record_id TEXT PRIMARY KEY,resources_json);
 CREATE VIEW native_admission_sources AS
  SELECT operation_record_id,terminal_reserve FROM native_offer_operations UNION ALL
  SELECT operation_record_id,json_array_length(resources_json)+1 FROM native_replacement_lifetimes;
 CREATE TABLE native_stream_operations(operation_record_id TEXT PRIMARY KEY);
 CREATE TABLE native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation,retired);
 CREATE TABLE native_data_writes(disposition); CREATE TABLE native_dtmf_deliveries(disposition);";

/// What is attached to the operation, and so what it promises.
const SOURCES: [&str; 4] = [
    "SELECT 1",
    "INSERT INTO native_offer_operations VALUES('op',3)",
    "INSERT INTO native_replacement_lifetimes VALUES('op','[1,2]')",
    "INSERT INTO native_stream_operations VALUES('op')",
];

struct Rows {
    room: Room,
    c: Connection,
    state: Arc<State>,
}

impl Rows {
    fn new() -> Self {
        let room = Room::new();
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(TABLES).unwrap();
        let state = State::new(&room.store.media_authorization);
        state.register(&c).unwrap();
        Self { room, c, state }
    }

    /// Prepare rows, then require that `write` moves the resident count to
    /// exactly what a fresh count finds, and that a rollback takes it back.
    #[track_caller]
    fn check(&self, name: &str, prepare: &str, write: impl FnOnce(&Connection)) {
        let owner = self.room.store.require_runtime_owner().unwrap();
        let book = owner.facts().session_budget();
        let unit = self.state.enter(&self.c, Some(&owner)).unwrap();
        let interval = Interval::writer(&self.c, Some(&owner), &self.state);
        self.c.execute_batch("BEGIN IMMEDIATE").unwrap();
        self.c.execute_batch(prepare).unwrap();
        book.invalidate_occupancy();
        let before = book.activate(&self.c).unwrap();
        assert_eq!(before, crate::tasks::budget::restore(&self.c).unwrap());
        write(&self.c);
        assert_eq!(
            book.occupancy().unwrap().unwrap(),
            crate::tasks::budget::restore(&self.c).unwrap(),
            "{name}"
        );
        self.c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(book.occupancy().unwrap().unwrap(), before, "{name}: undone");
        unit.finish(&self.room.store, &self.c);
        drop(interval);
    }
}

fn operation(state: OperationState, ledger: u8, cancelled: bool, source: &str) -> String {
    format!(
        "INSERT INTO operations VALUES('op','{}',{ledger},{cancelled}); {source};",
        state.as_str()
    )
}

/// Outside a writer nothing would count the row, so the write is refused.
#[test]
fn a_charge_without_a_writer_is_refused() {
    let rows = Rows::new();
    // A charge of nothing needs no writer.
    charge::journal(&rows.c, 0).unwrap();
    assert_eq!(
        charge::journal(&rows.c, 1).unwrap_err().code,
        "storage-unavailable"
    );
    let boundary = &rows.room.store.authority_writer_boundary;
    let bytes = rows.room.budget().1;
    let refused = boundary.message_body("a stored body").unwrap_err();
    assert_eq!(refused.code, "storage-unavailable");
    assert_eq!(rows.room.budget().1, bytes);
}

/// A body stored outside a writer would go uncounted, so it is refused.
#[test]
fn a_body_without_a_writer_is_refused() {
    let rows = Rows::new();
    let boundary = &rows.room.store.authority_writer_boundary;
    let bytes = rows.room.budget().1;
    let refused = boundary.message_body("a stored body").unwrap_err();
    assert_eq!(refused.code, "storage-unavailable");
    assert_eq!(rows.room.budget().1, bytes);
}

#[test]
fn every_operation_change_charges_exactly_what_a_fresh_count_finds() {
    if !isolated("charges::every_operation_change_charges_exactly_what_a_fresh_count_finds") {
        return;
    }
    let rows = Rows::new();
    let mut checked = 0;
    for source in SOURCES {
        for (ledger, cancelled) in [(0, false), (0, true), (1, false), (1, true)] {
            for from in STATES {
                let prepare = operation(from, ledger, cancelled, source);
                for to in STATES.into_iter().filter(|to| from.permits(*to)) {
                    let name = format!("{source}: {from:?} to {to:?}, {ledger}, {cancelled}");
                    rows.check(&name, &prepare, |c| {
                        let changed = update_operation(
                            c,
                            Prior::state(from),
                            "UPDATE operations SET state=?2 WHERE record_id=?1",
                            ["op", to.as_str()],
                        );
                        assert_eq!(changed.unwrap(), 1);
                    });
                    rows.check(&format!("{name}, cancelling"), &prepare, |c| {
                        let changed = update_operation(
                            c,
                            Prior::both(from, cancelled),
                            "UPDATE operations SET state=?2,cancel_requested=1 WHERE record_id=?1",
                            ["op", to.as_str()],
                        );
                        assert_eq!(changed.unwrap(), 1);
                    });
                    checked += 1;
                }
                rows.check(&format!("{source}: cancel {from:?}"), &prepare, |c| {
                    update_operation(
                        c,
                        Prior::cancelled(cancelled),
                        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
                        ["op"],
                    )
                    .unwrap();
                });
                rows.check("no row matches", &prepare, |c| {
                    let changed = update_operation(
                        c,
                        Prior::state(from),
                        "UPDATE operations SET state='failed' WHERE record_id=?1",
                        ["other"],
                    );
                    assert_eq!(changed.unwrap(), 0);
                });
            }
        }
    }
    assert!(checked > 400, "{checked}");
}

#[test]
fn every_opened_or_retired_row_charges_exactly_what_a_fresh_count_finds() {
    if !isolated("charges::every_opened_or_retired_row_charges_exactly_what_a_fresh_count_finds") {
        return;
    }
    let rows = Rows::new();
    for (state, ledger) in [("accepted", 0), ("accepted", 1), ("completed", 0)] {
        rows.check("open an operation", "", |c| {
            charge::insert_operation(
                c,
                "INSERT INTO operations VALUES('op',?1,?2,0)
                 RETURNING state,ledger_version=1,cancel_requested,0,0",
                rusqlite::params![state, ledger],
            )
            .unwrap()
            .unwrap()
            .unwrap();
        });
    }
    let accepted = operation(Accepted, 1, false, SOURCES[0]);
    rows.check("open an offer", &accepted, |c| {
        c.execute_batch(SOURCES[1]).unwrap();
        charge::offer_opened(c, 3).unwrap();
    });
    rows.check("open a stream", &accepted, |c| {
        c.execute_batch(SOURCES[3]).unwrap();
        charge::stream_opened(c).unwrap();
    });
    for source in &SOURCES[1..3] {
        let completed = operation(Completed, 1, false, source);
        for retired in [false, true] {
            rows.check("open a lifetime", &completed, |c| {
                charge::open_lifetime(c, "op", "line", "epoch", 1, retired).unwrap();
            });
        }
        let live = format!(
            "{completed} INSERT INTO native_connection_lifetimes VALUES('op','line','epoch',1,0);"
        );
        rows.check("retire a lifetime once", &live, |c| {
            for expected in [1, 0] {
                let retired = charge::retire_lifetimes(c, "connection_id=?1", ["line"]);
                assert_eq!(retired.unwrap(), expected);
            }
        });
    }
    rows.check("append and prune", "INSERT INTO journal VALUES(1)", |c| {
        c.execute_batch("INSERT INTO journal VALUES(2),(3)")
            .unwrap();
        charge::journal(c, 2).unwrap();
        c.execute_batch("DELETE FROM journal WHERE id=1").unwrap();
        charge::journal(c, -1).unwrap();
    });
}

/// A charge needs its writer to make it. Require every statement that moves
/// an operation's state or cancellation to run through the charging update.
#[test]
fn no_trigger_counts_rows_and_no_writer_changes_an_operation_uncharged() {
    let room = Room::new();
    let watching: u64 = room
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM temp.sqlite_schema WHERE type='trigger'
             AND (name GLOB 'connect_budget_*' OR sql LIKE '%connect_occupancy%')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(watching, 0);

    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let (mut found, mut uncharged) = (0, Vec::new());
    for (path, production) in crate::source_scan::production(&folder) {
        for (at, statement) in production.match_indices("UPDATE operations SET ") {
            let columns = production[at + statement.len()..]
                .split(" WHERE ")
                .next()
                .unwrap();
            if !columns.split(',').any(|c| {
                matches!(
                    c.split('=').next().unwrap().trim(),
                    "state" | "cancel_requested"
                )
            }) {
                continue;
            }
            found += 1;
            // The call can name a statement chosen just before it.
            let start = production[..at].rfind("fn ").unwrap();
            let call = production[start..at].rfind("update_operation(");
            let near = call.is_some_and(|call| !production[start + call..at].contains("?;"));
            let next = production[at..].split("?;").next().unwrap();
            if !near && !next.contains("update_operation(") {
                uncharged.push(format!("{}: {columns:.60}", path.display()));
            }
        }
    }
    assert!(found > 30, "{found}");
    assert!(uncharged.is_empty(), "{uncharged:#?}");
}
