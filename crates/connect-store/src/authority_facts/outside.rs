//! The version of the whole database, for a reader that keeps what it derived.
//!
//! The installation lock keeps other servers out, and commits here are counted
//! in memory. A tool that ignores the lock still has to append to or restart
//! the write-ahead log, which changes that file's time or size. So while the
//! count, the time and the size all stay the same, nothing was committed, and
//! no query is needed to know it.
use super::ACTIVE;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::time::{Duration, SystemTime};

/// File times can be as coarse as one kernel tick. A log written this recently
/// could be written again without a new time.
const TICK: Duration = Duration::from_millis(12);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Version {
    /// Commits here, and when the log was last written and how long it is.
    Known(u64, SystemTime, u64),
    /// SQLite's own counters for this connection: data and schema.
    Counted(i64, i64),
}

/// The version this connection reads now, and whether a write from outside
/// could still hide behind the same file time. A kept value is read again once
/// that has passed, so such a write is noticed within `TICK`.
pub(crate) fn version(connection: &Connection) -> Result<(Version, bool)> {
    if let Some(known) = known(connection) {
        return Ok(known);
    }
    let read = |sql| -> Result<i64> {
        connection
            .prepare_cached(sql)
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .map_err(|_| Error::storage())
    };
    Ok((
        Version::Counted(read("PRAGMA data_version")?, read("PRAGMA schema_version")?),
        false,
    ))
}

/// None inside a transaction, while a commit is in progress, for a connection
/// without an owner, and without a write-ahead log.
fn known(connection: &Connection) -> Option<(Version, bool)> {
    if !connection.is_autocommit() {
        return None;
    }
    let tag = connection as *const Connection as usize;
    let commits = ACTIVE
        .try_with(|active| {
            let active = active.borrow();
            let entry = active.iter().rev().find(|e| e.connection == tag)?;
            entry.owner.facts().commits()
        })
        .ok()??;
    let path = connection.path().filter(|path| !path.is_empty())?;
    let log = std::fs::metadata(format!("{path}-wal")).ok()?;
    let written = log.modified().ok()?;
    let recent = written.elapsed().map_or(true, |age| age <= TICK);
    Some((Version::Known(commits, written, log.len()), recent))
}
