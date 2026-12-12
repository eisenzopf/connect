//! Fixed SQL text on a hot path is compiled once per connection and reused.
//!
//! `Connection::execute` and `query_row` compile their text on every call.
//! For a statement on a table with many triggers SQLite also compiles every
//! trigger program (and column masks) each time, which costs far more than
//! running it. These run the same single statement from the connection's
//! bounded statement cache instead: same text, same parameters, same result
//! and errors; only compiled SQL is cached, never a row or a grant. SQLite
//! recompiles a cached statement itself after a schema or function change.
use rusqlite::{Connection, Params, Result, Row};

pub(crate) trait CachedSql {
    /// `Connection::execute` from the statement cache.
    fn execute_cached<P: Params>(&self, sql: &str, params: P) -> Result<usize>;
    /// `Connection::query_row` from the statement cache.
    fn query_row_cached<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>;
}

impl CachedSql for Connection {
    fn execute_cached<P: Params>(&self, sql: &str, params: P) -> Result<usize> {
        self.prepare_cached(sql)?.execute(params)
    }
    fn query_row_cached<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        self.prepare_cached(sql)?.query_row(params, f)
    }
}
