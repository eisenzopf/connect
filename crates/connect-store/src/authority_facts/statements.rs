//! Reuse compiled SQLite programs. Each call binds its own parameters,
//! steps the statement and maps the result on this connection.
use connect_protocol::{Error, Result};
use rusqlite::{Connection, OptionalExtension, Row, ToSql};
/// `query_row(..).optional()`.
pub(crate) fn row<T>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Option<T>> {
    connection
        .prepare_cached(sql)
        .and_then(|mut statement| statement.query_row(params, map).optional())
        .map_err(|_| Error::storage())
}

/// `query_row(..)`: finding no row is an error.
pub(crate) fn one<T>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T> {
    row(connection, sql, params, map)?.ok_or_else(Error::storage)
}

/// `query_map(..)`, collected.
pub(crate) fn all<T>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    connection
        .prepare_cached(sql)
        .and_then(|mut statement| statement.query_map(params, map)?.collect())
        .map_err(|_| Error::storage())
}
