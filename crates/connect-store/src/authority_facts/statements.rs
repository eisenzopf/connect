//! One query's result as a state fact. SQLite says which columns a query reads,
//! so any plain query can be remembered until a commit changes one of them. A
//! query that asks SQLite for the time is never remembered; a time passed as a
//! parameter is part of the key.
use connect_protocol::{Error, Result};
use rusqlite::{
    types::{ToSqlOutput, Value, ValueRef},
    Connection, OptionalExtension, Row, ToSql,
};
use std::panic::Location;

/// `query_row(..).optional()`.
#[track_caller]
pub(crate) fn row<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Option<T>> {
    remembered(connection, sql, params, Location::caller(), || {
        connection
            .prepare_cached(sql)
            .and_then(|mut statement| statement.query_row(params, map).optional())
            .map_err(|_| Error::storage())
    })
}

/// `query_row(..)`: finding no row is an error.
#[track_caller]
pub(crate) fn one<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T> {
    row(connection, sql, params, map)?.ok_or_else(Error::storage)
}

/// `query_map(..)`, collected.
#[track_caller]
pub(crate) fn all<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    remembered(connection, sql, params, Location::caller(), || {
        connection
            .prepare_cached(sql)
            .and_then(|mut statement| statement.query_map(params, map)?.collect())
            .map_err(|_| Error::storage())
    })
}

fn remembered<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
    caller: &'static Location<'static>,
    load: impl FnOnce() -> Result<T>,
) -> Result<T> {
    // The place in the source stands for the mapping closure and its type.
    let mut key = vec![
        format!("{}:{}", caller.line(), caller.column()),
        sql.to_owned(),
    ];
    for param in params {
        key.push(text(param)?);
    }
    let key: Vec<&str> = key.iter().map(String::as_str).collect();
    super::read_state(connection, caller.file(), &key, load)
}

/// A parameter as the key names it: values that SQLite tells apart differ.
fn text(param: &dyn ToSql) -> Result<String> {
    let output = param.to_sql().map_err(|_| Error::storage())?;
    let value = match &output {
        ToSqlOutput::Borrowed(value) => *value,
        ToSqlOutput::Owned(value) => ValueRef::from(value),
        _ => return Err(Error::storage()),
    };
    Ok(
        match Value::try_from(value).map_err(|_| Error::storage())? {
            Value::Null => "n".into(),
            Value::Integer(value) => format!("i{value}"),
            Value::Real(value) => format!("r{:x}", value.to_bits()),
            Value::Text(value) => format!("t{value}"),
            Value::Blob(value) => format!("b{value:x?}"),
        },
    )
}
