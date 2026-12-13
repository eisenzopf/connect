//! Rust checks shared by the writers. Each writer calls them before its SQL.
use crate::{Error, Result};

/// Longest identifier any durable row accepts.
pub(crate) const MAX_ID: usize = 256;
/// Largest intent, outcome or observation document.
pub(crate) const MAX_DOCUMENT: usize = 64 * 1024;
/// Largest journal body.
pub(crate) const MAX_BODY: usize = 1024 * 1024;

pub(crate) fn id(value: &str, what: &'static str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_ID || value.chars().any(char::is_control) {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

pub(crate) fn optional_id(value: Option<&str>, what: &'static str) -> Result<()> {
    value.map_or(Ok(()), |value| id(value, what))
}

/// Lowercase names such as `connection.replace` or `sip-initial`.
pub(crate) fn token(value: &str, what: &'static str) -> Result<()> {
    let valid = (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b));
    if !valid {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

/// A SHA-256 digest in lowercase hex.
pub(crate) fn digest(value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error::Invalid("digest"));
    }
    Ok(())
}

pub(crate) fn json(value: Option<&str>, max: usize, what: &'static str) -> Result<()> {
    if let Some(text) = value {
        if text.len() > max || serde_json::from_str::<serde::de::IgnoredAny>(text).is_err() {
            return Err(Error::Invalid(what));
        }
    }
    Ok(())
}

pub(crate) fn time(value: i64, what: &'static str) -> Result<()> {
    if value <= 0 {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

/// Milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(1)
}

pub(crate) fn storage(_: rusqlite::Error) -> Error {
    Error::Storage
}

pub(crate) fn is_unique_violation(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(failure, _)
        if failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
            || failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY)
}

pub(crate) fn to_i64(value: u64, what: &'static str) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Invalid(what))
}
