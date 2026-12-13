//! Rust checks shared by the writers. Each writer calls them before its SQL.
use crate::{Error, Result};

/// Longest client text identifier (tenant, principal, URI, provider ref).
pub(crate) const MAX_ID: usize = 256;
/// Longest operation ID, correlation or idempotency key, in bytes.
pub const MAX_KEY_BYTES: usize = 128;
/// Largest stored outcome payload.
pub(crate) const MAX_OUTCOME: usize = 64 * 1024;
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

/// A variable-length binary key: 1 to [`MAX_KEY_BYTES`] bytes.
pub(crate) fn key_bytes(value: &[u8], what: &'static str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_KEY_BYTES {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

pub(crate) fn payload(value: Option<&[u8]>, max: usize, what: &'static str) -> Result<()> {
    if value.is_some_and(|v| v.is_empty() || v.len() > max) {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

pub(crate) fn time(value: i64, what: &'static str) -> Result<()> {
    if value <= 0 {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

/// A key the writer assigned: between 1 and the highest key assigned so far.
pub(crate) fn assigned(key: i64, high: i64, what: &'static str) -> Result<()> {
    if key < 1 || key > high {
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

/// Encode a writer-assigned key as a server-issued external ID: a fixed
/// prefix and the key in lowercase hex. The key is the identity; there is
/// no text column or index behind it.
pub(crate) fn encode(prefix: &str, key: i64) -> String {
    format!("{prefix}{key:x}")
}

pub(crate) fn decode(prefix: &str, text: &str) -> Result<i64> {
    let digits = text
        .strip_prefix(prefix)
        .ok_or(Error::Invalid("external ID prefix"))?;
    if digits.is_empty() || digits.len() > 16 || digits.starts_with('0') {
        return Err(Error::Invalid("external ID"));
    }
    if !digits
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error::Invalid("external ID"));
    }
    let key = i64::from_str_radix(digits, 16).map_err(|_| Error::Invalid("external ID"))?;
    if key < 1 {
        return Err(Error::Invalid("external ID"));
    }
    Ok(key)
}
