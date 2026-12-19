//! Media workers retain the distinction between withdrawn authority and
//! infrastructure failure. Intent generations live in the telephone journal.
use connect_protocol::Result;

pub(crate) fn permitted<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if matches!(error.code.as_str(), "forbidden" | "unauthorized") => Ok(None),
        Err(error) => Err(error),
    }
}
