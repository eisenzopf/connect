//! A different request can win the writer while this one is still waiting
//! for authority. Recover only the named original after that race.
use super::Observation;
use crate::canonical_runtime::Runtime;
use crate::session_runtime::{
    durable_sink::OperationKey, replace::observation::RuntimeObservation,
};
use connect_protocol::{Error, Result};

pub(crate) enum Input<T> {
    Replay(Box<Observation>),
    Fresh(T),
}

pub(crate) fn admit<T>(
    runtime: &Runtime,
    key: &OperationKey,
    sid: &str,
    acquire: impl FnOnce() -> Result<T>,
) -> Result<Input<T>> {
    let owner = runtime.replacer.get().ok_or_else(Error::storage)?;
    let prior = || match owner.classify_operation(key)? {
        Some(RuntimeObservation::SessionEnd(end)) => Ok(Some(end)),
        Some(_) => Err(Error::forbidden()),
        None => Ok(None),
    };
    if let Some(end) = prior()? {
        return Ok(Input::Replay(end));
    }
    let error = match acquire() {
        Ok(guard) => match runtime.require_open_session_turn(sid) {
            Ok(()) => return Ok(Input::Fresh(guard)),
            Err(error) => error,
        },
        Err(error) => error,
    };
    // The live guard has gone away. Never wait for an original read while
    // retaining a competing writer, or return that read as authority.
    prior()?.map(Input::Replay).ok_or(error)
}
