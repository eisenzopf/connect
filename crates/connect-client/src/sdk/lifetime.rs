//! Why one physical peer ended, kept for calls that arrive after it ended.
use super::{error::Result, Error, ErrorKind, OperationKey};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

#[derive(Default)]
pub(super) struct Lifetime {
    closed: AtomicBool,
    cause: Mutex<Option<ErrorKind>>,
}

impl Lifetime {
    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    /// The first cause stays, except that authority loss replaces a transport
    /// symptom of the same end. It never replaces the caller's own close.
    pub(super) fn record(&self, kind: ErrorKind) {
        let mut cause = self.cause.lock().unwrap_or_else(|p| p.into_inner());
        match *cause {
            None => *cause = Some(kind),
            Some(ErrorKind::Cancelled) => (),
            Some(_) if kind == ErrorKind::Authentication => *cause = Some(kind),
            Some(_) => (),
        }
    }
    pub(super) fn close(&self, kind: ErrorKind) {
        self.record(kind);
        self.closed.store(true, Ordering::Release);
    }
    /// The result of any call that starts after the end: authority loss, the
    /// caller's close, or a lost transport. A local protocol or deadline
    /// failure ended the peer, but is not a failure of the later call.
    fn kind(&self) -> Option<ErrorKind> {
        let cause = *self.cause.lock().unwrap_or_else(|p| p.into_inner());
        cause.map(|kind| match kind {
            ErrorKind::Authentication | ErrorKind::Cancelled => kind,
            _ => ErrorKind::TransportUncertain,
        })
    }
    pub(super) fn error(&self, key: Option<&OperationKey>, submitted: bool) -> Error {
        Error::ended(
            self.kind().unwrap_or(ErrorKind::TransportUncertain),
            key,
            submitted,
        )
    }
    pub(super) fn media_error(&self, submitted: bool) -> Error {
        let kind = self.kind().unwrap_or(ErrorKind::TransportUncertain);
        if kind == ErrorKind::Authentication && !submitted {
            Error::ended(kind, None, false)
        } else {
            Error::media(kind, submitted)
        }
    }
    /// A local inbox reports its own end as Cancelled. Restore the real cause
    /// unless this caller cancelled.
    pub(super) fn explain<T>(&self, result: Result<T>, cancelled: bool) -> Result<T> {
        result.map_err(|error| {
            if error.kind == ErrorKind::Cancelled && !cancelled {
                if let Some(kind) = self.kind() {
                    return Error::ended(kind, error.operation.as_ref(), false);
                }
            }
            error
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{super::Certainty, *};
    use crate::sdk::OperationScope;

    fn key() -> OperationKey {
        OperationKey {
            operation_id: "original".parse().unwrap(),
            command: "conversation.close".into(),
            scope: OperationScope::default(),
        }
    }

    #[test]
    fn authority_loss_refuses_unsent_work_and_keeps_the_sent_mutation_id() {
        let end = Lifetime::default();
        end.close(ErrorKind::TransportUncertain);
        end.record(ErrorKind::Authentication);
        end.record(ErrorKind::Protocol);
        end.record(ErrorKind::Cancelled);
        let key = key();
        for (key, submitted, certainty) in [
            (None, false, Certainty::Refused),
            (None, true, Certainty::Refused),
            (Some(&key), false, Certainty::Refused),
            (Some(&key), true, Certainty::Uncertain),
        ] {
            let error = end.error(key, submitted);
            assert_eq!(error.kind, ErrorKind::Authentication);
            assert_eq!(error.certainty, certainty);
            assert_eq!(error.operation.as_ref(), key);
        }
    }

    #[test]
    fn only_the_callers_close_is_a_cancellation() {
        let lost = Lifetime::default();
        lost.close(ErrorKind::Protocol);
        assert_eq!(lost.error(None, false).kind, ErrorKind::TransportUncertain);
        assert_eq!(
            lost.error(Some(&key()), false).certainty,
            Certainty::NotSubmitted
        );
        let closed = Lifetime::default();
        closed.close(ErrorKind::Cancelled);
        closed.record(ErrorKind::Authentication);
        assert_eq!(closed.error(None, false).kind, ErrorKind::Cancelled);
    }
}
