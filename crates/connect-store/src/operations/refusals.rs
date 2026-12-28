//! A dial decided against before anything left the server leaves no record:
//! nothing is appended for it and its request ID is decided afresh when it is
//! sent again. An outcome that is unknown at the provider is no such refusal
//! and stays recorded, or a repeat could act a second time.
use super::OperationCommit;
use connect_protocol::Error;

/// Decided from the server's own state: the caller's right for this dial, the
/// form of the request, the conversation and the room for it.
pub(crate) fn before_dialling(e: &Error) -> bool {
    matches!(
        e.code.as_str(),
        "forbidden"
            | "invalid-request"
            | "unsupported-media-profile"
            | "capacity-exceeded"
            | "conversation-closed"
    )
}

/// The answer without a receipt. The caller still checks its authority
/// before it tells this answer.
pub(crate) fn unrecorded(e: Error) -> OperationCommit {
    OperationCommit {
        outcome: Err(e),
        new_receipt: false,
    }
}

#[cfg(test)]
thread_local! {
    static AS_EARLIER_BUILDS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
/// Record a refused dial on this thread as builds did before such refusals
/// left no record, to write the journals those builds left behind.
#[cfg(test)]
pub(crate) fn record_for_test(on: bool) {
    AS_EARLIER_BUILDS.set(on);
}
#[cfg(test)]
pub(crate) fn recorded_for_test() -> bool {
    AS_EARLIER_BUILDS.get()
}
