//! Why one native offer ended, in the words of the public problem table.
//!
//! Only a person, device or connection without the right to the offer is told
//! "forbidden". A full, late, ended or busy exchange says so, because a
//! client can act on it. All of it is said only while the offer's own
//! permission still stands.
use super::*;
use rvoip_core::orchestrator::peer_native::PeerNativeError;
use rvoip_uctp::v2::{auth_dispatch::DispatchError, native_negotiation::NativeOfferError};

/// The one busy code that [`Runtime::native_preflight`] waits for.
fn busy() -> Error {
    Error::new("authority-busy", "Native offer resources are in use")
}

pub(super) fn closed() -> Error {
    Error::new("closed", "Native offer exchange has ended")
}

fn full() -> Error {
    Error::new("capacity-exceeded", "Native offer capacity is exhausted")
}

pub(super) fn expired() -> Error {
    Error::new("expired", "Native offer deadline elapsed")
}

pub(super) fn of(error: NativeOfferError) -> Error {
    match error {
        NativeOfferError::NotReady
        | NativeOfferError::NegotiationBusy
        | NativeOfferError::Dispatch(
            DispatchError::AuthorityBusy | DispatchError::StorageUnavailable,
        ) => busy(),
        NativeOfferError::Dispatch(
            DispatchError::AuthorityUnavailable | DispatchError::ReplayUnavailable,
        ) => Error::new(
            "authority-unavailable",
            "Native offer authority is unavailable",
        ),
        NativeOfferError::Capacity
        | NativeOfferError::Dispatch(DispatchError::Capacity | DispatchError::ReplayCapacity) => {
            full()
        }
        NativeOfferError::Conflict | NativeOfferError::RevisionConflict { .. } => {
            Error::new("conflict", "Native offer conflicts with current media")
        }
        NativeOfferError::Unsupported | NativeOfferError::Dispatch(DispatchError::Unsupported) => {
            Error::new(
                "unsupported-media-profile",
                "No matching native media profile",
            )
        }
        NativeOfferError::Deadline => expired(),
        // A cancelled operation is answered by the worker that saw the
        // cancellation. What arrives here is the end of the route itself.
        NativeOfferError::Cancelled
        | NativeOfferError::Dispatch(DispatchError::Closed | DispatchError::SubmissionUnknown) => {
            closed()
        }
        NativeOfferError::Invalid
        | NativeOfferError::Confirmation
        | NativeOfferError::Dispatch(DispatchError::ReplyMismatch | DispatchError::Wire(_)) => {
            Error::new(
                "invalid-request",
                "Native offer confirmation does not match its preparation",
            )
        }
        NativeOfferError::CleanupUnconfirmed => Error::new(
            "reconciliation-required",
            "Native offer resources are not confirmed released",
        ),
        // These deny the caller, its scope or its signature.
        NativeOfferError::Scope | NativeOfferError::Authority | NativeOfferError::Dispatch(_) => {
            Error::forbidden()
        }
    }
}

pub(super) fn of_admission(
    error: rvoip_core::orchestrator::participant_control::ParticipantControlError,
) -> Error {
    use rvoip_core::{
        orchestrator::participant_control::ParticipantControlError as Control,
        participant_transitions::ParticipantTransitionError as Transition,
    };
    match error {
        Control::Media(error) => of(error.into()),
        Control::Deadline => expired(),
        Control::Cancelled | Control::Transition(Transition::Ended) => closed(),
        Control::Transition(Transition::Conflict) => {
            Error::new("conflict", "Concurrent native admission did not settle")
        }
        Control::Transition(Transition::Capacity) => full(),
        Control::Transition(Transition::NotReady) => busy(),
        Control::Transition(
            Transition::Invalid | Transition::Inactive | Transition::OwnerMismatch,
        )
        | Control::Core(_)
        | Control::Unsupported
        | Control::Authority => Error::forbidden(),
    }
}

pub(super) fn of_engine(error: PeerNativeError) -> Error {
    match error {
        PeerNativeError::Closed => closed(),
        PeerNativeError::Conflict => Error::new("conflict", "Native connection conflicts"),
        PeerNativeError::Unsupported => Error::new(
            "unsupported-media-profile",
            "No matching physical media transport",
        ),
        PeerNativeError::Capacity => full(),
        PeerNativeError::Authority | PeerNativeError::Adapter => Error::forbidden(),
    }
}

impl attempt::Attempt {
    /// Say why an exchange ended only to somebody who may still make this
    /// offer. Time that ran out ends the exchange in many places at once, each
    /// with a word of its own, and it also ends the permission. It says
    /// nothing about a right, so the clock comes first.
    ///
    /// Several causes share one public word. Only the log keeps them apart.
    pub(super) fn tell<E: std::fmt::Debug>(
        &self,
        cause: E,
        reason: impl FnOnce(E) -> Error,
        deadline: Instant,
    ) -> Error {
        let late = Instant::now() >= deadline;
        let permitted = match self {
            Self::Session(offer) => offer.lease.current(),
            Self::Private(_) => false,
        };
        tracing::debug!(
            ?cause,
            permitted,
            late,
            private = matches!(self, Self::Private(_)),
            "Native offer step failed"
        );
        match self {
            Self::Private(_) => Error::forbidden(),
            Self::Session(_) if late => expired(),
            Self::Session(_) if permitted => reason(cause),
            Self::Session(_) => Error::forbidden(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_right_is_told_as_forbidden() {
        use DispatchError as D;
        use NativeOfferError as N;
        for (error, code) in [
            (N::NotReady, "authority-busy"),
            (N::NegotiationBusy, "authority-busy"),
            (N::Dispatch(D::AuthorityBusy), "authority-busy"),
            (N::Dispatch(D::StorageUnavailable), "authority-busy"),
            (
                N::Dispatch(D::AuthorityUnavailable),
                "authority-unavailable",
            ),
            (N::Capacity, "capacity-exceeded"),
            (N::Dispatch(D::Capacity), "capacity-exceeded"),
            (N::Conflict, "conflict"),
            (N::Deadline, "expired"),
            (N::Cancelled, "closed"),
            (N::Dispatch(D::Closed), "closed"),
            (N::Dispatch(D::SubmissionUnknown), "closed"),
            (N::Unsupported, "unsupported-media-profile"),
            (N::Confirmation, "invalid-request"),
            (N::Dispatch(D::ReplyMismatch), "invalid-request"),
            (N::CleanupUnconfirmed, "reconciliation-required"),
            (N::Scope, "forbidden"),
            (N::Authority, "forbidden"),
            (N::Dispatch(D::Authority), "forbidden"),
            (N::Dispatch(D::ScopeDenied), "forbidden"),
            (N::Dispatch(D::Signature), "forbidden"),
            (N::Dispatch(D::Replay), "forbidden"),
        ] {
            assert_eq!(of(error).code, code, "{error:?}");
        }
    }
}
