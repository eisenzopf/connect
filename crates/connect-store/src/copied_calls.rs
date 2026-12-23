//! The release of a phone call or SIP leg that another copy of this
//! installation accepted. Both telephone journals ask here, when a person
//! decides and again when the signed decision is read back. Nothing is sent,
//! and the call stays `uncertain`.
use crate::identity::Actor;
use connect_call_settlement::{
    release_copied, Attestation, CopiedCall, CopyRefused, CopyRelease, CopyRequest,
};
use connect_protocol::{
    transitions::{CallCustody, CopiedCallRelease},
    Error, Result,
};
use serde::{Deserialize, Serialize};

/// The installation copy that decides, never the one that accepted the call.
/// The signed decision keeps it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decider {
    pub copy: String,
    /// An operator recorded for this copy that the original is stopped.
    pub taken_over: bool,
}

fn request(
    credential: &str,
    authorized: bool,
    by: &Decider,
    asked: &CopiedCallRelease,
) -> std::result::Result<CopyRequest, Error> {
    Ok(CopyRequest {
        authorized,
        original_stopped: asked.original_stopped,
        taken_over: by.taken_over,
        call_over: asked.call_over,
        accepted_by_unknown: asked.accepted_by_unknown,
        evidence: Attestation::new(credential, &asked.attestation).map_err(|_| {
            Error::new(
                "invalid-request",
                "The attestation is 1 to 512 bytes of text without control characters",
            )
        })?,
    })
}

/// What a status read shows of an uncertain call.
pub(crate) fn shown(uncertain: bool, held: bool) -> Option<CallCustody> {
    uncertain.then_some(if held {
        CallCustody::Held
    } else {
        CallCustody::Released
    })
}

/// Decide for the caller. `may_end` is the rule for ending this call: rights
/// that the caller lacks are refused before anything about it is looked at.
pub(crate) fn decide(
    actor: &Actor,
    may_end: bool,
    call: &CopiedCall<'_>,
    by: &Decider,
    asked: &CopiedCallRelease,
) -> Result<CopyRelease> {
    let authorized =
        may_end && actor.permits("operation.reconcile") && actor.permits("operation.observe");
    if !authorized {
        return Err(Error::forbidden());
    }
    release_copied(
        call,
        &by.copy,
        request(&actor.credential_id, authorized, by, asked)?,
    )
    .map_err(refusal)
}

/// A recorded release must pass the same rule again. The commit was fenced on
/// current rights, which the signed journal entry shows that it had.
pub(crate) fn replay(
    credential: &str,
    call: &CopiedCall<'_>,
    by: &Decider,
    asked: &CopiedCallRelease,
) -> Result<CopyRelease> {
    release_copied(call, &by.copy, request(credential, true, by, asked)?).map_err(refusal)
}

fn refusal(refused: CopyRefused) -> Error {
    match refused {
        CopyRefused::Forbidden => Error::forbidden(),
        CopyRefused::IdentityInDoubt => Error::new(
            "reconciliation-required",
            "This call does not say which server accepted it. If no server that may have accepted it still has the call, send accepted_by_unknown",
        ),
        CopyRefused::AcceptedByKnown => Error::new(
            "invalid-request",
            "This call says which server accepted it; leave out accepted_by_unknown",
        ),
        CopyRefused::AcceptedHere => Error::new(
            "reconciliation-required",
            "This server accepted the call itself, so it is not one from a restored backup",
        ),
        CopyRefused::NotUncertain => Error::new(
            "reconciliation-required",
            "Only an uncertain call that the provider cannot report on can be released this way",
        ),
        CopyRefused::AlreadyReleased => Error::new("conflict", "This call was already released"),
        CopyRefused::OriginalNotStopped => Error::new(
            "reconciliation-required",
            "Confirm that the original server is stopped or no longer has the call",
        ),
        CopyRefused::CallMayRun => Error::new(
            "reconciliation-required",
            "Confirm that the call has ended or that its phone can no longer ring; the carrier may still have it",
        ),
    }
}
