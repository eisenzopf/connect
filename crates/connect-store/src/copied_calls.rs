//! The release of a phone call or SIP leg that another copy of this
//! installation accepted. Both telephone journals ask here, when a person
//! decides and again when the signed decision is read back. Nothing is sent,
//! and the call stays `uncertain`.
use crate::identity::Actor;
use connect_call_settlement::{
    release_copied, Attestation, CopiedCall, CopyRefused, CopyRelease, CopyRequest,
};
use connect_protocol::{transitions::CopiedCallRelease, Error, Result};

fn request(
    credential: &str,
    authorized: bool,
    asked: &CopiedCallRelease,
) -> std::result::Result<CopyRequest, Error> {
    Ok(CopyRequest {
        authorized,
        original_stopped: asked.original_stopped,
        accepted_by_unknown: asked.accepted_by_unknown,
        evidence: Attestation::new(credential, &asked.attestation).map_err(|_| {
            Error::new(
                "invalid-request",
                "The attestation is 1 to 512 bytes of text without control characters",
            )
        })?,
    })
}

/// Decide for the caller. `may_end` is the rule for ending this call: rights
/// that the caller lacks are refused before anything about it is looked at.
pub(crate) fn decide(
    actor: &Actor,
    may_end: bool,
    call: &CopiedCall<'_>,
    this_copy: &str,
    asked: &CopiedCallRelease,
) -> Result<CopyRelease> {
    let authorized =
        may_end && actor.permits("operation.reconcile") && actor.permits("operation.observe");
    if !authorized {
        return Err(Error::forbidden());
    }
    release_copied(
        call,
        this_copy,
        request(&actor.credential_id, authorized, asked)?,
    )
    .map_err(refusal)
}

/// A recorded release must pass the same rule again. The commit was fenced on
/// current rights, which the signed journal entry shows that it had.
pub(crate) fn replay(
    credential: &str,
    call: &CopiedCall<'_>,
    this_copy: &str,
    asked: &CopiedCallRelease,
) -> Result<CopyRelease> {
    release_copied(call, this_copy, request(credential, true, asked)?).map_err(refusal)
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
    }
}
