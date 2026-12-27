//! The release of a phone call or SIP leg that another copy of this
//! installation accepted, and of a SIP leg that a crash of this server left
//! uncertain. The telephone journals ask here, when a person decides and again
//! when the signed decision is read back. Nothing is sent, and the call stays
//! `uncertain`.
use crate::identity::Actor;
use connect_call_settlement::{
    release_copied, release_own, Attestation, CopiedCall, CopyRefused, CopyRelease, CopyRequest,
    OwnLeg, OwnRefused, OwnRequest, Release,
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

fn evidence(credential: &str, asked: &CopiedCallRelease) -> Result<Attestation> {
    Attestation::new(credential, &asked.attestation).map_err(|_| {
        Error::new(
            "invalid-request",
            "The attestation is 1 to 512 bytes of text without control characters",
        )
    })
}

/// Rights to end this call and to settle calls. They are checked before
/// anything about the call is looked at.
fn authorized(actor: &Actor, may_end: bool) -> Result<()> {
    if may_end && actor.permits("operation.reconcile") && actor.permits("operation.observe") {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}

fn request(credential: &str, by: &Decider, asked: &CopiedCallRelease) -> Result<CopyRequest> {
    if asked.without_ring_limit {
        return Err(Error::new(
            "invalid-request",
            "No ring limit applies here, because another server accepted this call; leave out without_ring_limit",
        ));
    }
    Ok(CopyRequest {
        authorized: true,
        original_stopped: asked.original_stopped,
        taken_over: by.taken_over,
        call_over: asked.call_over,
        accepted_by_unknown: asked.accepted_by_unknown,
        evidence: evidence(credential, asked)?,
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
    authorized(actor, may_end)?;
    replay(&actor.credential_id, call, by, asked)
}

/// A recorded release must pass the same rule again. The commit was fenced on
/// current rights, which the signed journal entry shows that it had.
pub(crate) fn replay(
    credential: &str,
    call: &CopiedCall<'_>,
    by: &Decider,
    asked: &CopiedCallRelease,
) -> Result<CopyRelease> {
    release_copied(call, &by.copy, request(credential, by, asked)?).map_err(refusal)
}

/// Decide for the caller on a SIP leg that this server accepted itself.
/// `original_may_run` is a fact of the server that decides, so a decision that
/// was taken stands in later copies too.
pub(crate) fn decide_own(
    actor: &Actor,
    may_end: bool,
    leg: &OwnLeg,
    now: i64,
    original_may_run: bool,
    asked: &CopiedCallRelease,
) -> Result<Release> {
    authorized(actor, may_end)?;
    own(&actor.credential_id, leg, now, original_may_run, asked)
}

/// The same for a recorded release, at the time of its decision.
pub(crate) fn replay_own(
    credential: &str,
    leg: &OwnLeg,
    at: i64,
    asked: &CopiedCallRelease,
) -> Result<Release> {
    own(credential, leg, at, false, asked)
}

fn own(
    credential: &str,
    leg: &OwnLeg,
    now: i64,
    original_may_run: bool,
    asked: &CopiedCallRelease,
) -> Result<Release> {
    release_own(
        leg,
        u64::try_from(now).map_err(|_| Error::storage())?,
        OwnRequest {
            authorized: true,
            original_may_run,
            names_other_server: asked.original_stopped || asked.accepted_by_unknown,
            call_over: asked.call_over,
            without_ring_limit: asked.without_ring_limit,
            evidence: evidence(credential, asked)?,
        },
    )
    .map_err(|refused| match refused {
        OwnRefused::Call(refused) => crate::lost_call_refusal(refused),
        OwnRefused::NamesOtherServer => Error::new(
            "invalid-request",
            "This server dialled the call itself; leave out original_stopped and accepted_by_unknown",
        ),
        OwnRefused::CallMayRun => refusal(CopyRefused::CallMayRun),
    })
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

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
mod tests {
    use super::*;

    fn actor(operations: &[&str]) -> Actor {
        Actor {
            credential_id: "cred".into(),
            identity_id: "person".into(),
            scope: crate::Scope {
                operations: operations.iter().map(|v| (*v).to_owned()).collect(),
                recipients: vec!["*".into()],
            },
            expires_at: i64::MAX,
        }
    }

    /// Both rights and the right to end this call are each needed, for a call
    /// of another copy and for a leg of this server.
    #[test]
    fn a_release_needs_both_rights_and_the_right_to_end_the_call() {
        let copied = CopiedCallRelease {
            attestation: "Nobody is on this call any more".into(),
            original_stopped: true,
            call_over: true,
            accepted_by_unknown: false,
            without_ring_limit: false,
        };
        let own = CopiedCallRelease {
            original_stopped: false,
            without_ring_limit: true,
            ..copied.clone()
        };
        let call = CopiedCall {
            accepted_by: Some("original"),
            uncertain: true,
            released: false,
        };
        let leg = OwnLeg {
            ended_runtime: true,
            uncertain: true,
            sent_at: Some(1),
            released: false,
        };
        let by = Decider {
            copy: "here".into(),
            taken_over: false,
        };
        let answers = |operations: &[&str], may_end: bool| {
            let actor = actor(operations);
            [
                decide(&actor, may_end, &call, &by, &copied).map(drop),
                decide_own(&actor, may_end, &leg, 1_000, false, &own).map(drop),
            ]
            .map(|answer| answer.map_err(|e| e.code))
        };
        let both = ["operation.reconcile", "operation.observe"];
        let forbidden = || Err("forbidden".to_owned());
        assert_eq!(answers(&both, true), [Ok(()), Ok(())]);
        assert_eq!(answers(&both, false), [forbidden(), forbidden()]);
        assert_eq!(answers(&both[..1], true), [forbidden(), forbidden()]);
        assert_eq!(answers(&both[1..], true), [forbidden(), forbidden()]);
    }
}
