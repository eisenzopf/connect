//! ORCH-MEMBER / YAML-211..215 for the credential that holds a published
//! Connection. The Session registry owns the state: a Connection is bound
//! while it is registered. Each caller applies the one change its row allows
//! under the lock of that Session.
use connect_orchestration::{
    typed::{
        binding_lease::{step, BindingLease, Event, GuardValues, State},
        Refusal,
    },
    Effect,
};
use connect_protocol::{Error, Result};

/// What the registry knows about one signer.
#[derive(Clone, Copy)]
pub(super) struct Credential {
    pub(super) epoch: u64,
    /// Unix seconds.
    pub(super) until: i64,
    pub(super) revoked: bool,
}

fn seconds(at: i64) -> Option<u64> {
    at.try_into().ok()
}

/// What the chart asks for beside the new state, and who does it.
///
/// - `ArmLeaseTimer`: the signer's deadline is part of its credential witness.
///   Every read of the Connection checks it. A consumer that has to wake at
///   the deadline arms its own wait (`RuntimeCredentialWitness::deadline`).
/// - `FenceBindingHolders`: the same witness refuses every holder from the
///   moment of the revocation or the deadline. The registry then withdraws the
///   readers of the Session when it removes the Connection.
/// - `NotifyMembershipFact`: the registry's `SessionInput` change, sent after
///   the removal. It goes out for every cause, not only for a revocation.
fn effects(event: Event) -> &'static [Effect] {
    match event {
        Event::BindingBind | Event::BindingRefresh => &[Effect::ExecutorArmLeaseTimer],
        Event::BindingRevoke => &[
            Effect::AuthorityFenceBindingHolders,
            Effect::NotifyMembershipFact,
        ],
        Event::BindingLeaseExpiry => &[Effect::AuthorityFenceBindingHolders],
        _ => &[],
    }
}

fn decide(bound: bool, event: Event, guards: &GuardValues) -> std::result::Result<(), Refusal> {
    let lease = |bound| {
        if bound {
            BindingLease::Bound
        } else {
            BindingLease::Absent
        }
    };
    let state = State {
        binding_lease: lease(bound),
    };
    let (next, row) = step(state, event, guards)?;
    // The caller applies a fixed change. Refuse a row that asks for another.
    let holds = matches!(event, Event::BindingBind | Event::BindingRefresh);
    if next.binding_lease != lease(holds) || row.effects != effects(event) {
        return Err(Refusal::OutOfState);
    }
    Ok(())
}

/// Register a Connection under the signer that opened it.
pub(super) fn bind(bound: bool, signer: Credential, now: i64) -> Result<()> {
    let guards = GuardValues {
        event_now: seconds(now),
        fact_lease_deadline: seconds(signer.until),
        fact_credential_current: !signer.revoked,
        ..Default::default()
    };
    decide(bound, Event::BindingBind, &guards).map_err(|why| match why {
        Refusal::OutOfState => {
            Error::new("conflict", "Session already owns this public connection")
        }
        _ => Error::forbidden(),
    })
}

/// Hand a registered Connection to its next signer.
pub(super) fn refresh(bound: bool, epoch: u64, next: Credential, now: i64) -> Result<()> {
    let guards = GuardValues {
        event_epoch: Some(next.epoch),
        fact_epoch: Some(epoch),
        event_now: seconds(now),
        fact_lease_deadline: seconds(next.until),
        fact_credential_current: !next.revoked,
        ..Default::default()
    };
    decide(bound, Event::BindingRefresh, &guards).map_err(|_| Error::forbidden())
}

/// Whether the caller's Connection is the one registered and may leave.
/// The state of its signer selects the row: a revocation, an expiry or a
/// release. The removal is the same for all three and keeps no cause.
/// `signer` is the one registered now, so a deadline an earlier signer left
/// behind cannot expire the Connection.
pub(super) fn end(bound: bool, exact: bool, signer: Option<Credential>, now: i64) -> bool {
    let (event, until) = match signer {
        Some(s) if s.revoked => (Event::BindingRevoke, None),
        Some(s) if s.until <= now => (Event::BindingLeaseExpiry, seconds(s.until)),
        _ => (Event::BindingRelease, None),
    };
    let guards = GuardValues {
        event_binding_matches_fact_binding: exact,
        event_timer_matches_fact_lease_timer: exact,
        event_now: seconds(now),
        fact_lease_deadline: until,
        ..Default::default()
    };
    decide(bound, event, &guards).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIVE: Credential = Credential {
        epoch: 1,
        until: 10,
        revoked: false,
    };
    const REVOKED: Credential = Credential {
        revoked: true,
        ..LIVE
    };

    #[test]
    fn a_connection_is_bound_once_and_only_by_a_live_signer() {
        assert!(bind(false, LIVE, 9).is_ok());
        assert_eq!(bind(true, LIVE, 9).unwrap_err().code, "conflict");
        assert_eq!(bind(false, LIVE, 10).unwrap_err().code, "forbidden");
        assert_eq!(bind(false, REVOKED, 9).unwrap_err().code, "forbidden");
    }

    #[test]
    fn only_a_newer_live_signer_takes_over_a_bound_connection() {
        assert!(refresh(true, 0, LIVE, 9).is_ok());
        assert!(refresh(false, 0, LIVE, 9).is_err());
        assert!(refresh(true, 1, LIVE, 9).is_err());
        assert!(refresh(true, 2, LIVE, 9).is_err());
        assert!(refresh(true, 0, LIVE, 10).is_err());
        assert!(refresh(true, 0, REVOKED, 9).is_err());
    }

    #[test]
    fn every_ending_removes_only_the_registered_connection() {
        for (signer, now) in [
            (None, 9),
            (Some(LIVE), 9),
            (Some(LIVE), 10),
            (Some(REVOKED), 9),
        ] {
            assert!(end(true, true, signer, now));
            assert!(!end(true, false, signer, now));
            assert!(!end(false, true, signer, now));
        }
    }
}
