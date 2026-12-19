//! TX-012 / YAML-239 and YAML-005. Only the idle deadline owner may submit this event.
//! The timer names the durable Conversation incarnation and the generation
//! armed at admission. The writer resolves current facts under its grant.
use connect_orchestration::{
    typed::{
        conversation_lifecycle::{self as chart, ConversationLifecycle, Event, GuardValues, State},
        Refusal, Step,
    },
    Effect,
};
use connect_protocol::{Error, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Timer {
    pub tenant: i64,
    pub room: i64,
    pub revision: u64,
    pub deadline: i64,
}

fn select(
    armed: Timer,
    current: Timer,
    now: i64,
    closed: bool,
    no_eligible_or_pending: bool,
    owned_set_empty: bool,
    reserved_capacity: bool,
) -> std::result::Result<(State, Step), Refusal> {
    let state = State {
        conversation_lifecycle: if closed {
            ConversationLifecycle::Closed
        } else {
            ConversationLifecycle::Open
        },
    };
    let facts = GuardValues {
        event_custody_matches_fact_custody: current.tenant > 0
            && current.room > 0
            && armed.tenant == current.tenant
            && armed.room == current.room,
        event_timer_matches_fact_idle_timer: armed == current,
        event_now: u64::try_from(now).ok(),
        fact_idle_deadline: u64::try_from(current.deadline).ok(),
        fact_no_eligible_or_pending: no_eligible_or_pending,
        fact_owned_set_empty: owned_set_empty,
        fact_reserved_capacity: reserved_capacity,
        ..Default::default()
    };
    chart::step(state, Event::IdleExpiryEmpty, &facts)
}

/// The caller consumes the two effects in order under the same writer grant.
/// An unexpected effect (including a child dispatch) has no binding here.
pub(super) fn admit(
    armed: Timer,
    current: Timer,
    now: i64,
    closed: bool,
    no_eligible_or_pending: bool,
    owned_set_empty: bool,
    reserved_capacity: bool,
) -> Result<Closing> {
    let (next, row) = select(
        armed,
        current,
        now,
        closed,
        no_eligible_or_pending,
        owned_set_empty,
        reserved_capacity,
    )
    .map_err(|why| match why {
        Refusal::GuardRejected("finiteCapacity") => {
            Error::new("capacity-exceeded", "Idle closure has no reserved capacity")
        }
        Refusal::GuardRejected("correlated") => Error::forbidden(),
        Refusal::GuardRejected(_) | Refusal::OutOfState => {
            Error::new("conflict", "Conversation idle timer is no longer current")
        }
    })?;
    if next.conversation_lifecycle != ConversationLifecycle::Closing
        || row.id != "ORCH-CLOSE/idle-empty"
        || row.effects != [Effect::AuthorityCloseScope, Effect::JournalClose]
    {
        return Err(Error::storage());
    }
    Ok(Closing {
        state: next,
        timer: current,
    })
}

pub(super) struct Closing {
    state: State,
    timer: Timer,
}

impl Closing {
    /// The verified installation seal records the admitted generation. Replay
    /// does not reserve delivery capacity again or repeat either close effect.
    pub(super) fn recovered(timer: Timer) -> Self {
        Self {
            state: State {
                conversation_lifecycle: ConversationLifecycle::Closing,
            },
            timer,
        }
    }

    pub(super) fn settle(
        self,
        current: Timer,
        body_digest: [u8; 32],
        applied: Option<(i64, [u8; 32])>,
    ) -> Result<(i64, [u8; 32])> {
        let facts = GuardValues {
            event_custody_matches_fact_custody: current.tenant > 0
                && current.room > 0
                && self.timer == current,
            event_applied_witness: applied
                .is_some_and(|(seq, digest)| seq > 0 && digest == body_digest),
            ..Default::default()
        };
        let (next, row) = chart::step(self.state, Event::ConversationClosedAndJoined, &facts)
            .map_err(|_| Error::storage())?;
        if row.id != "ORCH-CLOSE/settle"
            || next.conversation_lifecycle != ConversationLifecycle::Closed
            || !row.effects.is_empty()
        {
            return Err(Error::storage());
        }
        applied.ok_or_else(Error::storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIMER: Timer = Timer {
        tenant: 2,
        room: 15,
        revision: 0,
        deadline: 240,
    };

    #[test]
    fn idle_expiry_selects_only_the_empty_close_at_or_after_the_exact_deadline() {
        for now in [240, 241, i64::MAX] {
            assert!(admit(TIMER, TIMER, now, false, true, true, true).is_ok());
        }
        assert!(matches!(
            select(TIMER, TIMER, 240, true, true, true, true),
            Err(Refusal::OutOfState)
        ));
    }

    #[test]
    fn idle_settlement_requires_matching_custody_and_an_applied_close_witness() {
        let digest = [42; 32];
        let proof = (17, digest);
        for replay in [false, true] {
            let closing = || {
                if replay {
                    Closing::recovered(TIMER)
                } else {
                    admit(TIMER, TIMER, 240, false, true, true, true).unwrap()
                }
            };
            assert_eq!(closing().settle(TIMER, digest, Some(proof)).unwrap(), proof);
            for crossed in [
                Timer { tenant: 3, ..TIMER },
                Timer { room: 16, ..TIMER },
                Timer {
                    revision: 1,
                    ..TIMER
                },
                Timer {
                    deadline: 241,
                    ..TIMER
                },
            ] {
                assert!(closing().settle(crossed, digest, Some(proof)).is_err());
            }
            for absent in [
                None,
                Some((0, digest)),
                Some((-1, digest)),
                Some((17, [7; 32])),
            ] {
                assert!(closing().settle(TIMER, digest, absent).is_err());
            }
        }
    }

    #[test]
    fn idle_expiry_rejects_crossed_stale_early_busy_and_unfunded_turns() {
        for (current, guard) in [
            (Timer { tenant: 3, ..TIMER }, "correlated"),
            (Timer { room: 16, ..TIMER }, "correlated"),
            (
                Timer {
                    revision: 1,
                    ..TIMER
                },
                "idleTimerMatches",
            ),
            (
                Timer {
                    deadline: 241,
                    ..TIMER
                },
                "idleTimerMatches",
            ),
        ] {
            assert_eq!(
                select(TIMER, current, 300, false, true, true, true).err(),
                Some(Refusal::GuardRejected(guard))
            );
        }
        for (now, empty, joined, reserved, guard) in [
            (239, true, true, true, "idleExpired"),
            (-1, true, true, true, "idleExpired"),
            (240, false, true, true, "remainingSessionEmpty"),
            (240, true, false, true, "ownedSetEmpty"),
            (240, true, true, false, "finiteCapacity"),
        ] {
            assert_eq!(
                select(TIMER, TIMER, now, false, empty, joined, reserved).err(),
                Some(Refusal::GuardRejected(guard))
            );
            assert!(admit(TIMER, TIMER, now, false, empty, joined, reserved).is_err());
        }
    }
}
