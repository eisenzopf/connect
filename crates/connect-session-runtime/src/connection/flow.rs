//! Typed transport and operation regions from the startup model. The
//! adapter never chooses a chart transition. The binding supplies fresh
//! facts for this Connection, without storage access in the Session turn.
use super::{ConnectionError, OfferOutcome, PrepareSpec};
use crate::RuntimeModel;
use connect_orchestration::{
    typed::{
        connection_selection::{
            self as chart, ConnectionTransport as Transport, Event, GuardValues, OperationEffect,
            State,
        },
        Deadline, Refusal, Step,
    },
    Effect,
};

/// Admission facts captured under the owning Session's current generation.
/// A stale, revoked or unreserved binding supplies no positive facts.
#[derive(Clone, Copy, Debug, Default)]
pub struct OfferAuthority {
    pub current: bool,
    pub binding: bool,
    pub capacity: bool,
    pub expected_revision: Option<u64>,
}

impl OfferAuthority {
    fn guards(self, revision: u64) -> GuardValues {
        GuardValues {
            fact_current_authority: self.current,
            event_binding_matches_fact_binding: self.binding,
            fact_reserved_capacity: self.capacity,
            event_revision: self.expected_revision,
            fact_revision: Some(revision),
            ..GuardValues::default()
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Flow(State);

pub(super) enum Reply {
    Negotiate,
    Finish,
    Refused,
    Retire,
}

fn decide(
    state: State,
    event: Event,
    facts: GuardValues,
) -> Result<(State, Step), ConnectionError> {
    chart::step(state, event, &facts).map_err(|error| match error {
        Refusal::GuardRejected("effectInTime" | "readinessInTime") => ConnectionError::Expired,
        Refusal::GuardRejected("compatible") => ConnectionError::InvalidRequest,
        _ => ConnectionError::WrongState,
    })
}

impl RuntimeModel {
    pub(super) fn declare_offer(self, facts: OfferAuthority) -> Result<Flow, ConnectionError> {
        let (state, step) = decide(State::default(), Event::ConnectionPrepare, facts.guards(0))?;
        match (state.connection_transport, step.effects) {
            (Transport::Declared, []) => Ok(Flow(state)),
            _ => Err(ConnectionError::WrongState),
        }
    }
}

impl Flow {
    pub(super) fn remote_end(
        &mut self,
        correlated: bool,
        binding: bool,
        confirmed: bool,
    ) -> Result<(), ConnectionError> {
        let (next, step) = decide(
            self.0,
            Event::RemoteEnd,
            GuardValues {
                event_custody_matches_fact_custody: correlated,
                event_binding_matches_fact_binding: binding,
                event_remote_loss: confirmed,
                ..Default::default()
            },
        )?;
        if next.connection_transport != Transport::Ending
            || step.effects
                != [
                    Effect::AuthorityFenceConnection,
                    Effect::ExecutorJoinConnection,
                ]
        {
            return Err(ConnectionError::WrongState);
        }
        self.0 = next;
        Ok(())
    }

    pub(super) fn remote_joined(
        &mut self,
        correlated: bool,
        released: bool,
    ) -> Result<(), ConnectionError> {
        let (next, step) = decide(
            self.0,
            Event::ConnectionJoined,
            GuardValues {
                event_custody_matches_fact_custody: correlated,
                event_applied_witness: released,
                ..Default::default()
            },
        )?;
        if next.connection_transport != Transport::Ended || !step.effects.is_empty() {
            return Err(ConnectionError::WrongState);
        }
        self.0 = next;
        Ok(())
    }

    pub(super) fn reserve(
        &mut self,
        facts: OfferAuthority,
        spec: &PrepareSpec,
        revision: u64,
        deadline: u64,
        now: u64,
    ) -> Result<(), ConnectionError> {
        let (next, step) = decide(
            self.0,
            Event::ConnectionOfferReserve,
            GuardValues {
                fact_compatible: spec.offer.valid() && facts.binding,
                event_now: Some(now),
                fact_effect_deadline: Some(Deadline::At(deadline)),
                ..facts.guards(revision)
            },
        )?;
        match (next.connection_transport, step.effects) {
            (Transport::Reserving, [Effect::JournalReserveOriginalOffer]) => {
                self.0 = next;
                Ok(())
            }
            _ => Err(ConnectionError::WrongState),
        }
    }

    // Only the exact pending original reaches here. A duplicate is handled
    // by its immutable receipt before dispatching a second event.
    pub(super) fn reply(&mut self, applied: bool) -> Result<Reply, ConnectionError> {
        let event = if applied {
            Event::ConnectionOfferReserved
        } else {
            Event::ConnectionOfferReserveRefused
        };
        let (mut next, step) = decide(
            self.0,
            event,
            GuardValues {
                event_custody_matches_fact_custody: true,
                event_applied_witness: applied,
                event_definitely_not_applied: !applied,
                ..GuardValues::default()
            },
        )?;
        let result = match (next.connection_transport, step.effects) {
            (Transport::Preparing, [Effect::AdapterPrepareTransportAndCodecs]) => Reply::Negotiate,
            (Transport::Ended, [Effect::JournalFinishOriginalOperation]) => Reply::Finish,
            (Transport::Ended, []) => Reply::Retire,
            (Transport::Declared, []) => {
                // No accepted original remains. A new request starts its own
                // Operation region against the same declaration.
                next.operation_effect = OperationEffect::INITIAL;
                Reply::Refused
            }
            _ => return Err(ConnectionError::WrongState),
        };
        self.0 = next;
        Ok(result)
    }

    pub(super) fn answer(
        &mut self,
        compatible: bool,
        binding: bool,
    ) -> Result<(), ConnectionError> {
        let (next, step) = decide(
            self.0,
            Event::ConnectionAnswer,
            GuardValues {
                event_custody_matches_fact_custody: true,
                event_binding_matches_fact_binding: binding,
                fact_compatible: compatible,
                ..GuardValues::default()
            },
        )?;
        if next.connection_transport != Transport::Negotiated || !step.effects.is_empty() {
            return Err(ConnectionError::WrongState);
        }
        self.0 = next;
        Ok(())
    }

    pub(super) fn ready(
        &mut self,
        facts: OfferAuthority,
        usable: bool,
        deadline: u64,
        now: u64,
    ) -> Result<(), ConnectionError> {
        let (next, step) = decide(
            self.0,
            Event::DecoderReady,
            GuardValues {
                event_custody_matches_fact_custody: true,
                event_binding_matches_fact_binding: facts.binding,
                fact_target_authorized: facts.current,
                fact_required_tracks_matches_event_ready_tracks: usable,
                event_now: Some(now),
                fact_readiness_deadline: Some(deadline),
                ..GuardValues::default()
            },
        )?;
        if next.connection_transport != Transport::Usable || !step.effects.is_empty() {
            return Err(ConnectionError::WrongState);
        }
        self.0 = next;
        Ok(())
    }

    /// The store and adapter have different custody. Only an attempt
    /// already handed to the adapter can require an abort.
    pub(super) fn stop(
        &mut self,
        why: OfferOutcome,
        submitted: bool,
        now: u64,
        deadline: u64,
        revision: u64,
    ) -> Result<bool, ConnectionError> {
        let event = match (why, submitted) {
            (OfferOutcome::Expired, true) => Event::EffectDeadlineAbort,
            (OfferOutcome::Expired, false) => Event::EffectDeadlineExpire,
            (OfferOutcome::Cancelled, true) => Event::OperationCancelRequestSubmitted,
            (OfferOutcome::Cancelled, false) => Event::OperationCancelRequest,
            (OfferOutcome::Ended, _) => Event::ConnectionEnd,
            _ => return Err(ConnectionError::WrongState),
        };
        // Owner-initiated teardown is authorized even after the peer has
        // been revoked. A client cancellation is authorized by the caller.
        let (next, step) = decide(
            self.0,
            event,
            GuardValues {
                fact_current_authority: true,
                event_custody_matches_fact_custody: true,
                event_timer_matches_fact_effect_timer: true,
                event_revision: Some(revision),
                fact_revision: Some(revision),
                fact_no_submission: !submitted,
                fact_possible_submission: submitted,
                event_now: Some(now),
                fact_effect_deadline: Some(Deadline::At(deadline)),
                ..GuardValues::default()
            },
        )?;
        let abort = match step.effects {
            [] if !submitted => false,
            [Effect::AdapterAbortOriginal] if submitted => true,
            [Effect::AuthorityFenceConnection, Effect::ExecutorJoinConnection] if submitted => true,
            _ => return Err(ConnectionError::WrongState),
        };
        self.0 = next;
        Ok(abort)
    }
}
