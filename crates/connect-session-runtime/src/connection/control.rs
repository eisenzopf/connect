//! One leased control on an already usable physical connection. The slot
//! prevents overlapping programs, so only the in-flight turn needs a chart
//! cursor. Historical reads never construct this dispatch right.
use super::ConnectionError;
use crate::RuntimeModel;
use connect_orchestration::{
    typed::{connection_selection as transport, stream_program as stream},
    Effect,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlIntent {
    Subscribe,
    Unsubscribe,
    Hold,
    Resume,
    Mute,
    Unmute,
    Codecs,
    Quality,
    Advertise,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlEffect {
    ReplaceProgram,
    PrepareParameters,
    PublishQuality,
    RecordCapabilityCatalog,
    FenceAndJoin,
}

/// The calling owner supplies facts from the current, reserved controller.
/// A requested revision is never inferred for a program change.
#[derive(Clone, Copy, Debug, Default)]
pub struct ControlFacts {
    pub current_authority: bool,
    pub current_binding: bool,
    pub signal_scope: bool,
    pub compatible: bool,
    pub expected_revision: Option<u64>,
    pub stream_revision: u64,
}

enum Cursor {
    Program(stream::State),
    Transport(transport::State),
}

pub struct ControlTurn {
    cursor: Cursor,
    effect: ControlEffect,
}

type Result<T> = std::result::Result<T, ConnectionError>;
impl RuntimeModel {
    /// Resolve the effects from the model validated for this installation.
    pub fn control(self, intent: ControlIntent, facts: ControlFacts) -> Result<ControlTurn> {
        use ControlIntent::*;
        if !facts.current_authority || !facts.current_binding || facts.stream_revision == 0 {
            return Err(ConnectionError::WrongState);
        }
        // The End wire command may omit its revision. Use the exact reserved
        // slot for the chart guard only, preserving None in the signed receipt.
        let mut facts = facts;
        if intent == End && facts.expected_revision.is_none() {
            facts.expected_revision = Some(facts.stream_revision);
        }
        if facts.expected_revision != Some(facts.stream_revision) {
            return Err(ConnectionError::Conflict);
        }
        let event = match intent {
            Subscribe => stream::Event::StreamSubscribe,
            Unsubscribe => stream::Event::StreamUnsubscribe,
            Hold => stream::Event::ConnectionUpdateHold,
            Resume => stream::Event::ConnectionUpdateResume,
            Mute => stream::Event::ConnectionUpdateMute,
            Unmute => stream::Event::ConnectionUpdateUnmute,
            End => return transport_turn(transport::Event::ConnectionEnd, facts),
            Advertise => return transport_turn(transport::Event::CapabilityAdvertise, facts),
            Quality => return transport_turn(transport::Event::ConnectionUpdateQuality, facts),
            Codecs => {
                return transport_turn(transport::Event::ConnectionUpdateCodecRenegotiate, facts)
            }
        };
        program_turn(event, facts, false)
    }

    /// A scene change may materialize the last explicit selection, including
    /// its exclusions. It cannot create an explicit subscription. The host
    /// obtains the current record from the reserved physical owner.
    pub fn reconcile_subscription(
        self,
        facts: ControlFacts,
        plan_subscription: &str,
        current_subscription: Option<&str>,
    ) -> Result<ControlTurn> {
        if facts.stream_revision == 0 || facts.expected_revision.is_none() {
            return Err(ConnectionError::WrongState);
        }
        let matches =
            !plan_subscription.is_empty() && Some(plan_subscription) == current_subscription;
        program_turn(stream::Event::StreamReconcile, facts, matches)
    }
}

fn program_turn(
    event: stream::Event,
    facts: ControlFacts,
    original_subscription: bool,
) -> Result<ControlTurn> {
    let guards = stream::GuardValues {
        fact_current_authority: facts.current_authority,
        fact_compatible: facts.compatible,
        event_binding_matches_fact_binding: facts.current_binding,
        event_subscription_matches_fact_subscription: original_subscription,
        event_revision: facts.expected_revision,
        fact_revision: Some(facts.stream_revision),
        ..Default::default()
    };
    let (next, step) = stream::step(stream::State::default(), event, &guards)
        .map_err(|_| ConnectionError::WrongState)?;
    match (next.stream_program, step.effects) {
        (stream::StreamProgram::Changing, [Effect::CoreReplaceWholeProgram]) => Ok(ControlTurn {
            cursor: Cursor::Program(next),
            effect: ControlEffect::ReplaceProgram,
        }),
        _ => Err(ConnectionError::WrongState),
    }
}

fn transport_turn(event: transport::Event, facts: ControlFacts) -> Result<ControlTurn> {
    use transport::ConnectionTransport as State;
    let usable = transport::State {
        connection_transport: State::Usable,
        ..Default::default()
    };
    let guards = transport::GuardValues {
        fact_current_authority: facts.current_authority,
        fact_compatible: facts.compatible,
        event_binding_matches_fact_binding: facts.current_binding,
        event_revision: facts.expected_revision,
        fact_revision: Some(facts.stream_revision),
        fact_signal_scope: facts.signal_scope,
        ..Default::default()
    };
    let (next, step) =
        transport::step(usable, event, &guards).map_err(|_| ConnectionError::WrongState)?;
    let effect = match (next.connection_transport, step.effects) {
        (State::Ending, [Effect::AuthorityFenceConnection, Effect::ExecutorJoinConnection]) => {
            ControlEffect::FenceAndJoin
        }
        (State::Usable, [Effect::JournalRecordCapabilityCatalog]) => {
            ControlEffect::RecordCapabilityCatalog
        }
        (State::Usable, [Effect::WorkerPublishQualityPolicy]) => ControlEffect::PublishQuality,
        (State::Renegotiating, [Effect::AdapterPrepareNewParameters]) => {
            ControlEffect::PrepareParameters
        }
        _ => return Err(ConnectionError::WrongState),
    };
    Ok(ControlTurn {
        cursor: Cursor::Transport(next),
        effect,
    })
}

impl ControlTurn {
    pub fn effect(&self) -> ControlEffect {
        self.effect
    }

    /// Only the original, correlated adapter result can complete the turn.
    /// A lost result stays in the operation's reconciliation slot.
    pub fn applied(&self, correlated: bool, witnessed: bool, binding: bool) -> Result<()> {
        use transport::ConnectionTransport as State;
        if !correlated || !witnessed || !binding {
            return Err(ConnectionError::WrongState);
        }
        let done = match self.cursor {
            Cursor::Program(state) => {
                let guards = stream::GuardValues {
                    event_custody_matches_fact_custody: correlated,
                    event_applied_witness: witnessed,
                    ..Default::default()
                };
                let (next, step) =
                    stream::step(state, stream::Event::StreamProgramApplied, &guards)
                        .map_err(|_| ConnectionError::WrongState)?;
                next.stream_program == stream::StreamProgram::Stable && step.effects.is_empty()
            }
            Cursor::Transport(state) => {
                let (event, expected) = match self.effect {
                    ControlEffect::PublishQuality => {
                        (transport::Event::QualityApplied, State::Usable)
                    }
                    ControlEffect::RecordCapabilityCatalog => return Ok(()),
                    ControlEffect::PrepareParameters => {
                        (transport::Event::ParameterBatchApplied, State::Usable)
                    }
                    ControlEffect::FenceAndJoin => {
                        (transport::Event::ConnectionJoined, State::Ended)
                    }
                    _ => return Err(ConnectionError::WrongState),
                };
                let guards = transport::GuardValues {
                    event_custody_matches_fact_custody: correlated,
                    event_applied_witness: witnessed,
                    event_binding_matches_fact_binding: binding,
                    ..Default::default()
                };
                let (next, step) = transport::step(state, event, &guards)
                    .map_err(|_| ConnectionError::WrongState)?;
                next.connection_transport == expected
                    && (self.effect != ControlEffect::PublishQuality
                        || next.operation_effect == transport::OperationEffect::Applied)
                    && step.effects.is_empty()
            }
        };
        done.then_some(()).ok_or(ConnectionError::WrongState)
    }

    /// An attributed no-effect outcome releases the old program unchanged.
    /// This is distinct from a timeout after possible submission.
    pub fn refused(&self, correlated: bool, definitely_not_applied: bool) -> Result<()> {
        self.incomplete(correlated, definitely_not_applied, false)
    }

    /// Retain the original for reconciliation. Never authorize resubmission.
    pub fn unresolved(&self, correlated: bool, possible_submission: bool) -> Result<()> {
        self.incomplete(correlated, possible_submission, true)
    }

    fn incomplete(&self, correlated: bool, evidence: bool, unresolved: bool) -> Result<()> {
        if !correlated || !evidence {
            return Err(ConnectionError::WrongState);
        }
        let expected: &[Effect] = if unresolved {
            &[Effect::ExecutorReconcileOriginalEffect]
        } else {
            &[]
        };
        let valid = match self.cursor {
            Cursor::Program(state) => {
                let event = if unresolved {
                    stream::Event::StreamProgramUnresolved
                } else {
                    stream::Event::StreamProgramRefused
                };
                let guards = stream::GuardValues {
                    event_custody_matches_fact_custody: correlated,
                    event_definitely_not_applied: !unresolved && evidence,
                    fact_possible_submission: unresolved && evidence,
                    ..Default::default()
                };
                let (next, step) =
                    stream::step(state, event, &guards).map_err(|_| ConnectionError::WrongState)?;
                step.effects == expected
                    && if unresolved {
                        next == state
                    } else {
                        next.stream_program == stream::StreamProgram::Stable
                    }
            }
            Cursor::Transport(state) => {
                use transport::Event::*;
                let event = match (self.effect, unresolved) {
                    (ControlEffect::PrepareParameters, true) => ParameterBatchUnresolved,
                    (ControlEffect::PrepareParameters, false) => ParameterBatchRefused,
                    (ControlEffect::PublishQuality, true) => QualityUnresolved,
                    (ControlEffect::PublishQuality, false) => QualityRefused,
                    // Neither a catalog declaration nor a join has a program
                    // or parameter refusal. No installation is being claimed.
                    (ControlEffect::RecordCapabilityCatalog | ControlEffect::FenceAndJoin, _) => {
                        return Ok(())
                    }
                    _ => return Err(ConnectionError::WrongState),
                };
                let guards = transport::GuardValues {
                    event_custody_matches_fact_custody: correlated,
                    event_definitely_not_applied: !unresolved && evidence,
                    fact_possible_submission: unresolved && evidence,
                    ..Default::default()
                };
                let (next, step) = transport::step(state, event, &guards)
                    .map_err(|_| ConnectionError::WrongState)?;
                step.effects == expected
                    && if unresolved {
                        next == state
                    } else {
                        next.connection_transport == transport::ConnectionTransport::Usable
                            && (self.effect != ControlEffect::PublishQuality
                                || next.operation_effect == transport::OperationEffect::Failed)
                    }
            }
        };
        valid.then_some(()).ok_or(ConnectionError::WrongState)
    }
}
