//! A signal does not change transport state or grant lasting media access.
//! The owner supplies only the installed binding and current named authority.
//! Tone bytes, witnesses and physical destinations never enter the chart.
use super::ConnectionError;
use crate::RuntimeModel;
use connect_orchestration::{
    typed::{connection_selection as transport, Refusal, Step},
    Effect,
};
use transport::{ConnectionTransport, Event};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalIntent {
    Send,
    Observation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalEffect {
    Submit,
    Attributed,
}

#[derive(Clone, Copy, Debug)]
pub struct SignalFacts {
    pub current_binding: bool,
    pub signal_scope: bool,
}

fn select(
    state: ConnectionTransport,
    intent: SignalIntent,
    facts: SignalFacts,
) -> Result<Step, Refusal> {
    let state = transport::State {
        connection_transport: state,
        ..Default::default()
    };
    let event = match intent {
        SignalIntent::Send => Event::DtmfSend,
        SignalIntent::Observation => Event::NativeSignalObservation,
    };
    let guards = transport::GuardValues {
        event_binding_matches_fact_binding: facts.current_binding,
        fact_signal_scope: facts.signal_scope,
        ..Default::default()
    };
    let (next, step) = transport::step(state, event, &guards)?;
    if next != state {
        return Err(Refusal::OutOfState);
    }
    Ok(step)
}

impl RuntimeModel {
    /// Only installed, usable physical sources enter this service path.
    /// The caller must bind the selected effect to the original source and
    /// retain independent destination authority through physical dispatch.
    pub fn signal(
        self,
        intent: SignalIntent,
        facts: SignalFacts,
    ) -> Result<SignalEffect, ConnectionError> {
        let step = select(ConnectionTransport::Usable, intent, facts)
            .map_err(|_| ConnectionError::WrongState)?;
        match (intent, step.effects) {
            (SignalIntent::Send, [Effect::AdapterSubmitSignal]) => Ok(SignalEffect::Submit),
            (SignalIntent::Observation, [Effect::NotifyAttributedSignal]) => {
                Ok(SignalEffect::Attributed)
            }
            _ => Err(ConnectionError::WrongState),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signal_rows_require_the_exact_live_binding_and_named_scope() {
        let model = RuntimeModel::compiled();
        let facts = SignalFacts {
            current_binding: true,
            signal_scope: true,
        };
        for (intent, id, effect) in [
            (
                SignalIntent::Send,
                "ORCH-SIGNAL/dtmf.send",
                SignalEffect::Submit,
            ),
            (
                SignalIntent::Observation,
                "ORCH-SIGNAL/native-signal-observation",
                SignalEffect::Attributed,
            ),
        ] {
            assert_eq!(model.signal(intent, facts).unwrap(), effect);
            for transport in [
                ConnectionTransport::Negotiated,
                ConnectionTransport::Usable,
                ConnectionTransport::Repairing,
            ] {
                assert_eq!(select(transport, intent, facts).unwrap().id, id);
                for (denied, guard) in [
                    (
                        SignalFacts {
                            current_binding: false,
                            ..facts
                        },
                        "currentBinding",
                    ),
                    (
                        SignalFacts {
                            signal_scope: false,
                            ..facts
                        },
                        "signalScope",
                    ),
                ] {
                    assert_eq!(
                        select(transport, intent, denied),
                        Err(Refusal::GuardRejected(guard))
                    );
                    assert!(model.signal(intent, denied).is_err());
                }
            }
            for transport in [
                ConnectionTransport::Absent,
                ConnectionTransport::Ending,
                ConnectionTransport::Ended,
            ] {
                assert_eq!(select(transport, intent, facts), Err(Refusal::OutOfState));
            }
        }
    }
}
