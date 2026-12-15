//! Pure control-plane decisions for one resolved set of Connect resources.
//!
//! The caller identifies the Conversation owner, resolves each region's resource
//! and supplies authenticated, operation-scoped observations. A decision returns
//! the complete new state and the ordered effects to dispatch after acceptance.
//! Packet delivery, effect execution, clocks and storage live outside this crate.

pub mod compiler;
pub mod typed;

pub use compiler::{
    production_model, Effect, EffectOutcomeKind, EventId, Model, HISTORY_ONLY_ROWS,
    RUNTIME_EXCLUDED_ROWS, SUPERSEDED_V2_ROWS,
};

use compiler::{Guard, Operand, Operator};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, error::Error, fmt};

/// Primitive types accepted by the versioned chart grammar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    Bool,
    U64,
    Token,
    TokenSet,
}

/// One normalized argument or trusted observation. The model checks the
/// declared field type and bounds before using the value in a guard.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Value {
    Bool(bool),
    U64(u64),
    Token(String),
    TokenSet(Vec<String>),
}

pub type Values = BTreeMap<String, Value>;

impl Value {
    fn valid_for(&self, ty: ValueType) -> bool {
        fn valid_token(token: &str) -> bool {
            (1..=128).contains(&token.len())
        }

        match (self, ty) {
            (Self::Bool(_), ValueType::Bool) | (Self::U64(_), ValueType::U64) => true,
            (Self::Token(token), ValueType::Token) => valid_token(token),
            (Self::TokenSet(tokens), ValueType::TokenSet) => {
                (1..=16).contains(&tokens.len())
                    && tokens
                        .iter()
                        .enumerate()
                        .all(|(i, token)| valid_token(token) && !tokens[..i].contains(token))
            }
            _ => false,
        }
    }
}

/// Region values for one resolved resource footprint. Only the compiled model
/// can construct a state or replace a region value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    regions: BTreeMap<&'static str, &'static str>,
}

impl State {
    pub fn get(&self, region: &str) -> Option<&'static str> {
        self.regions.get(region).copied()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &'static str)> + '_ {
        self.regions.iter().map(|(&region, &state)| (region, state))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Transition(&'static str),
    GuardRejected(&'static str),
    OutOfState,
}

impl Outcome {
    /// Stable transition ID, first rejected guard name, or the chart's
    /// unmatched-state result.
    pub fn label(self) -> &'static str {
        match self {
            Self::Transition(id) | Self::GuardRejected(id) => id,
            Self::OutOfState => "out-of-state",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub state: State,
    pub effects: Vec<Effect>,
    pub outcome: Outcome,
}

impl Decision {
    fn refused(state: &State, outcome: Outcome) -> Self {
        Self {
            state: state.clone(),
            effects: Vec::new(),
            outcome,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReduceError {
    UnknownEvent(String),
    PayloadFields {
        event: &'static str,
    },
    InvalidArgument {
        event: &'static str,
        field: &'static str,
    },
    MissingFact {
        event: &'static str,
        field: &'static str,
    },
    InvalidFact {
        event: &'static str,
        field: &'static str,
    },
    UnknownRegion(String),
    UnknownState {
        region: &'static str,
        state: String,
    },
}

impl fmt::Display for ReduceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownEvent(event) => write!(f, "unregistered event {event}"),
            Self::PayloadFields { event } => write!(f, "{event} payload field mismatch"),
            Self::InvalidArgument { event, field } => write!(f, "{event} invalid argument {field}"),
            Self::MissingFact { event, field } => write!(f, "{event} missing fact {field}"),
            Self::InvalidFact { event, field } => write!(f, "{event} invalid fact {field}"),
            Self::UnknownRegion(region) => write!(f, "unknown region {region}"),
            Self::UnknownState { region, state } => write!(f, "{region} has no state {state}"),
        }
    }
}

impl Error for ReduceError {}

impl Model {
    pub fn initial_state(&self) -> State {
        State {
            regions: self.regions.iter().map(|r| (r.name, r.initial)).collect(),
        }
    }

    /// Construct a validated state from initial region values and named overrides.
    pub fn state_with(&self, overrides: BTreeMap<String, String>) -> Result<State, ReduceError> {
        let mut state = self.initial_state();
        for (name, value) in overrides {
            let region = self
                .regions
                .iter()
                .find(|r| r.name == name)
                .ok_or(ReduceError::UnknownRegion(name))?;
            let state_name = region.states.iter().copied().find(|&s| s == value).ok_or(
                ReduceError::UnknownState {
                    region: region.name,
                    state: value,
                },
            )?;
            state.regions.insert(region.name, state_name);
        }
        Ok(state)
    }

    /// Aggregate read/write regions for every branch of a normalized event.
    /// Control owners use these declarations to verify the resolved footprint
    /// before applying a decision. Write access includes read access.
    pub fn event_regions(&self, event: EventId) -> BTreeMap<&'static str, bool> {
        let mut regions = BTreeMap::new();
        for row in event.definition().rows {
            for source in row.from {
                regions.entry(source.region).or_insert(false);
            }
            for assignment in row.assign {
                regions.insert(assignment.region, true);
            }
        }
        regions
    }

    pub fn event_fields(&self, event: &str) -> Option<impl Iterator<Item = &'static str>> {
        Some(
            EventId::parse(event)?
                .definition()
                .fields
                .iter()
                .map(|field| field.name),
        )
    }

    /// Evaluate a single authenticated, normalized event with immutable facts.
    /// Checks the complete payload before state selection. Facts are required
    /// only when their guard is reached, in declared guard order.
    pub fn decide(
        &self,
        state: &State,
        event: &str,
        arguments: &Values,
        facts: &Values,
    ) -> Result<Decision, ReduceError> {
        let event =
            EventId::parse(event).ok_or_else(|| ReduceError::UnknownEvent(event.to_owned()))?;
        self.decide_typed(state, event, arguments, facts)
    }

    /// Evaluate an already resolved member of the compiled event catalog.
    pub fn decide_typed(
        &self,
        state: &State,
        event: EventId,
        arguments: &Values,
        facts: &Values,
    ) -> Result<Decision, ReduceError> {
        self.select(state, event, arguments, facts, |id| {
            !HISTORY_ONLY_ROWS.contains(&id)
        })
    }

    /// The Session runtime excludes both superseded V2 rules and all
    /// history-only selectors in `orchestration/superseded-v2-rows.json`.
    pub fn runtime_group(&self, event: EventId) -> impl Iterator<Item = &'static str> {
        event
            .definition()
            .rows
            .iter()
            .map(|row| row.id)
            .filter(|id| !RUNTIME_EXCLUDED_ROWS.contains(id))
    }

    /// `decide_typed` restricted to the event's runtime group. A state that
    /// only a superseded row matches is out of state.
    pub fn decide_runtime(
        &self,
        state: &State,
        event: EventId,
        arguments: &Values,
        facts: &Values,
    ) -> Result<Decision, ReduceError> {
        self.select(state, event, arguments, facts, |id| {
            !RUNTIME_EXCLUDED_ROWS.contains(&id)
        })
    }

    fn select(
        &self,
        state: &State,
        event: EventId,
        arguments: &Values,
        facts: &Values,
        selectable: impl Fn(&'static str) -> bool,
    ) -> Result<Decision, ReduceError> {
        let definition = event.definition();
        let event = definition.name;
        if definition.fields.len() != arguments.len()
            || !definition
                .fields
                .iter()
                .all(|field| arguments.contains_key(field.name))
        {
            return Err(ReduceError::PayloadFields { event });
        }
        for field in definition.fields {
            if !arguments[field.name].valid_for(field.ty) {
                return Err(ReduceError::InvalidArgument {
                    event,
                    field: field.name,
                });
            }
        }
        // The compiler rejects intersecting source predicates for each event.
        let row = definition.rows.iter().find(|row| {
            selectable(row.id)
                && row.from.iter().all(|source| {
                    state
                        .get(source.region)
                        .is_some_and(|value| source.states.contains(&value))
                })
        });
        let Some(row) = row else {
            return Ok(Decision::refused(state, Outcome::OutOfState));
        };
        for guard in row.guards {
            if !evaluate(guard, event, arguments, facts)? {
                return Ok(Decision::refused(state, Outcome::GuardRejected(guard.name)));
            }
        }

        let mut next = state.clone();
        for assignment in row.assign {
            next.regions.insert(assignment.region, assignment.state);
        }
        Ok(Decision {
            state: next,
            effects: row.emit.to_vec(),
            outcome: Outcome::Transition(row.id),
        })
    }
}

fn evaluate(
    guard: &Guard,
    event: &'static str,
    arguments: &Values,
    facts: &Values,
) -> Result<bool, ReduceError> {
    let resolve = |operand: &Operand| match operand {
        Operand::Event(field) => arguments
            .get(field.name)
            .ok_or(ReduceError::PayloadFields { event }),
        Operand::Fact(field) => {
            let value = facts.get(field.name).ok_or(ReduceError::MissingFact {
                event,
                field: field.name,
            })?;
            if !value.valid_for(field.ty) {
                return Err(ReduceError::InvalidFact {
                    event,
                    field: field.name,
                });
            }
            Ok(value)
        }
    };
    let left = resolve(&guard.left)?;
    let right = guard.right.as_ref().map(resolve).transpose()?;
    Ok(match (guard.op, left, right) {
        (Operator::True, Value::Bool(value), None) => *value,
        (Operator::Eq, a, Some(b)) => a == b,
        (Operator::SetEq, Value::TokenSet(a), Some(Value::TokenSet(b))) => {
            a.len() == b.len() && a.iter().all(|token| b.contains(token))
        }
        (Operator::Lt, Value::U64(a), Some(Value::U64(b))) => a < b,
        (Operator::Ge, Value::U64(a), Some(Value::U64(b))) => a >= b,
        // Every operand has already been validated and the chart compiler
        // rejects signatures outside the finite guard grammar.
        _ => unreachable!("invalid compiled guard signature"),
    })
}
