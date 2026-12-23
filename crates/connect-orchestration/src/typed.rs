//! Typed per-region step functions generated from the same chart as the
//! string-keyed interpreter (`Model::decide_typed`).
//!
//! Regions that any row names together form one group, and each group gets a
//! module with a typed `State` (one enum per region), an `Event` enum, a
//! `Guards` trait with one method per chart guard its rows use, and
//! `step(state, event, &guards) -> Result<(State, Step), Refusal>`. The
//! caller supplies guard results from its own owner state; `step` decides
//! only the next region values and the ordered effects, without allocating.
//! The caller keeps its data and runs the effects.
use crate::{Effect, EventId};

/// An unbounded operation has no expiry even at the largest finite tick.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Deadline {
    At(u64),
    Never,
}

/// The row that decided, and its effects in declaration order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Step {
    /// The chart transition ID.
    pub id: &'static str,
    pub effects: &'static [Effect],
}

/// Why a step changed nothing (the interpreter's refused outcomes).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    /// No row of the event accepts the current region values.
    OutOfState,
    /// The first guard, in the row's declared order, that answered `false`.
    GuardRejected(&'static str),
}

include!(concat!(env!("OUT_DIR"), "/typed.rs"));

#[cfg(test)]
mod conformance;

pub mod invitation;
pub mod presence;
pub mod signal;
