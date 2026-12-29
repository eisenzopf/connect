//! Seeded command-sequence fuzzing for Connect.
//!
//! This crate is pure: it generates cases, stores them as small replay files,
//! reads the orchestration chart, judges what a driver observed, and shrinks a
//! failing case. A driver (a test program beside a real server) executes the
//! steps and reports observations. Nothing here links a server, the Store or
//! SQLite, and nothing here is linked into a release build of the server.
pub mod case;
pub mod chart;
pub mod generate;
pub mod oracle;
pub mod rng;
pub mod shrink;

pub use case::{Case, Rev, Step, Transport, FORMAT};
pub use chart::Chart;
pub use generate::{generate, Profile};
pub use oracle::{check, Finding, Observation, Outcome, Rules, Snapshot};
pub use rng::Rng;
pub use shrink::Shrinker;

/// True for the commands that move a call (consult, return, handoff, device
/// move).
pub fn oracle_movement(kind: &str) -> bool {
    matches!(
        kind,
        "session.consult" | "session.consult.return" | "session.handoff" | "connection.replace"
    )
}
