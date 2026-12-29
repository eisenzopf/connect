#![recursion_limit = "256"]
//! Device moves with a third person in the call: the right device and
//! person, who may hear, and what a move leaves untouched. The code lives in
//! tests/behaviour/replace_third_person_rights.rs.
#![allow(clippy::unwrap_used)]

#[path = "behaviour/replace_harness.rs"]
#[allow(dead_code)]
mod replace_harness;
#[path = "behaviour/replace_third_person_rights.rs"]
mod replace_third_person_rights;
use replace_harness::*;
