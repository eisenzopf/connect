//! Connect media paths as Store-free code over owner snapshots: the owner
//! fills plain values, a path returns effects. No storage, durable or rvoip
//! dependency, so the compiler keeps media paths off the Store.
//!
//! - [`replace`]: `connection.replace` (step C of the replace switch).
//!
//! Offers and handoff are expected to join as sibling modules.
#![forbid(unsafe_code)]

pub mod replace;

pub mod directory;
