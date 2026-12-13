//! B4 handoff behaviour tests: prepare, commit and return through public interfaces.
#![allow(clippy::unwrap_used, dead_code)]
#[path = "behaviour/handoff_commit.rs"]
mod handoff_commit;
#[path = "behaviour/handoff_prepare.rs"]
mod handoff_prepare;
#[path = "behaviour/handoff_return.rs"]
mod handoff_return;
#[path = "behaviour/handoff_runtime_rules.rs"]
mod handoff_runtime_rules;
#[path = "behaviour/handoff_scene.rs"]
mod handoff_scene;
