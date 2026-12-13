//! Crate layering rule for the Connect workspace.
//!
//! The rule lives in `allowed-dependencies.toml` next to this crate's
//! manifest and is checked by `tests/layering.rs`, which reads
//! `cargo metadata --no-deps` and fails on any dependency between workspace
//! crates, or on a restricted external crate such as `rusqlite`, that the
//! file does not allow. Run it with `cargo test -p connect-layering`.
