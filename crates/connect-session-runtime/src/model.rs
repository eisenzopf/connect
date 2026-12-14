//! Bind the Session owner to the same immutable release as the service.
//! At startup, external bytes must exactly match this binary's chart. Prior
//! releases readable for historical recovery cannot issue new live effects.
use connect_orchestration::compiler::{matches_compiled_chart, MODEL_HASH, MODEL_VERSION};
use std::fmt;

/// A validated instance of the compiled Session model. No parser, file
/// handle or per-Session chart copy is retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeModel(());

/// The requested chart differs from the release used to generate this binary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelMismatch;

impl fmt::Display for ModelMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "expected orchestration model v{MODEL_VERSION}, SHA-256 {MODEL_HASH}"
        )
    }
}

impl std::error::Error for ModelMismatch {}

impl RuntimeModel {
    pub const fn compiled() -> Self {
        Self(())
    }

    /// Validate without doing any I/O. Byte identity includes whitespace and
    /// the exact order of transitions, as in the release catalog.
    pub fn from_yaml(bytes: &[u8]) -> Result<Self, ModelMismatch> {
        matches_compiled_chart(bytes)
            .then(Self::compiled)
            .ok_or(ModelMismatch)
    }

    pub const fn version(self) -> u32 {
        MODEL_VERSION
    }

    pub const fn sha256(self) -> &'static str {
        MODEL_HASH
    }
}
