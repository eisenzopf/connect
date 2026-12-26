//! The evidence that may end custody. There is one kind today: the claim of a
//! person or service with a current credential. An adapter that reads a
//! provider's own record adds its constructor here when one exists.

/// What a named credential claims about a lost call. It is a claim, not proof,
/// and is never shown to other participants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attestation {
    credential: Box<str>,
    text: Box<str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidAttestation;

impl Attestation {
    /// The longest text, in bytes. A cancel reason has the same bound.
    pub const MAX_TEXT: usize = 512;

    /// `credential` is the one the server authenticated for this request, never
    /// a value from its body.
    pub fn new(credential: &str, text: &str) -> Result<Self, InvalidAttestation> {
        if credential.is_empty()
            || text.is_empty()
            || text.len() > Self::MAX_TEXT
            || text.chars().any(char::is_control)
        {
            return Err(InvalidAttestation);
        }
        Ok(Self {
            credential: credential.into(),
            text: text.into(),
        })
    }

    pub fn credential(&self) -> &str {
        &self.credential
    }

    pub fn text(&self) -> &str {
        &self.text
    }
}
