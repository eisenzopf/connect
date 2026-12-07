//! Bounded public identifiers. Ingress keeps the public IDs bounded; the
//! runtime uses compact slot handles internally once a Session is resolved.
use std::fmt;

/// Same bound as the scoped control registry's original identity.
pub const MAX_ID_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidId;

impl fmt::Display for InvalidId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "identifier is empty or longer than {MAX_ID_BYTES} bytes")
    }
}

impl std::error::Error for InvalidId {}

macro_rules! id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(Box<str>);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, InvalidId> {
                let value = value.into();
                if value.is_empty() || value.len() > MAX_ID_BYTES {
                    return Err(InvalidId);
                }
                Ok(Self(value.into_boxed_str()))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        // Ord and Hash of the boxed str equal those of str, so set lookups
        // by `&str` are exact (media readers look up without allocating).
        impl std::borrow::Borrow<str> for $name {
            fn borrow(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

id!(
    /// Tenant (installation-scoped) that owns the Session.
    TenantId
);
id!(
    /// Public Session ID.
    SessionId
);
id!(
    /// Authenticated logical operation ID of an original command.
    OriginalId
);
id!(
    /// A device attachment (Connect connection) to a Session.
    ConnectionId
);
id!(
    /// A Session participant.
    ParticipantId
);
id!(
    /// A media track as negotiated with the adapter.
    TrackId
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_bounded() {
        assert_eq!(SessionId::new(""), Err(InvalidId));
        assert_eq!(SessionId::new("x".repeat(MAX_ID_BYTES + 1)), Err(InvalidId));
        assert_eq!(
            SessionId::new("x".repeat(MAX_ID_BYTES))
                .unwrap()
                .as_str()
                .len(),
            MAX_ID_BYTES
        );
    }
}
