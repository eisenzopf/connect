//! The person who stays in the call while the other one changes device. They
//! are on a device of their own, or on a phone that this server called.
use crate::{InitialTelephoneMediaOrigin, NativeMediaOrigin, Store};
use connect_protocol::{Error, Result};
use std::sync::Arc;

#[derive(Clone)]
pub enum RetainedOrigin {
    Device(Arc<NativeMediaOrigin>),
    Phone(Arc<InitialTelephoneMediaOrigin>),
}

impl From<Arc<NativeMediaOrigin>> for RetainedOrigin {
    fn from(origin: Arc<NativeMediaOrigin>) -> Self {
        Self::Device(origin)
    }
}

impl RetainedOrigin {
    pub fn device(&self) -> Option<&Arc<NativeMediaOrigin>> {
        match self {
            Self::Device(origin) => Some(origin),
            Self::Phone(_) => None,
        }
    }

    pub fn phone(&self) -> Option<&Arc<InitialTelephoneMediaOrigin>> {
        match self {
            Self::Device(_) => None,
            Self::Phone(origin) => Some(origin),
        }
    }

    /// The same live admission, not merely the same names.
    pub fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Device(a), Self::Device(b)) => Arc::ptr_eq(a, b),
            (Self::Phone(a), Self::Phone(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    pub fn session_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.session_id(),
            Self::Phone(origin) => &origin.source().session_id,
        }
    }

    pub fn conversation_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.conversation_id(),
            Self::Phone(origin) => &origin.source().conversation_id,
        }
    }

    pub fn connection_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.connection_id(),
            Self::Phone(origin) => origin.connection_id(),
        }
    }

    pub fn runtime_connection_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.runtime_connection_id(),
            Self::Phone(origin) => origin.runtime_connection_id(),
        }
    }

    pub fn participant_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.participant_id(),
            Self::Phone(origin) => &origin.source().target.participant_id,
        }
    }

    pub fn membership_epoch(&self) -> u64 {
        match self {
            Self::Device(origin) => origin.membership_epoch(),
            Self::Phone(origin) => origin.source().target.membership_epoch,
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Device(origin) => origin.generation(),
            // This server calls a phone once and never exchanges its line.
            Self::Phone(_) => 1,
        }
    }

    /// Admitted by this very server process and not since withdrawn.
    pub(super) fn require_runtime(&self, store: &Store) -> Result<()> {
        match self {
            Self::Device(origin) => origin.require_runtime(store),
            Self::Phone(origin) if origin.source().is_private_candidate() => {
                Err(Error::forbidden())
            }
            Self::Phone(origin) => origin.require_runtime(store),
        }
    }
}
