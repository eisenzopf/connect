//! The live predecessor of a move. A telephone that moved in has its own
//! physical admission. It cannot borrow the original native device's grant.
use crate::{InstalledTelephoneOrigin, NativeMediaOrigin};
use std::sync::Arc;

#[derive(Clone)]
pub enum MoveOrigin {
    Device(Arc<NativeMediaOrigin>),
    Installed(Arc<InstalledTelephoneOrigin>),
}

impl From<Arc<NativeMediaOrigin>> for MoveOrigin {
    fn from(origin: Arc<NativeMediaOrigin>) -> Self {
        Self::Device(origin)
    }
}

impl MoveOrigin {
    pub fn device(&self) -> Option<&Arc<NativeMediaOrigin>> {
        match self {
            Self::Device(origin) => Some(origin),
            Self::Installed(_) => None,
        }
    }

    pub fn installed(&self) -> Option<&Arc<InstalledTelephoneOrigin>> {
        match self {
            Self::Device(_) => None,
            Self::Installed(origin) => Some(origin),
        }
    }

    /// An identical public name never substitutes for the captured line.
    pub fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Device(a), Self::Device(b)) => Arc::ptr_eq(a, b),
            (Self::Installed(a), Self::Installed(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    pub fn session_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.session_id(),
            Self::Installed(origin) => &origin.facts().session_id,
        }
    }

    pub fn conversation_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.conversation_id(),
            Self::Installed(origin) => &origin.facts().conversation_id,
        }
    }

    pub fn connection_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.connection_id(),
            Self::Installed(origin) => &origin.facts().connection_id,
        }
    }

    pub fn runtime_connection_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.runtime_connection_id(),
            Self::Installed(origin) => &origin.facts().runtime_connection_id,
        }
    }

    pub fn participant_id(&self) -> &str {
        match self {
            Self::Device(origin) => origin.participant_id(),
            Self::Installed(origin) => &origin.facts().participant_id,
        }
    }

    pub fn membership_epoch(&self) -> u64 {
        match self {
            Self::Device(origin) => origin.membership_epoch(),
            Self::Installed(origin) => origin.facts().membership_epoch,
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Device(origin) => origin.generation(),
            Self::Installed(origin) => origin.facts().generation,
        }
    }
}
