//! Every writable Store handle on an installation participates, including
//! administration handles opened before a pilot transfers a live Session.
use super::install_session_owner_triggers;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Default)]
pub(crate) struct Primaries {
    enabled: bool,
    unregistered: usize,
}

pub(crate) struct Primary {
    installation: Arc<Mutex<Primaries>>,
    registered: AtomicBool,
}

impl Primary {
    pub(crate) fn opened(c: &Connection, installation: Arc<Mutex<Primaries>>) -> Result<Self> {
        let requested = std::env::var_os("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").as_deref()
            == Some(std::ffi::OsStr::new("rust-owner"));
        let mut state = installation.lock().map_err(|_| Error::storage())?;
        let enabled = state.enabled || requested;
        if enabled {
            install_session_owner_triggers(c)?;
            state.enabled = true;
        } else {
            state.unregistered += 1;
        }
        drop(state);
        Ok(Self {
            installation,
            registered: AtomicBool::new(enabled),
        })
    }

    pub(crate) fn register(&self, c: &Connection, transferring: bool) -> Result<()> {
        let mut state = self.installation.lock().map_err(|_| Error::storage())?;
        if !self.registered.load(Ordering::Acquire) {
            install_session_owner_triggers(c)?;
            state.unregistered -= 1;
            self.registered.store(true, Ordering::Release);
        }
        state.enabled = true;
        // A previously opened unregistered handle could already hold a borrowed
        // Connection. It must explicitly register or close before transfer.
        if transferring && state.unregistered != 0 {
            return Err(Error::new(
                "authority-busy",
                "A live Store writer has not registered Session ownership changes",
            ));
        }
        Ok(())
    }
}

impl Drop for Primary {
    fn drop(&mut self) {
        if !self.registered.load(Ordering::Relaxed) {
            // A poisoned registry already refuses every future transfer.
            if let Ok(mut state) = self.installation.lock() {
                state.unregistered -= 1;
            }
        }
    }
}
