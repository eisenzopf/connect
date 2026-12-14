//! Exact installation-local SIP origins used by the consultation adapter.
//! A retained origin grants no media authority. Its original source must
//! be checked again during each operation that uses it.
use super::*;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) enum ReadyOrigin {
    InitialTelephone(Arc<crate::InitialTelephoneMediaOrigin>),
    Telephone(Arc<crate::TelephoneMediaOrigin>),
}
impl ReadyOrigin {
    fn key(&self) -> (&str, &str, u64) {
        match self {
            Self::InitialTelephone(o) => (o.connection_id(), o.runtime_connection_id(), 1),
            Self::Telephone(o) => {
                let route = o.snapshot();
                (
                    &route.connection_id,
                    &route.runtime_connection_id,
                    route.generation,
                )
            }
        }
    }
}

pub(crate) struct ReadyConnection {
    pub connection: SessionActiveConnection,
    pub epoch: u64,
    pub observed_at_millis: i64,
    pub capabilities: serde_json::Value,
    pub expires_at: i64,
}

impl Store {
    pub(crate) fn remember_session_ready(&self, origin: ReadyOrigin) -> Result<()> {
        let mut routes = self
            .session_ready_origins
            .lock()
            .map_err(|_| Error::storage())?;
        let (id, runtime, generation) = origin.key();
        if let Some(old) = routes.get(id) {
            let (_, previous, prior) = old.key();
            if generation < prior || generation == prior && runtime != previous {
                return Err(Error::forbidden());
            }
            if generation == prior {
                return Ok(());
            }
        } else if routes.len() >= self.limits.connections {
            return Err(Error::new(
                "capacity-exceeded",
                "SIP origin capacity exhausted",
            ));
        }
        routes.insert(id.into(), origin);
        Ok(())
    }

    pub(crate) fn forget_session_ready(&self, public: &str, runtime: &str, generation: u64) {
        let mut routes = self
            .session_ready_origins
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if routes
            .get(public)
            .is_some_and(|old| old.key() == (public, runtime, generation))
        {
            routes.remove(public);
        }
    }
}
