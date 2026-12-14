//! Verify the requested quality interval before the adapter publishes it.
use crate::{
    canonical_native_streams::metadata::{Held, Source},
    canonical_runtime::{Physical, Runtime},
};
use connect_protocol::{Error, Result};
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, AuthorizedEnvelope, DispatchError},
    native_lifecycle::NativeLifecycleScope,
    native_quality::NativeQualityConfigPolicy,
};
use std::sync::Arc;
use tokio::time::Instant;

pub(crate) struct Invocation {
    held: Held,
    interval_ms: u64,
}

impl Invocation {
    pub(crate) fn prepare(
        runtime: &Arc<Runtime>,
        a: Arc<AuthorizedEnvelope>,
        source: Source<'_>,
        physical: &Physical,
        deadline: Instant,
    ) -> Result<Self> {
        let wire = crate::canonical_native_streams::intent(a.envelope())?;
        let interval_ms = wire.quality_interval_ms().ok_or_else(Error::forbidden)?;
        Ok(Self {
            held: Held::prepare(runtime, a, source, &wire, physical, deadline)?,
            interval_ms,
        })
    }
}
impl NativeQualityConfigPolicy for Invocation {
    fn authorize(
        &self,
        scope: &NativeLifecycleScope,
        a: &AuthorizedEnvelope,
        interval_ms: u64,
    ) -> std::result::Result<AuthorityLease, DispatchError> {
        if interval_ms != self.interval_ms {
            return Err(DispatchError::Authority);
        }
        self.held.authorize(scope, a)
    }
}
