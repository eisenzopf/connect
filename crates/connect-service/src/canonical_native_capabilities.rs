//! Receive an endpoint declaration under its actual original native authority.
//! No codec, route, assurance or permission is changed by this metadata receipt.
use crate::{
    canonical_media::Connection,
    canonical_native_streams::metadata::{Held, Source},
    canonical_runtime::{Physical, Runtime},
};
use connect_protocol::{Error, Result};
use rvoip_core::{ids::ConnectionId, staged_streams::StreamController};
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, AuthorizedEnvelope, DispatchError},
    native_capabilities::NativeCapabilityDeclarationPolicy,
    native_lifecycle::NativeLifecycleScope,
};
use std::sync::Arc;
use tokio::time::Instant;

pub(crate) struct Received {
    held: Held,
    descriptor: serde_json::Value,
    controller: Arc<StreamController>,
}
impl Received {
    pub(crate) fn prepare(
        runtime: &Arc<Runtime>,
        a: Arc<AuthorizedEnvelope>,
        control: &connect_store::PreparedControl,
        physical: &Physical,
        deadline: Instant,
    ) -> Result<Self> {
        let wire = crate::canonical_native_streams::intent(a.envelope())?;
        if wire.command != connect_protocol::native_streams::Command::Advertise {
            return Err(Error::forbidden());
        }
        // A self-declared assurance label cannot change or overstate the real
        // verified credential. Missing labels carry no assurance assertion.
        if wire.payload["capabilities"]
            .get("identity_assurance_offered")
            .is_some_and(|v| v.as_str() != Some(a.principal().assurance.kind()))
        {
            return Err(Error::new(
                "forbidden-for-assurance-level",
                "Advertised assurance differs from the authenticated peer",
            ));
        }
        let held = Held::prepare(
            runtime,
            a.clone(),
            Source::Session(control),
            &wire,
            physical,
            deadline,
        )?;
        let id = ConnectionId::from_string(held.entry.origin.runtime_connection_id());
        let adapter = runtime.connection_native_adapter(&id)?;
        let bound = adapter
            .physical_source(&id)
            .map_err(|_| Error::forbidden())?;
        let controller = adapter
            .media_controller(&id)
            .map_err(|_| Error::forbidden())?;
        if !Arc::ptr_eq(&bound, &physical.binding)
            || !controller.matches_data_credential(a.principal())
        {
            return Err(Error::forbidden());
        }
        let received = Self {
            held,
            descriptor: wire.payload["capabilities"].clone(),
            controller,
        };
        if !received.current() {
            return Err(Error::forbidden());
        }
        Ok(received)
    }
    pub(crate) fn entry(&self) -> Arc<Connection> {
        self.held.entry.clone()
    }
    pub(crate) fn current(&self) -> bool {
        self.held.current() && self.controller.revision() == self.held.revision
    }
}
impl NativeCapabilityDeclarationPolicy for Received {
    fn authorize(
        &self,
        scope: &NativeLifecycleScope,
        a: &AuthorizedEnvelope,
        descriptor: &serde_json::Value,
    ) -> std::result::Result<AuthorityLease, DispatchError> {
        if descriptor != &self.descriptor {
            return Err(DispatchError::Authority);
        }
        self.held.authorize(scope, a)
    }
}
