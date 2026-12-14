//! Resolve exact physical ownership before either native metadata setter.
//! Adapter callbacks can inspect only immutable facts and the held grant.
use crate::{
    canonical_media::Connection,
    canonical_runtime::{Physical, Runtime},
    StoreInvocationAuthority,
};
use connect_protocol::{Error, Result};
use rvoip_core::staged_streams::MediaActivation;
use rvoip_core::{ids::ConnectionId, staged_streams::MediaOwner};
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, AuthorizedEnvelope, DispatchError},
    native_lifecycle::NativeLifecycleScope,
};
use std::sync::Arc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) struct Held {
    pub(crate) entry: Arc<Connection>,
    authorized: Arc<AuthorizedEnvelope>,
    read: Arc<connect_store::NativeMediaRead>,
    _owner: MediaOwner,
    pub(crate) revision: u64,
    deadline: Instant,
    physical: CancellationToken,
    stop: CancellationToken,
}
pub(crate) enum Source<'a> {
    Session(&'a connect_store::PreparedControl),
    Ledger(&'a connect_store::NativeStreamLease),
}

impl Held {
    pub(crate) fn prepare(
        runtime: &Arc<Runtime>,
        a: Arc<AuthorizedEnvelope>,
        source: Source<'_>,
        wire: &super::Intent,
        physical: &Physical,
        deadline: Instant,
    ) -> Result<Self> {
        let proof = a
            .authority::<StoreInvocationAuthority>()
            .and_then(|h| h.peer_guard())
            .ok_or_else(Error::forbidden)?;
        let (id, revision) = match &source {
            Source::Session(plan) if plan.intent() == wire => (
                plan.origin().runtime_connection_id(),
                plan.stream_revision(),
            ),
            Source::Ledger(lease) if wire.connection_id == lease.connection_id() => {
                (lease.runtime_connection_id(), lease.expected_revision())
            }
            _ => return Err(Error::forbidden()),
        };
        if wire.expected_revision != Some(revision) {
            return Err(Error::forbidden());
        }
        let entry = runtime
            .media
            .entry(&ConnectionId::from_string(id.to_owned()))
            .map_err(|_| Error::forbidden())?;
        let store = &runtime.media.store;
        let read = Arc::new(match source {
            Source::Session(plan) if Arc::ptr_eq(plan.origin(), &entry.origin) => {
                plan.local_update_read(store, proof)?
            }
            Source::Session(_) => return Err(Error::forbidden()),
            Source::Ledger(lease) => {
                store.native_stream_media_read_with_peer(&entry.origin, None, proof, lease)?
            }
        });
        // Resolve engine ownership before a native setter takes its
        // internal locks. The synchronous callback below only inspects held facts.
        let owner = entry
            .owner(read.target(), a.principal(), false)
            .map_err(|_| Error::forbidden())?;
        let owner = entry
            .activation()
            .map_err(|_| Error::forbidden())?
            .ok_or_else(Error::forbidden)?
            .current(owner)
            .map_err(|_| Error::forbidden())?;
        Ok(Self {
            entry,
            authorized: a,
            read,
            _owner: owner,
            revision,
            deadline,
            physical: physical.lifetime.clone(),
            stop: runtime.stop.clone(),
        })
    }
    pub(crate) fn current(&self) -> bool {
        self.read.current()
            && Instant::now() < self.deadline
            && !self.physical.is_cancelled()
            && !self.stop.is_cancelled()
            && !self.authorized.invocation_cancellation().is_cancelled()
            && self
                .authorized
                .authority::<StoreInvocationAuthority>()
                .and_then(|h| h.peer_guard())
                .is_some_and(|p| p.current())
    }
    pub(crate) fn authorize(
        &self,
        scope: &NativeLifecycleScope,
        a: &AuthorizedEnvelope,
    ) -> std::result::Result<AuthorityLease, DispatchError> {
        let origin = &self.entry.origin;
        let view = self.read.target();
        if !self.current()
            || !std::ptr::eq(a, self.authorized.as_ref())
            || a.envelope().expected_revision() != Some(self.revision)
            || scope.media.connection.as_str() != origin.runtime_connection_id()
            || scope.media.session.as_str() != origin.session_id()
            || scope.media.wire_conversation.as_deref() != Some(origin.conversation_id())
            || scope.media.wire_session != origin.session_id()
            || scope.media.wire_connection != origin.connection_id()
            || scope.media.owner != self.entry.principal.ownership_key()
            || scope.participant.as_str() != origin.participant_id()
            || scope.membership_epoch != origin.membership_epoch()
            || scope.device.as_str() != view.device_id
            || scope.endpoint.as_str() != view.connection.endpoint_id
            || scope.identity.as_str() != view.session.actor.identity_id
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                &scope.principal,
                &self.entry.principal,
            )
        {
            return Err(DispatchError::Authority);
        }
        let current = self.clone();
        Ok(AuthorityLease::checking(
            self.clone(),
            self.deadline,
            move || current.current(),
        ))
    }
}
