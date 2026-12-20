//! Current server reoffers and outcome-only custody for retained selectors.
use crate::{
    canonical_media::{self, reconciliation::Grant, Connection},
    canonical_runtime::Runtime,
};
use async_trait::async_trait;
use connect_store::{NativeStreamCommitted, NativeStreamLease, NativeStreamNoEffect, Store};
use rvoip_auth_core::{
    bearer::ValidatedBearer,
    sig9421::{PrincipalVerificationKey, ResolvedVerificationKey},
};
use rvoip_core::ids::ConnectionId;
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, AuthorizedEnvelope, DispatchError, ExchangeReplyAuthority},
    native_negotiation::NativeOfferError,
    native_requests::{NativeRequestPolicy, NativeRequestScope},
    native_subscriptions::{
        NativeSubscriptionAuthority, NativeSubscriptionNoEffect, NativeSubscriptionOutcome,
        NativeSubscriptionPlan, NativeSubscriptionPolicy,
    },
    payloads::Device,
    Envelope, Identifier, Scope,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;
struct Policy {
    _codec: crate::canonical_session_codecs::origins::Registration<
        crate::canonical_session_codecs::RequestOrigin,
    >,
    runtime: crate::back_reference::BackRef<Runtime>,
    entry: Arc<Connection>,
    domain: Arc<()>,
    attempt: Mutex<Option<Attempt>>,
    listener: Arc<crate::canonical_reconciliation_delivery::Listener>,
}
#[cfg(feature = "test-support")]
pub(crate) mod publisher_probe;
mod recording;
mod session;

use recording::{Captured, Recording};

struct Attempt {
    operation: String,
    lease: Option<Lease>,
    captured: Option<Arc<Recording>>,
}

enum Lease {
    Store(NativeStreamLease),
    Session(session::Observer),
}

struct Observation {
    domain: Arc<()>,
    operation: String,
    recording: Arc<Recording>,
}
impl Runtime {
    pub(crate) fn refresh_native_reconciliation(
        self: &Arc<Self>,
        id: &ConnectionId,
        result: &rvoip_uctp::v2::native::RefreshedNativeMedia,
        physical: &crate::canonical_runtime::Physical,
    ) -> Result<(), DispatchError> {
        let entry = self.media.entry(id).map_err(|_| DispatchError::Authority)?;
        let native = self
            .connection_native_adapter(id)
            .map_err(|_| DispatchError::Authority)?;
        let origin = result.request_origin(&native)?;
        let listener = self
            .install_reconciliation_delivery(entry.clone(), origin.clone(), physical)
            .map_err(|_| DispatchError::Authority)?;
        let codec = self
            .codec_origins
            .register(entry.origin.connection_id(), origin)
            .ok_or(DispatchError::Capacity)?;
        result.enable_subscriptions(
            &native,
            &self.core,
            Arc::new(Policy {
                _codec: codec,
                runtime: Arc::downgrade(self).into(),
                entry,
                domain: Arc::new(()),
                attempt: Mutex::new(None),
                listener,
            }),
        )
    }
    pub(crate) fn enable_native_reconciliation(
        self: &Arc<Self>,
        id: &ConnectionId,
        a: &AuthorizedEnvelope,
        physical: &crate::canonical_runtime::Physical,
    ) -> connect_protocol::Result<()> {
        let entry = self
            .media
            .entry(id)
            .map_err(|error| crate::canonical_native::registration_error(error.into()))?;
        let origin = self
            .connection_native_adapter(id)?
            .native_request_origin(id, a)
            .map_err(crate::canonical_native::registration_error)?;
        let listener =
            self.install_reconciliation_delivery(entry.clone(), origin.clone(), physical)?;
        self.ensure_native_recovery_worker()?;
        let policy = Arc::new(Policy {
            _codec: self
                .codec_origins
                .register(entry.origin.connection_id(), origin)
                .ok_or_else(connect_protocol::Error::storage)?,
            runtime: Arc::downgrade(self).into(),
            entry,
            domain: Arc::new(()),
            attempt: Mutex::new(None),
            listener,
        });
        self.connection_native_adapter(id)?
            .enable_native_subscriptions(&self.core, id, a, policy)
            .map_err(crate::canonical_native::registration_error)
    }
}
impl Policy {
    fn reconcile_body<'a>(
        &'a self,
        scope: &'a NativeRequestScope,
        plan: &'a NativeSubscriptionPlan,
        pending: Option<&'a str>,
        stop: CancellationToken,
    ) -> crate::back_reference::Work<'a, Result<NativeSubscriptionAuthority, DispatchError>> {
        Box::pin(async move {
            tracing::debug!(target:"connect_service::canonical_native_streams", revision=scope.stream_revision, "Native reconciliation requested");
            let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
            if runtime.stop.is_cancelled() {
                return Err(DispatchError::Closed);
            }
            {
                let state = self
                    .attempt
                    .try_lock()
                    .map_err(|_| DispatchError::Capacity)?;
                if let Some(attempt) = state.as_ref() {
                    if pending != Some(attempt.operation.as_str()) {
                        return Err(DispatchError::Capacity);
                    }
                    let recording = attempt
                        .captured
                        .as_ref()
                        .ok_or(DispatchError::Authority)?
                        .clone();
                    // This token authorizes historical observation only. It cannot
                    // enter the request, reply or MediaPolicy grant paths below.
                    return Ok(NativeSubscriptionAuthority {
                        operation: attempt.operation.clone(),
                        lease: AuthorityLease::holding(Observation {
                            domain: self.domain.clone(),
                            operation: attempt.operation.clone(),
                            recording,
                        }),
                    });
                }
            }
            if pending.is_some() {
                return Err(DispatchError::Authority);
            }
            let operation = format!("reconcile_{}", uuid::Uuid::new_v4().simple());
            let id = ConnectionId::from_string(self.entry.origin.runtime_connection_id());
            let controller = runtime
                .connection_native_adapter(&id)
                .map_err(|_| DispatchError::Authority)?
                .media_controller(&id)
                .map_err(|_| DispatchError::Authority)?;
            let grant = runtime.media.reconciliation_grant(
                self.domain.clone(),
                self.entry.clone(),
                scope,
                plan.clone(),
                &controller,
                operation.clone(),
                runtime.stop.clone(),
                stop.clone(),
            )?;
            let source = grant.source.subscription()?;
            let ticket = if source.session_owned() {
                #[cfg(feature = "test-support")]
                let probe = publisher_probe::observing(&runtime, &grant);
                grant.preflight_reconciliation(
                    &runtime.core,
                    #[cfg(feature = "test-support")]
                    |missing| {
                        if let Some(probe) = &probe {
                            probe.missing(missing.as_str());
                        }
                    },
                )?;
                #[cfg(feature = "test-support")]
                if let Some(probe) = &probe {
                    probe.entering();
                }
                let reserved = self.reserve(&runtime, grant.clone(), stop).await?;
                #[cfg(feature = "test-support")]
                if let Some(probe) = probe {
                    probe.reserved();
                }
                Some(reserved)
            } else {
                None
            };
            let mut state = self
                .attempt
                .try_lock()
                .map_err(|_| DispatchError::Capacity)?;
            if state.is_some() {
                return Err(DispatchError::Capacity);
            }
            let lease = match ticket {
                Some(ticket) => {
                    if !grant.matches(scope) {
                        return Err(DispatchError::Authority);
                    }
                    Lease::Session(ticket.expose()?)
                }
                None => {
                    let store = &runtime.media.store;
                    let lease = store
                        .begin_native_reconciliation(source, &operation, grant.descriptor()?)
                        .map_err(|_| DispatchError::Authority)?;
                    if let Err(error) = store.validate_native_reconciliation(source, &lease) {
                        let _ = store.fail_native_stream_without_effect(lease, error);
                        return Err(DispatchError::Authority);
                    }
                    Lease::Store(lease)
                }
            };
            *state = Some(Attempt {
                operation: operation.clone(),
                lease: Some(lease),
                captured: None,
            });
            Ok(NativeSubscriptionAuthority {
                operation,
                lease: canonical_media::reconciliation::lease(grant),
            })
        })
    }
}
impl Policy {
    fn observe_body<'a>(
        &'a self,
        scope: &'a NativeRequestScope,
        operation: &'a str,
        result: &'a Result<NativeSubscriptionOutcome, NativeOfferError>,
        held: Option<&'a AuthorityLease>,
        no_effect: Option<&'a NativeSubscriptionNoEffect>,
    ) -> crate::back_reference::Work<'a, Result<(), DispatchError>> {
        Box::pin(async move {
            if no_effect.is_some_and(|p| {
                result
                    .as_ref()
                    .err()
                    .is_none_or(|error| !p.matches(scope, operation, error))
            }) {
                return Err(DispatchError::Authority);
            }
            let held = held.ok_or(DispatchError::Authority)?;
            let historical = held.authority::<Observation>();
            let grant = held.authority::<Arc<Grant>>();
            if let Some(p) = historical {
                if !Arc::ptr_eq(&p.domain, &self.domain) || p.operation != operation {
                    return Err(DispatchError::Authority);
                }
            } else {
                let p = grant.ok_or(DispatchError::Authority)?;
                if !Arc::ptr_eq(&p.domain, &self.domain)
                    || p.operation != operation
                    || !Arc::ptr_eq(&p.scope.origin, &scope.origin)
                {
                    return Err(DispatchError::Authority);
                }
                // Historical result custody may outlive the permission/deadline that
                // allowed the possible effect. It confers no new media authority.
            }
            // The exact first observation must reach the worker even if a
            // metadata reader coincides with the exchange deadline.
            let mut state = self.attempt.lock().map_err(|_| DispatchError::Authority)?;
            let attempt = state
                .as_mut()
                .filter(|a| a.operation == operation)
                .ok_or(DispatchError::Authority)?;
            let captured = Captured::new(result, no_effect.is_some());
            if let Some(recording) = &attempt.captured {
                if historical.is_some_and(|p| !Arc::ptr_eq(&p.recording, recording)) {
                    return Err(DispatchError::Authority);
                }
                recording.acknowledge(&captured)?;
                *state = None;
                return Ok(());
            }
            let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
            let lease = attempt.lease.take().ok_or(DispatchError::Authority)?;
            let recording = Arc::new(Recording::new(captured));
            // Core finished this attempt's commit before its result came here.
            let bindings = match recording.captured {
                Captured::Success(revision, _) => grant.and_then(|g| g.committed(revision)),
                _ => None,
            };
            self.capture(&runtime, lease, recording.clone(), bindings)?;
            attempt.captured = Some(recording);
            Err(DispatchError::SubmissionUnknown)
        })
    }
}
#[async_trait]
impl NativeSubscriptionPolicy for Policy {
    fn skip_unchanged_reconciliation(&self) -> bool {
        let live = self.entry.origin.session_offer_live() == Some(true);
        #[cfg(feature = "test-support")]
        if live {
            connect_store::native_handoff_pilot_for_test::mark("session_unchanged_selection");
        }
        live
    }

    async fn reconcile(
        &self,
        scope: &NativeRequestScope,
        plan: &NativeSubscriptionPlan,
        pending: Option<&str>,
        cancellation: CancellationToken,
    ) -> Result<NativeSubscriptionAuthority, DispatchError> {
        #[cfg(feature = "test-support")]
        connect_store::native_handoff_pilot_for_test::mark("native_reconciliation_policy");
        self.reconcile_body(scope, plan, pending, cancellation)
            .await
    }
    fn observation_pending(&self, operation: &str) -> Option<Arc<tokio::sync::Notify>> {
        let state = self.attempt.lock().ok()?;
        state
            .as_ref()
            .filter(|a| a.operation == operation)?
            .captured
            .as_ref()?
            .pending()
    }

    fn confirm_parameters(
        &self,
        operation: &str,
        reply: &rvoip_uctp::v2::native_requests::NativeRequestReply,
    ) -> Result<(), DispatchError> {
        let grant = reply
            .authority::<Arc<Grant>>()
            .ok_or(DispatchError::Authority)?;
        if !Arc::ptr_eq(&grant.domain, &self.domain)
            || !grant.matches(reply.scope())
            || grant.operation != operation
            || !grant.resources
            || grant
                .proposal
                .lock()
                .map_err(|_| DispatchError::Authority)?
                .as_ref()
                .is_none_or(|request| !same_proposal(request, reply.proposal()))
        {
            return Err(DispatchError::Authority);
        }
        let held = self.attempt.lock().map_err(|_| DispatchError::Authority)?;
        let lease = held
            .as_ref()
            .filter(|a| a.operation == operation)
            .and_then(|a| a.lease.as_ref())
            .ok_or(DispatchError::Authority)?;
        match (lease, grant.source.subscription()?.session_owned()) {
            (Lease::Store(_), false) => Ok(()),
            (Lease::Session(observer), true) => observer
                .answer
                .as_ref()
                .ok_or(DispatchError::Authority)?
                .answered(operation, reply.scope().stream_revision)
                .map_err(|_| DispatchError::Authority),
            _ => Err(DispatchError::Authority),
        }
    }

    async fn observe(
        &self,
        scope: &NativeRequestScope,
        operation: &str,
        result: &Result<NativeSubscriptionOutcome, NativeOfferError>,
        held: Option<&AuthorityLease>,
        no_effect: Option<&NativeSubscriptionNoEffect>,
    ) -> Result<(), DispatchError> {
        self.observe_body(scope, operation, result, held, no_effect)
            .await
    }
}
#[async_trait]
impl NativeRequestPolicy for Policy {
    async fn authorize(
        &self,
        scope: &NativeRequestScope,
        proposal: &Envelope,
        held: Option<&AuthorityLease>,
    ) -> Result<AuthorityLease, DispatchError> {
        let held = held.ok_or(DispatchError::Authority)?;
        let grant = held
            .authority::<Arc<Grant>>()
            .ok_or(DispatchError::Authority)?;
        if !held.current() || !Arc::ptr_eq(&grant.domain, &self.domain) {
            return Err(DispatchError::Authority);
        }
        grant.authorize_proposal(scope, proposal)?;
        Ok(held.retained())
    }
}
pub(crate) fn reply(
    store: &Arc<Store>,
    stop: &CancellationToken,
    c: &ValidatedBearer,
    d: &Device,
    i: &Identifier,
    request: &Envelope,
    response: &Envelope,
    held: &AuthorityLease,
) -> Option<Result<ExchangeReplyAuthority, DispatchError>> {
    let grant = held.authority::<Arc<Grant>>()?;
    Some((|| {
        let source = &grant.source;
        let meta = source.credential_metadata();
        let device = source.peer_device();
        let issued = std::time::UNIX_EPOCH.checked_add(Duration::from_secs(meta.issued_at as u64));
        let proposal = grant
            .proposal
            .try_lock()
            .map_err(|_| DispatchError::Authority)?;
        if !held.current()
            || !grant.current()
            || stop.is_cancelled()
            || !Arc::ptr_eq(store, &grant.policy.store)
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                &c.principal,
                &grant.connection.principal,
            )
            || c.token_id.as_deref() != Some(meta.actor.credential_id.as_str())
            || c.issued_at != issued
            || i.as_str() != meta.actor.identity_id
            || d.id.as_str() != device.id
            || d.kind != device.kind
            || d.platform != device.platform
            || proposal.as_ref().is_none_or(|p| !same_proposal(p, request))
            || response.kind() != "connection.answer"
            || response.scope(Scope::Reply) != Some(request.id())
            || [
                Scope::Conversation,
                Scope::Session,
                Scope::Connection,
                Scope::Operation,
            ]
            .into_iter()
            .any(|s| request.scope(s) != response.scope(s))
            || response.original()["signature"]["keyid"] != source.signing_key_id()
            || response.original()["signature"]["alg"] != source.signing_key().algorithm.as_str()
        {
            return Err(DispatchError::Authority);
        }
        let p = &response.original()["payload"];
        let setup = &request.original()["payload"]["substrate_setup"];
        if p["substrate"].as_str() != Some(source.media().target().endpoint_transport.as_str())
            || p["substrate"] != request.original()["payload"]["substrate"]
            || p["by_participant"] != grant.connection.origin.participant_id()
            || p["substrate_setup"] != *setup
        {
            return Err(DispatchError::ReplyMismatch);
        }
        let answered=setup["streams"].as_array().ok_or(DispatchError::Authority)?.iter().map(|s|serde_json::json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str(){Some("sendonly")=>"recvonly",Some("recvonly")=>"sendonly",Some("sendrecv")=>"sendrecv",_=>"inactive"},"codec":s["codec"]})).collect::<Vec<_>>();
        if p["streams_answered"] != serde_json::json!(answered) {
            return Err(DispatchError::ReplyMismatch);
        }
        let current = source.signing_key();
        let key = PrincipalVerificationKey::from_current(
            &c.principal,
            source.signing_key_id().into(),
            ResolvedVerificationKey {
                public_key: current.public_key.clone(),
                algorithm: current.algorithm.as_str().into(),
                not_before: chrono::DateTime::from_timestamp(current.not_before, 0),
                expires_at: chrono::DateTime::from_timestamp(current.expires_at, 0),
                revoked: false,
            },
        )
        .map_err(|_| DispatchError::Authority)?;
        Ok(ExchangeReplyAuthority {
            lease: held.retained(),
            key,
        })
    })())
}
fn same_proposal(a: &Envelope, b: &Envelope) -> bool {
    a.kind() == b.kind()
        && a.expected_revision() == b.expected_revision()
        && a.original()["payload"] == b.original()["payload"]
        && [
            Scope::Conversation,
            Scope::Session,
            Scope::Connection,
            Scope::Operation,
        ]
        .into_iter()
        .all(|s| a.scope(s) == b.scope(s))
}
