//! One tracked ordinary offer from a scoped acceptance through physical
//! retirement. Only the worker holds dispatch and terminal publication rights.
use super::*;
mod settlement;
use crate::session_runtime::{
    durable_sink::{DurableKeys, OperationKey},
    offer_journal::{Admission, Observation, Open, Registered, Reservation},
};
use connect_durable as durable;
use connect_session_runtime::connection::OfferOutcome;
use connect_store::{PeerAuthorityGuard, PeerOperationClaim, PreparedOffer, SessionOfferLease};
pub(crate) use settlement::{
    answered as answered_save, attempt as attempt_journal, finish as finish_journal, Owed, Saving,
};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio_util::sync::CancellationToken;

pub(super) enum Start {
    Replay(Reply),
    New(Arc<Running>),
}

pub(crate) struct Running {
    pub(super) lease: SessionOfferLease,
    pub(super) admission: Admission,
    open: Open,
    registered: Registered,
    key: OperationKey,
    pub(super) stop: CancellationToken,
    done: AtomicBool,
}

fn rejected(error: durable::Error) -> Error {
    match error {
        durable::Error::Gone => Error::new("gone", "The original operation result expired"),
        durable::Error::Conflict(_) => Error::new("conflict", "Original offer conflicts"),
        durable::Error::Busy => Error::new("authority-busy", "Offer writer is busy"),
        durable::Error::Capacity => Error::new("capacity-exceeded", "Offer journal is full"),
        durable::Error::Forbidden(_) => Error::forbidden(),
        _ => Error::storage(),
    }
}

fn query(operation: &str) -> PeerOperationClaim {
    PeerOperationClaim {
        action: connect_protocol::transitions::OperationAction::Get {
            operation_id: operation.into(),
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    }
}

fn response(
    writer: &Arc<durable::Durable>,
    key: &OperationKey,
    id: String,
    row: durable::OperationRecord,
) -> Result<OperationRecord> {
    Observation::stored(key, id, row, writer)?.respond(&query(&key.operation))
}

/// A cancelled offer is no longer an exchange. Its status remains
/// observable through operation.get under the current grant.
fn retry(runtime: &Runtime, key: &OperationKey, row: durable::OperationRecord) -> Result<Reply> {
    let id = runtime.durable.ids().encode(row.op);
    let service = runtime.replacer.get().ok_or_else(Error::forbidden)?;
    let record = match service.offers().observe(key)? {
        Some(live) => {
            if live.scope.record != id || live.scope.accepted_revision != row.accepted_revision {
                return Err(Error::forbidden());
            }
            live.respond(&query(&key.operation))?
        }
        None => response(&runtime.durable, key, id, row)?,
    };
    if record.cancel_requested || record.state == OperationState::Cancelled {
        return Err(Error::forbidden());
    }
    Ok(Reply {
        record,
        answered: false,
    })
}

fn key(prepared: &PreparedOffer) -> Result<OperationKey> {
    let (tenant, principal) = prepared.keys().ok_or_else(Error::forbidden)?;
    Ok(OperationKey {
        owner: prepared.view().session.actor.identity_id.clone(),
        tenant: prepared.session_tenant()?.to_owned(),
        operation: prepared.intent().operation_id.clone(),
        keys: DurableKeys { tenant, principal },
    })
}

impl Running {
    pub(super) async fn start(
        runtime: &Runtime,
        proof: &PeerAuthorityGuard,
        prepared: &PreparedOffer,
        stop: CancellationToken,
    ) -> Result<Start> {
        let store = &runtime.media.store;
        let replacer = runtime.replacer.get().ok_or_else(Error::forbidden)?;
        let key = key(prepared)?;
        let until = proof.expires_at().min(chrono::Utc::now().timestamp() + 30);
        let admission = Admission::from_signed(prepared, until)?;
        if stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        prepared.check_session_admission(store, proof)?;
        let mut receipt = admission
            .clone()
            .acceptance(&runtime.durable, store.clone());
        let reservation = match receipt.wait().await {
            Err(error) => {
                if matches!(error, durable::Error::Gone | durable::Error::Conflict(_)) {
                    prepared.check_session_admission(store, proof)?;
                }
                return Err(rejected(error));
            }
            Ok(done) => done.value,
        };
        let open = match reservation {
            Reservation::Replay(row) => {
                if !admission.matches_record(&row) {
                    return Err(Error::forbidden());
                }
                // accept_with_source matched the original command, signed
                // digest, issuer, audience and membership. Never dispatch.
                let answer = retry(runtime, &key, row);
                prepared.check_session_admission(store, proof)?;
                return answer.map(Start::Replay);
            }
            Reservation::New(open) => open,
        };
        let registered = match replacer.offers().register(key.clone(), &open, stop.clone()) {
            Ok(registered) => registered,
            Err(error) => {
                settlement::finish(
                    runtime,
                    &open,
                    open.settle(store.clone(), OfferOutcome::Refused)?,
                )
                .await?;
                return Err(error);
            }
        };
        let begin = async {
            prepared.check_session_admission(store, proof)?;
            let mut pending = open.begin();
            pending.wait().await.map_err(rejected)?;
            let (handle, signal) = open.begun()?;
            let dispatch = runtime
                .durable
                .claim_offer(handle, signal)
                .map_err(rejected)?;
            store.session_offer_lease(prepared, proof, dispatch)
        }
        .await;
        let lease = match begin {
            Ok(lease) => lease,
            Err(error) => {
                let outcome = if stop.is_cancelled() {
                    OfferOutcome::Cancelled
                } else {
                    OfferOutcome::Refused
                };
                let row = settlement::finish(runtime, &open, open.settle(store.clone(), outcome)?)
                    .await?;
                registered.publish(row)?;
                return Err(error);
            }
        };
        Ok(Start::New(Arc::new(Self {
            lease,
            admission,
            open,
            registered,
            key,
            stop,
            done: AtomicBool::new(false),
        })))
    }

    pub(crate) fn replay(
        &self,
        store: &connect_store::Store,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        self.lease.check_replay(store, credential, proof)?;
        if self.stop.is_cancelled() || self.done.load(Ordering::Acquire) {
            return Err(Error::forbidden());
        }
        let record = self.registered.status(&query(&self.key.operation))?;
        if record.record_id != self.lease.origin().offer_record_id()
            || record.cancel_requested
            || record.state != OperationState::Preparing
        {
            return Err(Error::forbidden());
        }
        self.lease.check_replay(store, credential, proof)?;
        Ok(record)
    }

    pub(crate) fn registered(&self) -> Result<()> {
        self.open.registered(&self.lease)
    }

    pub(crate) fn committing(&self) -> Result<()> {
        if !self.lease.current() {
            return Err(Error::forbidden());
        }
        self.registered.committing()
    }

    pub(crate) async fn ready(
        &self,
        runtime: &Runtime,
        expected: &NativeReadyObservation,
        bindings: &[connect_protocol::native_streams::CodecBinding],
    ) -> Result<OperationRecord> {
        if !self.lease.current() {
            return Err(Error::forbidden());
        }
        let pending = self
            .open
            .ready(runtime.media.store.clone(), expected, bindings)?;
        let done = settlement::finish(runtime, &self.open, pending).await?;
        self.done.store(true, Ordering::Release);
        self.lease.publish_ready_with(&done, Some(bindings))?;
        let record = response(
            &runtime.durable,
            &self.key,
            self.lease.origin().offer_record_id().to_owned(),
            done.clone(),
        )?;
        self.registered.publish(done)?;
        Ok(record)
    }

    /// Called only after positive evidence that this exact engine route
    /// has ended. A failed or cancelled negotiation must not stay open.
    pub(crate) async fn released(
        &self,
        runtime: &Runtime,
        fact: Option<&connect_session_runtime::connection::ConnectionFact>,
        command: Option<crate::canonical_native_streams::end::Waiting>,
    ) -> Result<()> {
        self.lease.retire();
        if self.done.load(Ordering::Acquire) {
            let fact = fact.ok_or_else(|| {
                Error::new(
                    "reconciliation-required",
                    "Missing original Session retirement",
                )
            })?;
            // The release itself must be recorded even when its streams have
            // no readable description. They are then unavailable, not ended.
            let ended = self.lease.ended_streams().unwrap_or_default();
            return settlement::retire(runtime, &self.open, fact, &ended, command).await;
        }
        let outcome = if self.stop.is_cancelled() {
            OfferOutcome::Cancelled
        } else if chrono::Utc::now().timestamp() >= self.lease.expires_at() {
            OfferOutcome::Expired
        } else {
            OfferOutcome::Failed
        };
        let receipt = self.open.settle(runtime.media.store.clone(), outcome)?;
        let result = settlement::finish(runtime, &self.open, receipt).await?;
        self.done.store(true, Ordering::Release);
        self.registered.publish(result)
    }
}

impl Running {
    pub(super) async fn closed_replay(
        runtime: &Runtime,
        a: &AuthorizedEnvelope,
        physical: &Physical,
        credential: &str,
    ) -> Result<Reply> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(a, authority)?;
        let grant = proof(a)?;
        let store = &runtime.media.store;
        let prepared = store.plan_session_offer(credential, grant)?;
        let transport = attempt::offer_transport(physical, grant)?;
        if prepared.view().endpoint_transport != transport {
            return Err(Error::forbidden());
        }
        let key = key(&prepared)?;
        let admission = Admission::from_signed(&prepared, grant.expires_at())?;
        let owner = durable::PrincipalKey::new(
            durable::TenantKey::new(key.keys.tenant),
            key.keys.principal,
        );
        let op = key.operation.clone();
        let row = runtime
            .durable
            .read(move |r| r.operation(owner, op.as_bytes()))
            .await
            .map_err(rejected)?
            .value
            .ok_or_else(|| Error::new("conflict", "Connection name is in use"))?;
        prepared.check_session_admission(store, grant)?;
        if !admission.matches_record(&row) {
            return Err(Error::new("conflict", "Original offer conflicts"));
        }
        retry(runtime, &key, row)
    }
}

#[test]
fn no_offer_room_is_distinct_from_contention_and_authority_loss() {
    assert_eq!(rejected(durable::Error::Capacity).code, "capacity-exceeded");
    assert_eq!(rejected(durable::Error::Busy).code, "authority-busy");
    assert_eq!(
        rejected(durable::Error::Forbidden("withdrawn")).code,
        "forbidden"
    );
}
