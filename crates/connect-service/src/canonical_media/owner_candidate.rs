//! The ordinary pending exchange and the private replacement use different
//! Core IDs. Only the ordinary worker owns its original durable retirement.
use super::NativeMove;
use crate::canonical_native::workers::Pending;
use crate::canonical_runtime::Runtime;
use crate::session_runtime::durable_sink::AcceptedRef;
use connect_protocol::{transitions::TransitionIntent, Error, Result};
use connect_store::VerifiedEndpoint;
use rvoip_core::ids::ConnectionId;
use std::sync::Arc;

pub(crate) struct Destination {
    pub(crate) endpoint: Arc<VerifiedEndpoint>,
    pub(crate) provisional: Option<Arc<Pending>>,
}

impl Runtime {
    pub(crate) fn replacement_destination(&self, intent: &TransitionIntent) -> Result<Destination> {
        match intent {
            TransitionIntent::Replace {
                endpoint_id: Some(id),
                candidate_connid: None,
                ..
            } => Ok(Destination {
                endpoint: self.endpoints.verified(id).ok_or_else(Error::forbidden)?,
                provisional: None,
            }),
            TransitionIntent::Replace {
                endpoint_id: None,
                candidate_connid: Some(public),
                ..
            } => {
                let pending = self.native_workers.pending(public)?;
                let origin = pending.offer.origin();
                let id = ConnectionId::from_string(origin.runtime_connection_id());
                let projected = self
                    .session_owner
                    .get()
                    .and_then(|owner| owner.attached(public))
                    .ok_or_else(Error::forbidden)?;
                let entry = self.media.entry(&id).map_err(|_| Error::forbidden())?;
                if !Arc::ptr_eq(origin, &entry.origin)
                    || projected.runtime.as_str() != origin.runtime_connection_id()
                    || projected.membership_epoch != Some(origin.membership_epoch())
                    || !self.endpoints.current(pending.offer.endpoint())
                {
                    return Err(Error::forbidden());
                }
                Ok(Destination {
                    endpoint: pending.offer.endpoint().clone(),
                    provisional: Some(pending),
                })
            }
            _ => Err(Error::forbidden()),
        }
    }
}

impl NativeMove {
    /// Never signal the ordinary worker before this original has a durable
    /// receipt and the Session still requests preparation. Its worker joins
    /// Core cleanup and records the original attempt's known absence first.
    pub(crate) async fn retire_candidate(self: &Arc<Self>, accepted: &AcceptedRef) -> Result<()> {
        let Some(exact) = self.provisional.as_ref() else {
            return Ok(());
        };
        if accepted.key.replacement_id().as_ref() != Some(&self.original)
            || accepted.key.operation != self.operation
            || accepted.record_id.is_empty()
            || accepted.accepted_revision == 0
            || self.candidate.as_str() == exact.offer.origin().runtime_connection_id()
        {
            return Err(Error::forbidden());
        }
        let plan = self.clone();
        let runtime = tokio::task::spawn_blocking(move || plan.current())
            .await
            .map_err(|_| Error::storage())??;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        // Owner cancellation and claiming the offer are ordered by this
        // read turn. Never await a worker or cancel a token under its lock.
        let retiring = owner
            .read(self.slot, |session| {
                if !matches!(
                    session.phase(&self.original),
                    Some(connect_session_runtime::MovePhase::Preparing)
                ) || !self.controller.current()
                    || !self.membership.current()
                    || self.endpoint.withdrawn()
                {
                    return Err(Error::forbidden());
                }
                runtime.native_workers.claim_pending(
                    exact,
                    &self.cancel,
                    &runtime.stop,
                    self.deadline,
                )
            })
            .map_err(|_| Error::forbidden())??;
        let lane = retiring.await?;
        let origin = exact.offer.origin();
        let id = ConnectionId::from_string(origin.runtime_connection_id());
        if runtime.native_connection_live(&id) || owner.attached(origin.connection_id()).is_some() {
            return Err(Error::new(
                "reconciliation-required",
                "Provisional original cleanup remains unresolved",
            ));
        }
        lane.release()?;
        // Retirement invalidates the original media lifetime views. Wait
        // on those same two publications before the one Core reservation.
        // A withdrawn controller or expired source still wins this wait.
        self.admit_current_pair().await
    }
}
