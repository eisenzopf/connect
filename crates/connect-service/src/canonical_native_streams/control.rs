//! Stage one command against the published Session connection. Replaying
//! an original never reserves another slot or obtains an engine handle.
use super::*;
use rvoip_uctp::v2::{
    native_capability_delivery::NativeCapabilityDeclaration,
    native_negotiation::PreparedNativeCapability,
};
mod chart;
use crate::{
    canonical_native::{finish_journal, Reply},
    peer_authority::Grant,
    session_runtime::{
        durable_sink::{DurableKeys, OperationKey},
        offer_journal::{
            Admission, Confirmation, Observation, Open, Pending, Registered, Reservation,
        },
        replace::control_capacity::StreamHold,
    },
};
use connect_durable as durable;
use connect_protocol::transitions::{OperationAction, OperationRecord};
use connect_session_runtime::connection::OfferOutcome;
use connect_session_runtime::connection::{ControlEffect, ControlTurn};
use connect_store::{ControlSlot, NativeReconciliationRead, PeerOperationClaim, PreparedControl};
use tokio_util::sync::CancellationToken;

enum Initiator<'a> {
    Signed(&'a AuthorizedEnvelope, &'a Physical),
    Reconciliation(&'a NativeReconciliationRead),
    Codec(&'a connect_store::NativeSessionCodecRead),
}

impl Initiator<'_> {
    fn check(&self, runtime: &Runtime, plan: &PreparedControl) -> Result<()> {
        match self {
            Self::Signed(envelope, physical) => physical_owner(runtime, envelope, physical, plan),
            Self::Reconciliation(source) => plan.check_reconciliation(&runtime.media.store, source),
            Self::Codec(source) => plan.check_runtime_codec(&runtime.media.store, source),
        }
    }
}

pub(super) enum Start {
    Reply(Reply),
    Dispatch(Armed),
}
pub(crate) struct Armed {
    pub(crate) prepared: PreparedControl,
    pub(crate) open: Open,
    pub(crate) registered: Registered,
    pub(crate) stop: CancellationToken,
    slot: ControlSlot,
    capacity: StreamHold,
}

fn reply(record: OperationRecord) -> Reply {
    Reply {
        record,
        answered: false,
    }
}

pub(super) fn query(id: &str) -> PeerOperationClaim {
    PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: id.into(),
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    }
}

/// How often one save of a control is handed in again after the writer gave
/// its group back.
const LOST_GROUPS: usize = crate::session_runtime::offer_journal::GIVEN_BACK;

/// For tests: the next acceptances of a control that are answered as if the
/// writer had given their group back.
#[cfg(feature = "test-support")]
#[derive(Default)]
pub(crate) struct LostGroups(std::sync::atomic::AtomicUsize);

#[cfg(feature = "test-support")]
impl LostGroups {
    pub(crate) fn arm(&self, count: usize) {
        self.0.store(count, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn left(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }

    fn take(&self) -> bool {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        self.0
            .fetch_update(AcqRel, Acquire, |left| left.checked_sub(1))
            .is_ok()
    }
}

fn rejected(error: durable::Error) -> Error {
    match error {
        durable::Error::Gone => Error::new("gone", "The original operation result expired"),
        durable::Error::Conflict(_) => {
            Error::new("conflict", "Operation ID already names a different control")
        }
        durable::Error::Busy => Error::new("authority-busy", "Control writer is busy"),
        durable::Error::Capacity => Error::new("capacity-exceeded", "Control journal is full"),
        durable::Error::Forbidden(_) => Error::forbidden(),
        _ => Error::storage(),
    }
}

fn physical_owner(
    runtime: &Runtime,
    a: &AuthorizedEnvelope,
    physical: &Physical,
    prepared: &PreparedControl,
) -> Result<()> {
    prepared.check(&runtime.media.store, proof(a)?)?;
    physical.validate(
        a,
        a.authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?,
    )?;
    let id = ConnectionId::from_string(prepared.origin().runtime_connection_id());
    let entry = runtime.media.entry(&id).map_err(|_| Error::forbidden())?;
    let transport = physical.binding.transport();
    let owns = if transport == rvoip_core::Transport::WebSocket {
        let peer = a.peer_admission().ok_or_else(Error::forbidden)?;
        entry.original_view.endpoint_transport
            == connect_protocol::provisioning::EndpointTransport::Webrtc
            && entry.origin.runtime_successor_current() != Some(false)
            && entry.origin.session_offer_live() == Some(true)
            && runtime
                .webrtc
                .get()
                .is_some_and(|host| host.adapter().is_peer_webrtc_preparation_current(&id, peer))
    } else {
        let binding = runtime
            .native_adapter(transport)?
            .physical_source(&id)
            .map_err(|_| Error::forbidden())?;
        Arc::ptr_eq(&binding, &physical.binding)
    };
    if !owns
        || !Arc::ptr_eq(&entry.origin, prepared.origin())
        || physical.lifetime.is_cancelled()
        || runtime.stop.is_cancelled()
        || a.invocation_cancellation().is_cancelled()
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

impl Armed {
    /// The UCTP exchange has released its preparation grant. The fresh
    /// signed proof may continue only this registered physical attempt.
    pub(crate) fn check_resumed<'a>(
        &self,
        runtime: &Runtime,
        authority: &'a StoreInvocationAuthority,
    ) -> Result<&'a connect_store::RuntimeOffer> {
        if self.stop.is_cancelled() || runtime.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        let grant = authority
            .guard::<Arc<Grant>>()
            .ok_or_else(Error::forbidden)?;
        let prior = grant
            .session_control_replay(authority.binding().credential_id(), self.prepared.intent())?
            .ok_or_else(Error::forbidden)?;
        if prior.scope.record != runtime.durable.ids().encode(self.open.op()) {
            return Err(Error::forbidden());
        }
        self.prepared
            .check_resumed(&runtime.media.store, &grant.proof, &prior.scope)?;
        Ok(&prior.scope)
    }

    pub(crate) fn deadline(&self) -> Instant {
        let remaining = self
            .prepared
            .expires_at()
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis())
            .max(0) as u64;
        Instant::now() + Duration::from_millis(remaining)
    }

    pub(crate) fn committing(&mut self, runtime: &Runtime, action: ControlEffect) -> Result<()> {
        let turn = self.permit(runtime, action, None)?;
        self.dispatch(turn, false)
    }

    /// The person has signed the answer to this selection's new offer. The
    /// Store lets them receive exactly the media it named.
    pub(crate) fn answered(&self, streams: &[serde_json::Value]) -> Result<()> {
        self.slot.offer(&self.prepared, streams)?.confirm()
    }

    pub(crate) fn dispatch_reconciliation(
        &mut self,
        runtime: &Runtime,
        source: &NativeReconciliationRead,
    ) -> Result<Option<Confirmation>> {
        self.prepared
            .check_reconciliation(&runtime.media.store, source)?;
        let turn = self.permit(runtime, ControlEffect::ReplaceProgram, Some(source))?;
        let resources = self.prepared.intent().payload["plan"]["resources_changed"]
            .as_bool()
            .ok_or_else(Error::forbidden)?;
        let answer = resources
            .then(|| self.registered.await_parameters())
            .transpose()?;
        self.dispatch(turn, resources)?;
        answer
            .map(|answer| {
                let streams = self.prepared.intent().payload["plan"]["streams"]
                    .as_array()
                    .ok_or_else(Error::forbidden)?;
                Ok(answer.adding(self.slot.offer(&self.prepared, streams)?))
            })
            .transpose()
    }

    fn dispatch(&mut self, turn: ControlTurn, awaiting_answer: bool) -> Result<()> {
        let (handle, effect) = self.open.begun()?;
        self.slot.dispatch(&self.prepared, handle, effect)?;
        // Even a cancellation that wins registration after this claim
        // must settle under the original chart turn as a definite refusal.
        self.open.bind_control_turn(turn)?;
        if !awaiting_answer {
            if let Err(error) = self.registered.committing() {
                self.slot.no_effect();
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) async fn finish(
        self,
        runtime: &Runtime,
        pending: Pending<durable::OperationRecord>,
    ) -> Result<Reply> {
        self.settle(runtime, pending, None)
            .await
            .map(|(reply, _)| reply)
    }

    pub(super) async fn settle(
        mut self,
        runtime: &Runtime,
        pending: Pending<durable::OperationRecord>,
        catalog: Option<PreparedNativeCapability>,
    ) -> Result<(Reply, Option<NativeCapabilityDeclaration>)> {
        self.settle_held(runtime, pending, catalog).await
    }

    // A signed parameter exchange needs to observe this exact registration
    // under a new policy read after publication, before dropping the slot.
    pub(super) async fn settle_held(
        &mut self,
        runtime: &Runtime,
        pending: Pending<durable::OperationRecord>,
        catalog: Option<PreparedNativeCapability>,
    ) -> Result<(Reply, Option<NativeCapabilityDeclaration>)> {
        let committed = finish_journal(runtime, &self.open, pending).await?;
        let mut installed = None;
        if let Some(prepared) = catalog {
            self.registered
                .publish_catalog(committed, &self.prepared, &mut self.slot, || {
                    installed = Some(prepared.publish())
                })?;
        } else {
            self.registered
                .publish_control(committed, &self.prepared, &mut self.slot)?;
        }
        let result = self
            .registered
            .status(&query(&self.prepared.intent().operation_id))?;
        match result.state {
            OperationState::Cancelled | OperationState::Failed => self.slot.no_effect(),
            OperationState::Completed | OperationState::Unknown => runtime.end_outdated_moves(),
            _ => return Err(Error::storage()),
        }
        self.capacity
            .completed(result.state == OperationState::Unknown)?;
        Ok((reply(result), installed))
    }

    pub(crate) async fn fail(self, runtime: &Runtime, outcome: OfferOutcome) -> Result<Reply> {
        let pending = self.open.settle(runtime.media.store.clone(), outcome)?;
        self.finish(runtime, pending).await
    }

    pub(super) fn check(
        &self,
        runtime: &Runtime,
        a: &AuthorizedEnvelope,
        physical: &Physical,
    ) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        physical_owner(runtime, a, physical, &self.prepared)
    }

    pub(crate) fn refused(&self) -> OfferOutcome {
        if self.stop.is_cancelled() {
            OfferOutcome::Cancelled
        } else if chrono::Utc::now().timestamp() >= self.prepared.expires_at() {
            OfferOutcome::Expired
        } else {
            OfferOutcome::Refused
        }
    }
}

impl Runtime {
    pub(super) async fn start_control(
        &self,
        a: &AuthorizedEnvelope,
        physical: &Physical,
        credential: &str,
    ) -> Result<Start> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        let grant = authority
            .guard::<Arc<Grant>>()
            .ok_or_else(Error::forbidden)?;
        let wire = intent(a.envelope())?;
        if let Some(prior) = grant.session_control_replay(credential, &wire)? {
            let answer = prior.respond(&query(&wire.operation_id));
            if !grant.proof.current()
                || a.invocation_cancellation().is_cancelled()
                || self.stop.is_cancelled()
            {
                return Err(Error::forbidden());
            }
            return Ok(Start::Reply(reply(answer?)));
        }
        let proof = proof(a)?;
        let store = &self.media.store;
        let prepared = store.prepare_session_control(proof)?;
        physical_owner(self, a, physical, &prepared)?;
        if physical.binding.transport() == rvoip_core::Transport::WebSocket {
            self.rtc_command_negotiated(a, &prepared)?;
        }
        let slot = prepared.reserve(store, proof)?;
        self.start_prepared(
            prepared,
            slot,
            Initiator::Signed(a, physical),
            a.invocation_cancellation().child_token(),
        )
        .await
    }

    /// Only the runtime can issue a reoffer. A terminal record cannot
    /// produce a new handle to the media adapter, even for identical input.
    pub(crate) async fn start_reconciliation(
        &self,
        prepared: PreparedControl,
        slot: ControlSlot,
        source: &NativeReconciliationRead,
        stop: CancellationToken,
    ) -> Result<Armed> {
        prepared.check_reconciliation(&self.media.store, source)?;
        match self
            .start_prepared(prepared, slot, Initiator::Reconciliation(source), stop)
            .await?
        {
            Start::Dispatch(armed) => Ok(armed),
            Start::Reply(_) => Err(Error::forbidden()),
        }
    }

    pub(crate) async fn start_codec_control(
        &self,
        prepared: PreparedControl,
        slot: ControlSlot,
        source: &connect_store::NativeSessionCodecRead,
        stop: CancellationToken,
    ) -> Result<Armed> {
        prepared.check_runtime_codec(&self.media.store, source)?;
        match self
            .start_prepared(prepared, slot, Initiator::Codec(source), stop)
            .await?
        {
            Start::Dispatch(armed) => Ok(armed),
            Start::Reply(_) => Err(Error::forbidden()),
        }
    }

    async fn start_prepared(
        &self,
        prepared: PreparedControl,
        slot: ControlSlot,
        initiator: Initiator<'_>,
        stop: CancellationToken,
    ) -> Result<Start> {
        let store = &self.media.store;
        let service = self.replacer.get().ok_or_else(Error::forbidden)?;
        let wire = prepared.intent();
        let (tenant, principal) = prepared.keys();
        let key = OperationKey {
            owner: prepared.owner().to_owned(),
            tenant: prepared.tenant().to_owned(),
            operation: wire.operation_id.clone(),
            keys: DurableKeys { tenant, principal },
        };
        let request = Admission::control(&prepared)?;
        let mut capacity =
            service.reserve_control(request.original()?, tenant, request.current_end)?;
        let mut lost = 0;
        let reservation = loop {
            #[cfg(feature = "test-support")]
            let asked = if self.lost_control_groups.take() {
                Err(durable::Error::Busy)
            } else {
                request
                    .clone()
                    .acceptance(&self.durable, store.clone())
                    .wait()
                    .await
            };
            #[cfg(not(feature = "test-support"))]
            let asked = request
                .clone()
                .acceptance(&self.durable, store.clone())
                .wait()
                .await;
            match asked {
                // The writer saves acceptances that arrive together as one
                // group, and gives the whole group back when it refuses one
                // of them. It answers the others busy only after proving
                // that nothing of the group was saved. Nothing was wrong
                // with this one, so it is handed in again under the same
                // operation ID, as long as its right is still good. The
                // writer's answer is what is waited for. A refused job can
                // be queued again by its owner, so the fixed number of
                // times is what ends this.
                Err(durable::Error::Busy)
                    if lost < LOST_GROUPS
                        && !stop.is_cancelled()
                        && chrono::Utc::now().timestamp() < prepared.expires_at()
                        && initiator.check(self, &prepared).is_ok() =>
                {
                    lost += 1;
                    tracing::debug!(
                        target: "connect_service::control_acceptance",
                        lost,
                        "A control's acceptance is handed in again after its group was given back"
                    );
                }
                Err(error) => {
                    if matches!(error, durable::Error::Gone | durable::Error::Conflict(_)) {
                        initiator.check(self, &prepared)?;
                    }
                    return Err(rejected(error));
                }
                Ok(done) => break done.value,
            }
        };
        let open = match reservation {
            Reservation::Replay(row) => {
                // An identical concurrent contender may have committed in
                // the interval after this command's signed classification.
                if !matches!(initiator, Initiator::Signed(..)) || !request.matches_record(&row) {
                    return Err(Error::forbidden());
                }
                let observation = Observation::stored(
                    &key,
                    self.durable.ids().encode(row.op),
                    row,
                    &self.durable,
                )?;
                if observation
                    .scope
                    .observed_generation
                    .is_some_and(|g| g != prepared.origin().generation())
                {
                    return Err(Error::forbidden());
                }
                let answer = observation.respond(&query(&wire.operation_id));
                initiator.check(self, &prepared)?;
                return Ok(Start::Reply(reply(answer?)));
            }
            Reservation::New(open) => open,
        };
        capacity.accepted();
        let registered = match service.offers().register(key, &open, stop.clone()) {
            Ok(active) => active,
            Err(error) => {
                finish_journal(
                    self,
                    &open,
                    open.settle(store.clone(), OfferOutcome::Refused)?,
                )
                .await?;
                capacity.completed(false)?;
                return Err(error);
            }
        };
        let armed = Armed {
            prepared,
            open,
            registered,
            stop,
            slot,
            capacity,
        };
        if !armed.prepared.revision_matches() {
            let pending = armed.open.stale_revision(store.clone())?;
            return armed.finish(self, pending).await.map(Start::Reply);
        }
        let current = || {
            !armed.stop.is_cancelled()
                && !self.stop.is_cancelled()
                && initiator.check(self, &armed.prepared).is_ok()
        };
        // The mark before dispatch is a second save, and the writer can
        // give its group back as well. A refusal here would be saved as
        // the command's final answer, so the mark is written again first.
        let mut lost = 0;
        let begun = loop {
            if !current() {
                break false;
            }
            #[cfg(feature = "test-support")]
            if self.lost_control_marks.take() {
                armed.open.lose_next_group_for_test();
            }
            match armed.open.begin().wait().await {
                Ok(_) => break current(),
                Err(durable::Error::Busy) if lost < LOST_GROUPS => lost += 1,
                Err(_) => break false,
            }
        };
        if !begun {
            let outcome = armed.refused();
            return armed.fail(self, outcome).await.map(Start::Reply);
        }
        Ok(Start::Dispatch(armed))
    }
}
