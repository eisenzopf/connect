//! E-b: the replacement target's allocation, start and decoder readiness for
//! runtime-owned replaces, through connect-media's C3 core
//! (`connect_media::replace::target`).
//!
//! The target-side preparation, allocation and start values the core reads
//! are built at allocation from the owner's [`OwnerScope`], the endpoint the
//! signed target proved ([`TargetEndpoint`]) and the target's registry view
//! ([`TargetView`]), and kept in owner memory only ([`TargetLive`]). Under
//! D6 every phase here is owner memory: nothing on this path writes to the
//! Store or to connect-durable (the durable records are accept, effect-begin
//! and finish, made elsewhere). Readiness reaches the Session owner through
//! [`Replacer::ready`]; a lost target through [`Replacer::target_lost`].
//!
//! Adapter obligations B1–B5 (validator review of the old `readiness.rs`)
//! are checked here, each with a counter-test:
//! - B1 marker profile and physical transport;
//! - B2 the record names a live original;
//! - B3 the WebRTC reservation matches the WebSocket transport and the
//!   physical binding is the allocation's own;
//! - B4 the start exists (else not-ready) and so does its readiness gate;
//! - B5 the physical binding validated for this invocation (the adapter
//!   runs `Physical::validate` and hands the result in; false refuses).
use super::*;
#[cfg(test)]
use connect_media::replace::control::ParticipantControl;
use connect_media::replace::live::{
    Allocation, ConnectionProjection, NativeMedia, Preparation, ReadyInputs, SessionProjection,
    SourceMedia, TargetMedia,
};
use connect_media::replace::target::{
    self as core, AllocationStep, Observed, Physical, PhysicalTransport, Preroll, ReadyFacts,
    ReadyGate, Refusal, StartOffer, StartStep, Stream, TargetOffer, TargetState,
};
use connect_media::replace::Lease;
use connect_protocol::connection_control::{OfferIntent, PreparedConnection};
use connect_protocol::provisioning::IdentityKind;
use connect_protocol::session_control::SessionView;

/// The readiness marker profile (B1).
pub(crate) const READY_PROFILE: &str = "connect-replacement-ready-v1";

/// Provisioned endpoint configuration, read only (boundary entry 12:
/// provisioned endpoint config read, transition until provisioning
/// switches). The identity that owns the endpoint, and the endpoint.
pub(crate) trait TargetEndpoints {
    fn endpoint(&self, endpoint_id: &str) -> Option<(String, TargetEndpoint)>;
}

/// The target's registry view at allocation: the Session and the target
/// connection as the connection registry projected them for the signed
/// target, and the signing identity's kind from its credential binding.
#[derive(Clone, Debug)]
pub(crate) struct TargetView {
    pub(crate) session: SessionView,
    pub(crate) conversation_revision: u64,
    pub(crate) connection: PreparedConnection,
    pub(crate) accepted_capabilities: serde_json::Value,
    pub(crate) kind: IdentityKind,
}

/// One signed target invocation as the adapter received it.
#[derive(Clone)]
pub(crate) struct TargetArrival {
    pub(crate) original: OriginalId,
    pub(crate) intent: OfferIntent,
    /// The authenticated identity that signed the offer.
    pub(crate) principal: String,
    /// The device of the signed binding (its authenticated peer key), never
    /// a value the offer names.
    pub(crate) device: String,
    pub(crate) physical: Physical,
    /// B5: `Physical::validate` held for this invocation.
    pub(crate) physical_valid: bool,
    /// The WebRTC binding the adapter reserved for a WebSocket target.
    pub(crate) webrtc: Option<u64>,
    pub(crate) webrtc_host: bool,
    /// Unix seconds.
    pub(crate) now: i64,
}

/// What the start's readiness gate is built from (the accepted plan).
pub(crate) struct GatePlan {
    pub(crate) streams: Vec<Stream>,
    pub(crate) mapped: Option<Vec<String>>,
    pub(crate) counted_video_required: bool,
    pub(crate) nonce: String,
}

/// The exact lease and decoder gate issued once before transport IO.
pub(crate) struct StartWork {
    slot: SlotRef,
    original: OriginalId,
    lease: Lease,
    pub(crate) until: i64,
    pub(crate) gate: Option<ReadyGate>,
}

/// One readiness observation as the adapter received it.
pub(crate) struct ReadyArrival<'a> {
    pub(crate) original: OriginalId,
    /// `replacement_preparation.profile` of the signed offer (B1).
    pub(crate) profile: &'a str,
    pub(crate) physical: Physical,
    /// B5.
    pub(crate) physical_valid: bool,
    pub(crate) webrtc: Option<u64>,
    pub(crate) observation: &'a serde_json::Value,
    pub(crate) facts: ReadyFacts,
    pub(crate) audio: Option<&'a dyn Preroll>,
    pub(crate) video: Option<&'a dyn Preroll>,
    /// Unix seconds.
    pub(crate) now: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TargetReply {
    /// Done now.
    Done,
    /// The same signed request again: answered from owner state, no effect.
    Replay,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReadyReply {
    /// Captured; the owner was told once every gate input held.
    Captured { observed: bool },
    /// This exact observation was already accepted.
    Replay,
}

/// The target side of one replace, in owner memory only.
pub(super) struct TargetLive {
    state: TargetState,
    preparation: Arc<Preparation>,
    allocation: Arc<Allocation>,
    target: ConnectionProjection,
    start: Option<Arc<TargetMedia>>,
    start_lease: Option<Lease>,
    ready: ReadyInputs,
    /// The binding the allocation settled on and the WebRTC reservation it
    /// made (B3).
    allocated: Option<(Physical, Option<u64>)>,
    gate: Option<ReadyGate>,
}

impl TargetLive {
    /// The snapshot's target side.
    pub(super) fn side(&self) -> connect_media::replace::TargetSide {
        connect_media::replace::TargetSide {
            preparation: self.preparation.clone(),
            allocation: self.allocation.clone(),
            start: self.start.clone(),
            ready: self.ready.clone(),
        }
    }
}

fn projection(
    session: &SessionProjection,
    connection: &PreparedConnection,
    runtime: &str,
    endpoint: &TargetEndpoint,
    accepted: &serde_json::Value,
) -> ConnectionProjection {
    ConnectionProjection {
        session: session.clone(),
        connection: connection.clone(),
        runtime_connection_id: runtime.to_owned(),
        device_id: endpoint.device_id.clone(),
        endpoint_address: endpoint.address.clone(),
        endpoint_transport: endpoint.transport.clone(),
        endpoint_capabilities: endpoint.capabilities.clone(),
        accepted_capabilities: accepted.clone(),
        presence_role: session.actor.role.clone(),
        offer: serde_json::Value::Null,
        private_consultation: None,
        handoff_preparation: false,
        publication_suspended: false,
    }
}

/// An owner-held connection as a projection: IDs and generation from the
/// owner; device and address fields the owner does not hold stay empty
/// (C3 reads only the context, the actor, the target's transport and the
/// expiries).
#[cfg(test)]
fn owned(
    session: &SessionProjection,
    scope: &OwnerScope,
    connection: &OwnerConnection,
    endpoint: &TargetEndpoint,
    expires_at: i64,
) -> NativeMedia {
    let prepared = PreparedConnection {
        connection_id: connection.connection_id.clone(),
        conversation_id: scope.conversation_id.clone(),
        session_id: scope.session_id.clone(),
        participant_id: scope.participant_id.clone(),
        membership_epoch: scope.membership_epoch,
        endpoint_id: String::new(),
        generation: connection.generation,
        revision: 0,
        state: "active".into(),
    };
    let mut target = projection(
        session,
        &prepared,
        &connection.runtime_connection_id,
        endpoint,
        &serde_json::Value::Null,
    );
    target.device_id.clear();
    target.endpoint_address.clear();
    target.endpoint_capabilities.clear();
    NativeMedia {
        target,
        source: None,
        snapshot_stamp: None,
        packet_epoch: None,
        permits_subscriptions: true,
        expires_at,
    }
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    fn targets(&self) -> std::sync::MutexGuard<'_, HashMap<OriginalId, TargetLive>> {
        self.targets.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn leases(&self) -> std::sync::MutexGuard<'_, LiveGenerations> {
        self.leases.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// B2: the replace is live here, accepted and not finished. Its
    /// deadline (Unix seconds), whether a cancel was requested, and its
    /// successor and required tracks.
    fn live_original(
        &self,
        original: &OriginalId,
    ) -> Result<(i64, bool, ConnectionId, Vec<TrackKey>), Refusal> {
        let live = self.lock();
        let entry = live.get(original).ok_or_else(Refusal::forbidden)?;
        if entry.accepted.is_none() || entry.finished.is_some() || entry.replayed.is_some() {
            return Err(Refusal::forbidden());
        }
        let deadline = entry
            .record
            .expires_at
            .map_or(i64::MIN, |ms| ms.div_euclid(1000));
        Ok((
            deadline,
            entry.cancel_requested,
            entry.new.clone(),
            entry.required.clone(),
        ))
    }

    /// Build the target-side values once, at the first allocation, from the
    /// owner's scope, the bound endpoint and the target's registry view.
    fn prepare_target(
        &self,
        original: &OriginalId,
        endpoint: &TargetEndpoint,
        view: &TargetView,
        intent: &OfferIntent,
        deadline: i64,
    ) -> Result<(), Refusal> {
        if self.targets().contains_key(original) {
            return Ok(());
        }
        let (held, successor) = self
            .lock()
            .get(original)
            .map(|l| (Held::of(l), l.new.clone()))
            .ok_or_else(Refusal::forbidden)?;
        let membership = self
            .membership(held.slot, &held.participant, &held.old)
            .ok_or_else(Refusal::forbidden)?;
        let scope = self
            .owner_scope(&held, &membership)
            .ok_or_else(Refusal::forbidden)?;
        // The actor is the owner's membership of the moving participant,
        // never the request's.
        let actor = crate::session_runtime::replace_media_adapter::member_view(
            &membership,
            &scope.identity_id,
            &scope.conversation_id,
            view.kind.clone(),
        )
        .ok_or_else(Refusal::forbidden)?;
        let session = SessionProjection {
            session: view.session.clone(),
            actor,
            conversation_revision: view.conversation_revision,
            present: membership.present,
        };
        let context = ReplaceContext::of(&scope, endpoint);
        let (source, retained, target_generation) = match &held.scope.native {
            Some(plan) => {
                plan.current().map_err(|_| Refusal::forbidden())?;
                (
                    plan.source.project_replacement_leg(
                        &scope.source,
                        deadline,
                        plan.private_consultation(),
                    )?,
                    plan.retained.project_replacement_leg(
                        &scope.retained,
                        deadline,
                        plan.private_consultation(),
                    )?,
                    view.connection.generation,
                )
            }
            #[cfg(test)]
            None => (
                owned(&session, &scope, &scope.source, endpoint, deadline),
                owned(&session, &scope, &scope.retained, endpoint, deadline),
                scope
                    .source
                    .generation
                    .checked_add(1)
                    .ok_or_else(Refusal::forbidden)?,
            ),
            #[cfg(not(test))]
            None => return Err(Refusal::forbidden()),
        };
        let source_generation = source.target.connection.generation;
        if source_generation.checked_add(1) != Some(target_generation) {
            return Err(Refusal::forbidden());
        }
        let source_session = source.target.session.clone();
        let preparation = Arc::new(Preparation {
            context,
            caller: session.clone(),
            source: SourceMedia::Native(Box::new(source)),
            source_session,
            accepted_capabilities: view.accepted_capabilities.clone(),
            retained,
            expires_at: deadline,
        });
        let allocation = Arc::new(Allocation {
            source: preparation.clone(),
            target: session.clone(),
            target_intent: Some(intent.offer.clone()),
        });
        let mut target = projection(
            &session,
            &view.connection,
            successor.as_str(),
            endpoint,
            &view.accepted_capabilities,
        );
        target.offer = intent.offer.clone();
        let ready = ReadyInputs {
            source_generation,
            target_generation,
            offer: intent.offer.clone(),
        };
        self.targets()
            .entry(original.clone())
            .or_insert_with(|| TargetLive {
                state: TargetState::default(),
                preparation,
                allocation,
                target,
                start: None,
                start_lease: None,
                ready,
                allocated: None,
                gate: None,
            });
        Ok(())
    }

    /// The endpoint the replace's own request named.
    fn requested_endpoint(&self, original: &OriginalId) -> Option<String> {
        let live = self.lock();
        let scope = &live.get(original)?.scope;
        match &scope.request.as_ref()?.intent {
            connect_protocol::transitions::TransitionIntent::Replace {
                endpoint_id: Some(id),
                candidate_connid: None,
                ..
            } => Some(id.clone()),
            connect_protocol::transitions::TransitionIntent::Replace {
                endpoint_id: None,
                candidate_connid: Some(id),
                ..
            } => {
                let exact = scope.native.as_ref()?.provisional.as_ref()?;
                (exact.offer.origin().connection_id() == id)
                    .then(|| exact.offer.endpoint().id.clone())
            }
            _ => None,
        }
    }

    /// Drop the target memory of a replace whose successor is `connection`.
    pub(super) fn forget_target(&self, slot: SlotRef, connection: &ConnectionId) {
        let originals = self.lock().successors(slot, connection);
        self.release_targets(originals);
    }

    pub(super) fn release_targets(&self, originals: impl IntoIterator<Item = OriginalId>) {
        let mut targets = self.targets();
        let mut leases = self.leases();
        for original in originals {
            if targets.remove(&original).is_some() {
                leases.revoke(
                    connect_media::replace::LeaseKind::Preparation,
                    original.as_str(),
                );
                leases.revoke(connect_media::replace::LeaseKind::Target, original.as_str());
                leases.revoke(connect_media::replace::LeaseKind::Start, original.as_str());
            }
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    #[cfg(test)]
    pub(crate) fn allocate_target(
        &self,
        slot: SlotRef,
        arrival: &TargetArrival,
        endpoints: &dyn TargetEndpoints,
        view: &TargetView,
        control: &dyn ParticipantControl,
        observed: impl FnOnce() -> Observed,
    ) -> Result<TargetReply, Refusal> {
        self.allocate_with(slot, arrival, endpoints, view, |id, device| {
            control.prepare(id, device).ok().map(|()| observed())
        })
    }

    pub(crate) fn allocate_with(
        &self,
        slot: SlotRef,
        arrival: &TargetArrival,
        endpoints: &dyn TargetEndpoints,
        view: &TargetView,
        apply: impl FnOnce(&str, &str) -> Option<Observed>,
    ) -> Result<TargetReply, Refusal> {
        if !arrival.physical_valid {
            return Err(Refusal::forbidden());
        }
        let carriers = &self.carriers;
        let original = &arrival.original;
        let (deadline, cancelled, _, _) = carriers.live_original(original)?;
        // The endpoint is the one the replace itself named (admission's
        // request, owner memory) and must belong to the signed binding:
        // its identity and its authenticated device. Nothing the caller
        // supplies picks it.
        let requested = carriers
            .requested_endpoint(original)
            .ok_or_else(Refusal::forbidden)?;
        let (owner, endpoint) = endpoints
            .endpoint(&requested)
            .ok_or_else(Refusal::forbidden)?;
        if owner != arrival.principal || endpoint.device_id != arrival.device {
            return Err(Refusal::forbidden());
        }
        if !carriers.bind_target(original, endpoint.clone()) {
            return Err(Refusal::new(
                "conflict",
                "Replacement target belongs to another endpoint",
            ));
        }
        carriers.prepare_target(original, &endpoint, view, &arrival.intent, deadline)?;
        let live = carriers.snapshot(Some(original));
        // The participant's identity and membership are the owner's; the
        // core refuses a signing principal that is not that identity.
        let identity = live
            .preparation
            .as_ref()
            .map(|p| p.context.identity_id.clone())
            .ok_or_else(Refusal::forbidden)?;
        let member = crate::session_runtime::replace_media_adapter::target_member(
            &live,
            &identity,
            &view.session.conversation_id,
            view.kind.clone(),
        );
        let offer = TargetOffer {
            intent: &arrival.intent,
            principal: &arrival.principal,
            member: member.as_ref(),
            physical: arrival.physical,
            webrtc_host: arrival.webrtc_host,
            cancelled,
            now: arrival.now,
            deadline,
        };
        let step = {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(Refusal::forbidden)?;
            let mut leases = carriers.leases();
            core::begin_allocation(&mut target.state, &mut leases, &live, &offer)?
        };
        let (lease, effects) = match step {
            AllocationStep::Replay => return Ok(TargetReply::Replay),
            AllocationStep::Begun { lease, effects } => (lease, effects),
        };
        carriers.take_effects(slot, Some(original), effects);
        // No owner lock may span an adapter call. In particular, a
        // disconnect or cancel can revoke this lease while Core is busy.
        let live = carriers.snapshot(Some(original));
        let work = {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(Refusal::forbidden)?;
            core::AllocationWork::take(
                &mut target.state,
                &carriers.leases(),
                &live,
                &lease,
                arrival.physical,
            )?
        };
        let observed = work.execute(apply);
        let live = carriers.snapshot(Some(original));
        let settled = {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(Refusal::forbidden)?;
            let leases = carriers.leases();
            let settled = core::settle_allocation(&mut target.state, &leases, &live, observed);
            if settled.is_ok() {
                target.allocated = Some((arrival.physical, arrival.webrtc));
            }
            settled
        };
        match settled {
            Ok(effects) => {
                carriers.take_effects(slot, Some(original), effects);
                Ok(TargetReply::Done)
            }
            Err((effects, refusal)) => {
                carriers.take_effects(slot, Some(original), effects);
                Err(refusal)
            }
        }
    }

    /// The allocated target starts its media: decided by C3's `begin_start`,
    /// run by `start(until)` (the adapter's resource start), settled by
    /// `complete_start`. A start builds the readiness gate from `plan`.
    #[cfg(test)]
    pub(crate) fn start_target(
        &self,
        slot: SlotRef,
        arrival: &TargetArrival,
        plan: GatePlan,
        peer_proof: bool,
        start: impl FnOnce(i64) -> bool,
    ) -> Result<TargetReply, Refusal> {
        let Some(work) = self.begin_target_start(slot, arrival, plan)? else {
            return Ok(TargetReply::Replay);
        };
        let started = start(work.until);
        self.finish_target_start(work, started, peer_proof)
    }

    pub(crate) fn begin_target_start(
        &self,
        slot: SlotRef,
        arrival: &TargetArrival,
        plan: GatePlan,
    ) -> Result<Option<StartWork>, Refusal> {
        if !arrival.physical_valid {
            return Err(Refusal::forbidden());
        }
        let carriers = &self.carriers;
        let original = &arrival.original;
        let (deadline, cancelled, _, _) = carriers.live_original(original)?;
        if cancelled
            || !carriers
                .lock()
                .get(original)
                .is_some_and(|l| l.slot == slot && l.prepared)
        {
            return Err(Refusal::forbidden());
        }
        {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(|| {
                Refusal::new(
                    "not-ready",
                    "Signed target must allocate the original reservation first",
                )
            })?;
            if target.allocated != Some((arrival.physical, arrival.webrtc))
                || arrival.webrtc.is_some()
                    != (arrival.physical.transport == PhysicalTransport::WebSocket)
            {
                return Err(Refusal::forbidden());
            }
            if target.start.is_none() {
                target.start = Some(Arc::new(TargetMedia {
                    source: target.preparation.clone(),
                    target: target.target.clone(),
                    expires_at: deadline,
                }));
            }
        }
        let live = carriers.snapshot(Some(original));
        let offer = StartOffer {
            intent: &arrival.intent,
            physical: arrival.physical,
            webrtc_host: arrival.webrtc_host,
            now: arrival.now,
            deadline,
        };
        let step = {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(Refusal::forbidden)?;
            let mut leases = carriers.leases();
            core::begin_start(&mut target.state, &mut leases, &live, &offer)?
        };
        let (lease, until, effects) = match step {
            StartStep::Replay => return Ok(None),
            StartStep::Begun {
                lease,
                until,
                effects,
            } => (lease, until, effects),
        };
        carriers.take_effects(slot, Some(original), effects);
        let mapped = plan
            .mapped
            .as_ref()
            .map(|ids| ids.iter().map(String::as_str).collect::<Vec<_>>());
        let gate = ReadyGate::new(
            &live,
            &plan.streams,
            until,
            mapped.as_deref(),
            plan.counted_video_required,
            plan.nonce,
        )
        .ok();
        Ok(Some(StartWork {
            slot,
            original: original.clone(),
            lease,
            until,
            gate,
        }))
    }

    pub(crate) fn finish_target_start(
        &self,
        work: StartWork,
        started: bool,
        peer_proof: bool,
    ) -> Result<TargetReply, Refusal> {
        let StartWork {
            slot,
            original,
            lease,
            gate,
            until,
        } = work;
        let original = &original;
        let carriers = &self.carriers;
        let started = started
            && chrono::Utc::now().timestamp() < until
            && carriers
                .live_original(original)
                .is_ok_and(|(_, cancelled, ..)| !cancelled);
        let live = carriers.snapshot(Some(original));
        let settled = {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(Refusal::forbidden)?;
            let leases = carriers.leases();
            let settled = core::complete_start(
                &mut target.state,
                &leases,
                &live,
                &lease,
                started,
                peer_proof,
            );
            if settled.is_ok() {
                target.gate = gate;
                target.start_lease = Some(lease);
            }
            settled
        };
        match settled {
            Ok(effects) => {
                carriers.take_effects(slot, Some(original), effects);
                Ok(TargetReply::Done)
            }
            Err((effects, refusal)) => {
                carriers.take_effects(slot, Some(original), effects);
                Err(refusal)
            }
        }
    }

    /// The readiness challenge of a started target, for the adapter's reply.
    pub(crate) fn target_challenge(&self, original: &OriginalId) -> Option<serde_json::Value> {
        self.carriers
            .targets()
            .get(original)
            .and_then(|t| t.gate.as_ref())
            .map(ReadyGate::challenge)
    }

    /// The started target's decoder observation (B1–B5). Once the gate is
    /// observed, every required track is reported ready to the owner.
    pub(crate) fn target_ready(
        &self,
        slot: SlotRef,
        arrival: &ReadyArrival<'_>,
    ) -> Result<ReadyReply, Refusal> {
        // B1
        if arrival.profile != READY_PROFILE
            || !matches!(
                arrival.physical.transport,
                PhysicalTransport::WebSocket
                    | PhysicalTransport::Quic
                    | PhysicalTransport::WebTransport
            )
        {
            return Err(Refusal::forbidden());
        }
        // B5
        if !arrival.physical_valid {
            return Err(Refusal::forbidden());
        }
        let carriers = &self.carriers;
        let original = &arrival.original;
        // B2
        let (deadline, cancelled, successor, required) = carriers.live_original(original)?;
        if cancelled {
            return Err(Refusal::forbidden());
        }
        let plan = {
            let live = carriers.lock();
            live.get(original)
                .filter(|entry| entry.slot == slot && entry.prepared)
                .ok_or_else(Refusal::forbidden)?
                .scope
                .native
                .clone()
        };
        let live = carriers.snapshot(Some(original));
        let observed = {
            let mut targets = carriers.targets();
            let target = targets.get_mut(original).ok_or_else(Refusal::forbidden)?;
            // B3
            let (physical, webrtc) = target.allocated.ok_or_else(Refusal::forbidden)?;
            let websocket = arrival.physical.transport == PhysicalTransport::WebSocket;
            if webrtc.is_some() != websocket
                || physical != arrival.physical
                || webrtc != arrival.webrtc
            {
                return Err(Refusal::forbidden());
            }
            // B4
            if !target.state.started() {
                return Err(Refusal::new(
                    "not-ready",
                    "Original replacement resources are not prepared",
                ));
            }
            let start = target.start_lease.clone().ok_or_else(Refusal::forbidden)?;
            let gate = target.gate.as_mut().ok_or_else(Refusal::forbidden)?;
            let (historical, _) = gate.admission_bound(arrival.observation, deadline)?;
            if historical {
                return Ok(ReadyReply::Replay);
            }
            if arrival.now >= deadline || !core::ready_admitted(&live, &start, &arrival.facts) {
                return Err(Refusal::forbidden());
            }
            gate.capture(
                arrival.observation,
                arrival.now,
                arrival.audio,
                arrival.video,
            )?;
            gate.observed(arrival.now, arrival.audio, arrival.video)
        };
        if observed {
            if let Some(plan) = plan {
                // Decoder evidence is one signal. Only C1 can release a
                // real native cut after duplex IO and delivery confirmation.
                plan.decoder_observed().map_err(|_| Refusal::forbidden())?;
            } else {
                for track in &required {
                    self.ready(slot, original, &successor, track);
                }
            }
        }
        Ok(ReadyReply::Captured { observed })
    }
}

#[cfg(test)]
#[path = "replace_target_tests.rs"]
mod tests;
