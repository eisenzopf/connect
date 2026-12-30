//! Fresh operator and original physical grants for exact managed preparation.
use super::*;
use connect_store::NativeReplacementPreparationRead;
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult as ParticipantResult, ParticipantControlError,
        ParticipantReplacementAuthority, ParticipantReplacementControl,
        ParticipantReplacementLease, ParticipantReplacementScope, ReplacementPhase,
    },
    participant_transitions::ParticipantReplacementMutation,
};

#[derive(Clone)]
pub(crate) struct ReplacementPreparationInvocation {
    pub policy: Arc<Policy>,
    pub read: Arc<NativeReplacementPreparationRead>,
    pub entries: ReplacementPreparationEntries,
    pub principal: AuthenticatedPrincipal,
    pub intent: ParticipantReplacementMutation,
    pub deadline: tokio::time::Instant,
    pub cancel: tokio_util::sync::CancellationToken,
    pub telephone: Option<Arc<crate::telephone_replacement::authority::Target>>,
}
/// Exact metadata owners captured before any Core preparation effect.
/// These references confer no grant; every use checks the original read and
/// each current physical binding/activation against its signed projection.
#[derive(Clone)]
pub(crate) struct ReplacementPreparationEntries {
    entries: BTreeMap<ConnectionId, Arc<Connection>>,
}
impl ReplacementPreparationEntries {
    fn entry(&self, id: &ConnectionId) -> ParticipantResult<Arc<Connection>> {
        self.entries
            .get(id)
            .cloned()
            .ok_or(ParticipantControlError::Authority)
    }
}
impl Policy {
    pub(crate) fn replacement_preparation_entries(
        &self,
        read: &NativeReplacementPreparationRead,
    ) -> connect_protocol::Result<ReplacementPreparationEntries> {
        use connect_protocol::Error;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let context = read.context();
        let source = ConnectionId::from_string(context.source_runtime_connection_id.clone());
        let retained = ConnectionId::from_string(context.retained_runtime_connection_id.clone());
        if source == retained {
            return Err(Error::forbidden());
        }
        // Metadata capture reads the last complete publication. These owners
        // still require the original current read and exact physical activation
        // at use; copying them needs no registry writer interval.
        let registry = self.entries.snapshot().map_err(|_| Error::storage())?;
        let mut entries = BTreeMap::new();
        let retained_entry = registry
            .get(&retained)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        entries.insert(retained, retained_entry);
        if matches!(
            read.source(),
            connect_store::NativeReplacementSourceRead::Native(_)
        ) {
            let source_entry = registry
                .get(&source)
                .cloned()
                .ok_or_else(Error::forbidden)?;
            entries.insert(source, source_entry);
        }
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(ReplacementPreparationEntries { entries })
    }
}
#[cfg(feature = "test-support")]
impl ReplacementPreparationInvocation {
    /// Observe the original invocation under the real registry mutex without
    /// starting, retrying or modifying any Core preparation effect.
    pub(crate) fn probe_registry_for_test(&self, operation: &str) {
        use std::sync::atomic::Ordering;
        let Some(probe) = self
            .policy
            .preparation_registry_probes
            .lock()
            .expect("probe registry")
            .remove(operation)
        else {
            return;
        };
        let context = self.read.context();
        let conversation =
            rvoip_core::ids::ConversationId::from_string(context.conversation_id.clone());
        let session = SessionId::from_string(context.session_id.clone());
        let scope = ParticipantReplacementScope {
            conversation: &conversation,
            session: &session,
            principal: &self.principal,
            intent: &self.intent,
            phase: ReplacementPhase::Prepare,
            plan: None,
        };
        // Each temporary authority result drops before the next observation.
        let before = self.current(&scope).is_ok();
        let (
            held,
            cancelled,
            wrong_owner,
            missing_owner,
            changed_intent,
            expired,
            capture_published,
        ) = {
            let _registry = self.policy.entries.lock().expect("actual media registry");
            let held = self.current(&scope).is_ok();
            let mut invalid = self.clone();
            invalid.cancel = tokio_util::sync::CancellationToken::new();
            invalid.cancel.cancel();
            let cancelled = matches!(
                invalid.current(&scope),
                Err(ParticipantControlError::Authority)
            );
            let mut wrong = self.clone();
            let source = ConnectionId::from_string(context.source_runtime_connection_id.clone());
            let retained =
                ConnectionId::from_string(context.retained_runtime_connection_id.clone());
            let other = wrong
                .entries
                .entry(&retained)
                .expect("actual retained owner");
            wrong.entries.entries.insert(source, other);
            let wrong_owner = matches!(
                wrong.current(&scope),
                Err(ParticipantControlError::Authority)
            );
            let mut missing = self.clone();
            missing.entries.entries.clear();
            let missing_owner = matches!(
                missing.current(&scope),
                Err(ParticipantControlError::Authority)
            );
            let mut changed = self.clone();
            changed.intent.retained = changed.intent.source.clone();
            let changed_intent = matches!(
                changed.current(&scope),
                Err(ParticipantControlError::Authority)
            );
            let mut late = self.clone();
            late.deadline = tokio::time::Instant::now() - Duration::from_secs(1);
            let expired = matches!(
                self.policy.replacement_preparation_control(&scope, &late),
                Err(ParticipantControlError::Deadline)
            );
            let capture_published = self
                .policy
                .replacement_preparation_entries(&self.read)
                .is_ok_and(|captured| {
                    captured.entries.len() == self.entries.entries.len()
                        && captured.entries.iter().all(|(id, entry)| {
                            self.entries
                                .entries
                                .get(id)
                                .is_some_and(|original| Arc::ptr_eq(original, entry))
                        })
                });
            (
                held,
                cancelled,
                wrong_owner,
                missing_owner,
                changed_intent,
                expired,
                capture_published,
            )
        };
        let after = self.current(&scope).is_ok();
        let bits = usize::from(before)
            | (usize::from(held) << 1)
            | (usize::from(cancelled) << 2)
            | (usize::from(after) << 3)
            | (usize::from(wrong_owner) << 4)
            | (usize::from(missing_owner) << 5)
            | (usize::from(changed_intent) << 6)
            | (usize::from(expired) << 7)
            | (usize::from(capture_published) << 8);
        probe.store(bits, Ordering::Release);
    }
}
#[cfg(feature = "test-support")]
impl Policy {
    pub(crate) fn probe_receiver_epoch_registry_for_test(
        &self,
        operation: &str,
        owner: impl Fn() -> connect_protocol::Result<MediaOwner>,
    ) -> Option<connect_protocol::Result<MediaOwner>> {
        use std::sync::atomic::Ordering;
        let (observed, propagate) = {
            let mut probes = self
                .preparation_registry_probes
                .lock()
                .expect("receiver epoch probe registry");
            if let Some(observed) = probes.remove(&format!("receiver-epoch:{operation}")) {
                (Some(observed), false)
            } else {
                (
                    probes.remove(&format!("receiver-epoch-propagate:{operation}")),
                    true,
                )
            }
        };
        let Some(observed) = observed else {
            return None;
        };
        let before = owner();
        let mut held = None;
        let mut writer_excluded = false;
        self.with_registry_for_test(|| {
            // The actual writer is excluded, but readers must use the last
            // complete published map under their unchanged current Store read.
            writer_excluded = matches!(
                self.entries.try_lock(),
                Err(std::sync::TryLockError::WouldBlock)
            );
            held = Some(owner());
        })
        .expect("actual receiver epoch registry lock");
        let held = held.expect("original receiver epoch leaf was not called");
        let after = owner();
        let same_owner = |left: &MediaOwner, right: &MediaOwner| {
            left.connection.same_incarnation(&right.connection)
                && left.connection.generation() == right.connection.generation()
                && left.connection.connection() == right.connection.connection()
                && left.connection.device() == right.connection.device()
                && left.connection.endpoint() == right.connection.endpoint()
                && left.member.identity() == right.member.identity()
                && left.member.participant() == right.member.participant()
                && left.member.epoch() == right.member.epoch()
                && left.send_media == right.send_media
                && left.receive_media == right.receive_media
                && left.may_control == right.may_control
                && left.may_route_source == right.may_route_source
        };
        let held_same = before
            .as_ref()
            .ok()
            .zip(held.as_ref().ok())
            .is_some_and(|(before, held)| same_owner(before, held));
        let after_same = before
            .as_ref()
            .ok()
            .zip(after.as_ref().ok())
            .is_some_and(|(before, after)| same_owner(before, after));
        let busy = matches!(&held, Err(error) if error.code == "authority-busy");
        let forbidden = matches!(&held, Err(error) if error.code == "forbidden");
        observed.store(
            usize::from(before.is_ok())
                | (usize::from(held_same) << 1)
                | (usize::from(after_same) << 2)
                | (usize::from(writer_excluded) << 3)
                | (usize::from(busy) << 4)
                | (usize::from(forbidden) << 5),
            Ordering::Release,
        );
        // The second normal case passes this actual published-owner result
        // through unchanged lifecycle policy and verifies one original notice.
        if propagate {
            Some(held)
        } else {
            None
        }
    }
    pub(crate) fn take_preparation_registry_probe_for_test(
        &self,
        operation: &str,
    ) -> Option<Arc<super::registry_probe::RegistryProbe>> {
        self.preparation_registry_probes
            .lock()
            .ok()?
            .remove(operation)
    }
    pub(crate) fn arm_preparation_registry_probe_for_test(
        &self,
        operation: &str,
    ) -> connect_protocol::Result<Arc<super::registry_probe::RegistryProbe>> {
        let mut probes = self
            .preparation_registry_probes
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        if probes.contains_key(operation) {
            return Err(connect_protocol::Error::forbidden());
        }
        let observed = Arc::new(super::registry_probe::RegistryProbe::new(0));
        probes.insert(operation.into(), observed.clone());
        Ok(observed)
    }
}
impl ParticipantReplacementLease for ReplacementPreparationInvocation {
    fn current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> ParticipantResult<ParticipantReplacementAuthority> {
        let deny = || ParticipantControlError::Authority;
        let ctx = self.read.context();
        if scope.phase != ReplacementPhase::Prepare
            || scope.plan.is_some()
            || !self.read.current()
            || self.cancel.is_cancelled()
            || scope.intent != &self.intent
            || scope.conversation.as_str() != ctx.conversation_id
            || scope.session.as_str() != ctx.session_id
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                &self.principal,
                scope.principal,
            )
            || scope.intent.operation_id != ctx.operation_record_id
            || scope.intent.correlation_id != ctx.operation_record_id
            || scope.intent.source.as_str() != ctx.source_runtime_connection_id
            || scope.intent.retained.as_str() != ctx.retained_runtime_connection_id
            || scope.intent.participant.as_str() != ctx.participant_id
            || scope.intent.endpoint.as_str() != ctx.target_endpoint_id
            || scope.intent.device.as_str() != ctx.target_device_id
        {
            return Err(deny());
        }
        let old = self
            .policy
            .replacement_source_owner_with_entries(&self.read, &self.entries)?;
        if let Some(target) = &self.telephone {
            if ctx.target_transport != connect_protocol::provisioning::EndpointTransport::Telephone
                || target.principal.subject != ctx.target_route_owner_id
                || target.member.identity().as_str() != ctx.identity_id
                || target.member.participant() != old.member.participant()
                || target.member.epoch() != old.member.epoch()
                || target.endpoint.transport() != Transport::Sip
                || target.endpoint.endpoint().as_str() != ctx.target_endpoint_id
                || target.endpoint.device().as_str() != ctx.target_device_id
            {
                return Err(deny());
            }
            return Ok(ParticipantReplacementAuthority {
                actor: current_member(&self.principal, self.read.caller()).map_err(|_| deny())?,
                target: target.member.clone(),
                endpoint: target.endpoint.clone(),
                may_send_audio: ctx.role != "observer"
                    && old.receive_media.contains(&Medium::Audio),
                may_receive_audio: old.send_media.contains(&Medium::Audio),
            });
        }
        if !matches!(
            ctx.target_transport,
            connect_protocol::provisioning::EndpointTransport::Quic
                | connect_protocol::provisioning::EndpointTransport::Webtransport
                | connect_protocol::provisioning::EndpointTransport::Webrtc
        ) {
            return Err(ParticipantControlError::Unsupported);
        }
        let principal = self
            .policy
            .replacement_source_principal(&self.read, &self.entries)?;
        let binding = IdentityBinding::from_authenticated(
            &principal,
            IdentityId::from_string(ctx.identity_id.clone()),
            chrono::Utc::now(),
        )
        .map_err(|_| deny())?;
        let mut endpoint = EndpointBinding::provision(
            binding.clone(),
            EndpointId::from_string(ctx.target_endpoint_id.clone()),
            DeviceId::from_string(ctx.target_device_id.clone()),
            crate::canonical_runtime::core_transport(&ctx.target_transport).map_err(|_| deny())?,
            ctx.target_address.clone(),
        )
        .map_err(|_| deny())?;
        endpoint
            .verify(&binding, "connect-store".into(), chrono::Utc::now())
            .map_err(|_| deny())?;
        Ok(ParticipantReplacementAuthority {
            actor: current_member(&self.principal, self.read.caller()).map_err(|_| deny())?,
            target: old.member,
            endpoint,
            may_send_audio: ctx.role != "observer" && old.receive_media.contains(&Medium::Audio),
            may_receive_audio: old.send_media.contains(&Medium::Audio),
        })
    }
}
impl Policy {
    pub(crate) fn replacement_telephone_source(
        &self,
        read: &NativeReplacementPreparationRead,
    ) -> ParticipantResult<Option<Arc<crate::telephone_replacement::media::Policy>>> {
        let deny = || ParticipantControlError::Authority;
        let Some(phone) = read.source().telephone() else {
            return Ok(None);
        };
        if !read.current() {
            return Err(deny());
        }
        let id = ConnectionId::from_string(read.context().source_runtime_connection_id.clone());
        let source = self
            .telephone_target(&id)
            .map_err(|_| deny())?
            .ok_or_else(deny)?;
        let _ = source.established_owner(phone).map_err(|_| deny())?;
        Ok(Some(source))
    }
    pub(crate) fn replacement_source_principal(
        &self,
        read: &NativeReplacementPreparationRead,
        entries: &ReplacementPreparationEntries,
    ) -> ParticipantResult<AuthenticatedPrincipal> {
        let deny = || ParticipantControlError::Authority;
        if !read.current() {
            return Err(deny());
        }
        let id = ConnectionId::from_string(read.context().source_runtime_connection_id.clone());
        match read.source() {
            connect_store::NativeReplacementSourceRead::Native(_) => {
                Ok(entries.entry(&id)?.principal.clone())
            }
            connect_store::NativeReplacementSourceRead::Telephone(phone, _) => {
                let source = self
                    .telephone_target(&id)
                    .map_err(|_| deny())?
                    .ok_or_else(deny)?;
                let _ = source.established_owner(phone).map_err(|_| deny())?;
                source.principal().map_err(|_| deny())
            }
        }
    }
    pub(crate) fn replacement_source_owner(
        &self,
        read: &NativeReplacementPreparationRead,
    ) -> ParticipantResult<MediaOwner> {
        self.replacement_source_owner_with_lookup(read, |id| {
            self.entry(id)
                .map_err(|_| ParticipantControlError::Authority)
        })
    }
    pub(crate) fn replacement_source_owner_with_entries(
        &self,
        read: &NativeReplacementPreparationRead,
        entries: &ReplacementPreparationEntries,
    ) -> ParticipantResult<MediaOwner> {
        self.replacement_source_owner_with_lookup(read, |id| entries.entry(id))
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn replacement_source_owner_with_final_route_for_test(
        &self,
        read: &NativeReplacementPreparationRead,
        view: &rvoip_sip::adapter::SipFinalRouteView,
        record: &str,
    ) -> ParticipantResult<MediaOwner> {
        let deny = || ParticipantControlError::Authority;
        let ctx = read.context();
        if !read.current() {
            return Err(deny());
        }
        // EXACT original legacy order and live registries, including retained
        // entry lookup under the actual armed registry exclusion.
        let retained = self
            .entry(&ConnectionId::from_string(
                ctx.retained_runtime_connection_id.clone(),
            ))
            .map_err(|_| deny())?;
        let phone = read.source().telephone().ok_or_else(deny)?;
        let policy = self
            .telephone_target(&ConnectionId::from_string(
                ctx.source_runtime_connection_id.clone(),
            ))
            .map_err(|_| deny())?
            .ok_or_else(deny)?;
        let old = policy
            .established_owner_with_final_route(phone, view, record)
            .map_err(|_| deny())?;
        let remote = retained
            .owner(read.retained().target(), &retained.principal, false)
            .map_err(|_| deny())?;
        retained
            .activation()
            .map_err(|_| deny())?
            .ok_or_else(deny)?
            .current(remote)
            .map_err(|_| deny())?;
        if old.member.participant().as_str() != ctx.participant_id
            || old.member.epoch() != ctx.membership_epoch
        {
            return Err(deny());
        }
        Ok(old)
    }
    fn replacement_source_owner_with_lookup(
        &self,
        read: &NativeReplacementPreparationRead,
        lookup: impl Fn(&ConnectionId) -> ParticipantResult<Arc<Connection>>,
    ) -> ParticipantResult<MediaOwner> {
        let deny = || ParticipantControlError::Authority;
        let ctx = read.context();
        if !read.current() {
            return Err(deny());
        }
        let retained = lookup(&ConnectionId::from_string(
            ctx.retained_runtime_connection_id.clone(),
        ))?;
        let old = match read.source() {
            connect_store::NativeReplacementSourceRead::Native(source_read) => {
                let source = lookup(&ConnectionId::from_string(
                    ctx.source_runtime_connection_id.clone(),
                ))?;
                let owner = source
                    .owner(source_read.target(), &source.principal, false)
                    .map_err(|_| deny())?;
                source
                    .activation()
                    .map_err(|_| deny())?
                    .ok_or_else(deny)?
                    .current(owner)
                    .map_err(|_| deny())?
            }
            connect_store::NativeReplacementSourceRead::Telephone(phone, _) => {
                let source = self
                    .telephone_target(&ConnectionId::from_string(
                        ctx.source_runtime_connection_id.clone(),
                    ))
                    .map_err(|_| deny())?
                    .ok_or_else(deny)?;
                source.established_owner(phone).map_err(|_| deny())?
            }
        };
        let remote = retained
            .owner(read.retained().target(), &retained.principal, false)
            .map_err(|_| deny())?;
        retained
            .activation()
            .map_err(|_| deny())?
            .ok_or_else(deny)?
            .current(remote)
            .map_err(|_| deny())?;
        if old.member.participant().as_str() != ctx.participant_id
            || old.member.epoch() != ctx.membership_epoch
        {
            return Err(deny());
        }
        Ok(old)
    }
}
impl Policy {
    pub(super) fn replacement_preparation_control(
        &self,
        scope: &ParticipantReplacementScope<'_>,
        held: &(dyn Any + Send + Sync),
    ) -> ParticipantResult<ParticipantReplacementControl> {
        let invocation = held
            .downcast_ref::<ReplacementPreparationInvocation>()
            .ok_or(ParticipantControlError::Authority)?;
        if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy)) {
            return Err(ParticipantControlError::Authority);
        }
        let _ = invocation.current(scope)?;
        // Current() still enforces the five-second reader. Its upper deadline
        // bounds the owned resource ticket without retaining that reader.
        ParticipantReplacementControl::new(
            Box::new(invocation.clone()),
            invocation.cancel.clone(),
            invocation.deadline,
        )
    }
}

/// Allocated before physical movement. Ordinary admission waits for durable
/// completion; the exact pending continuation separately requires current
/// Store authority and the actual committed Core route. No reader is retained.
pub(crate) struct ReplacementAdoption {
    target: Arc<crate::canonical_replacement::TargetPolicy>,
    metadata: Arc<connect_store::NativeReplacementActivation>,
    entry: Arc<super::Connection>,
    continuation: Arc<super::public_continuation::Continuation>,
    writer: std::sync::Mutex<Option<super::data_writes::Observer>>,
    dormant_routes: std::sync::Mutex<Vec<super::native_snapshots::DormantRoute>>,
}
impl super::Policy {
    pub(crate) fn prepare_replacement_adoption(
        self: &Arc<Self>,
        target: &Arc<crate::canonical_replacement::TargetPolicy>,
        metadata: Arc<connect_store::NativeReplacementActivation>,
        binding: rvoip_core::relationships::ConnectionBinding,
    ) -> ControlResult<Arc<ReplacementAdoption>> {
        #[cfg(feature = "test-support")]
        self.check_replacement_adoption_fault_for_test(metadata.origin().offer_record_id())?;
        self.prepare_replacement_adoption_metadata(target, metadata, binding)
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn check_replacement_adoption_fault_for_test(
        &self,
        record: &str,
    ) -> ControlResult<()> {
        if let Some(armed) = self
            .replacement_adoption_refusals
            .try_lock()
            .map_err(super::metadata_contention)?
            .remove(record)
        {
            armed.store(false, std::sync::atomic::Ordering::Release);
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }
    /// Cold metadata/resource construction only. The original test-only
    /// post-Started/pre-Core refusal remains in the final admission turn.
    pub(crate) fn prepare_replacement_adoption_metadata(
        self: &Arc<Self>,
        target: &Arc<crate::canonical_replacement::TargetPolicy>,
        metadata: Arc<connect_store::NativeReplacementActivation>,
        binding: rvoip_core::relationships::ConnectionBinding,
    ) -> ControlResult<Arc<ReplacementAdoption>> {
        let origin = metadata.origin().clone();
        if !std::ptr::eq(self.as_ref(), Arc::as_ptr(&target.base))
            || !binding.same_incarnation(target.pending.binding())
            || binding.state() != rvoip_core::relationships::BindingState::Active
            || origin.generation() != binding.generation()
            || origin.runtime_connection_id() != binding.connection().as_str()
            || origin.offer_record_id() != target.pending.intent().operation_id
            || metadata.target().runtime_connection_id != origin.runtime_connection_id()
        {
            return Err(StreamControlError::Authority);
        }
        let activation = target
            .activation
            .get()
            .cloned()
            .ok_or(StreamControlError::NotReady)?;
        let writer = target
            .data_observer
            .as_ref()
            .map(|observer| {
                super::data_writes::Observer::pending_replacement(
                    self.store.clone(),
                    &metadata,
                    observer.scope().clone(),
                )
                .map_err(super::packet_authority_error)
            })
            .transpose()?;
        let entry = Arc::new(super::Connection {
            original_view: Arc::new(metadata.target().clone()),
            domain: Arc::downgrade(self).into(),
            origin,
            principal: target.principal.clone(),
            profile: target.profile.clone(),
            plan: target.plan.clone(),
            enrollment: Default::default(),
            snapshots: Default::default(),
            private_audio_retired: Default::default(),
            physical_retirement: Default::default(),
            established_quic: super::established_native::NativeQuicBindings::for_view(
                metadata.target(),
                false,
            ),
            lifetime: Default::default(),
            negotiated_remote: super::Published::new(target.plan.remote_capabilities().clone()),
            activation: super::Published::new(Some(activation)),
            binding: super::Published::new(Some(binding)),
            preparation: Default::default(),
            owner_view: Default::default(),
            owner_attachment: Default::default(),
            renewed: Default::default(),
            routes: Default::default(),
        });
        entry
            .prepare_snapshot_route(&self.store, None)
            .map_err(super::packet_authority_error)?;
        let continuation = super::public_continuation::Continuation::new(
            target.root.clone(),
            metadata.clone(),
            entry.clone(),
        );
        // This install is before the only Core movement. It cannot authorize
        // a packet until the actual managed route exists and Store agrees.
        target
            .public_continuation
            .set(continuation.clone())
            .map_err(|_| StreamControlError::Authority)?;
        Ok(Arc::new(ReplacementAdoption {
            target: target.clone(),
            metadata,
            entry,
            continuation,
            writer: std::sync::Mutex::new(writer),
            dormant_routes: std::sync::Mutex::new(Vec::new()),
        }))
    }
}
/// Executed only on the blocking Store worker. Subscribe before each turn,
/// with no route guards held while suspended. Never replay a Core submission.
fn retry_dormant_unary<T>(
    unary: bool,
    current: impl Fn() -> bool,
    mut pause: impl FnMut() -> connect_protocol::Result<()>,
    mut attempt: impl FnMut() -> connect_protocol::Result<T>,
) -> connect_protocol::Result<T> {
    while current() {
        match attempt() {
            Err(error) if unary && error.code == "authority-busy" => pause()?,
            result => return result,
        }
    }
    Err(connect_protocol::Error::forbidden())
}

/// Give each pair its first current-authority attempt before retrying any
/// contended pair. This runs on the existing off-media Store worker.
fn prepare_armed_routes<T>(
    routes: Vec<T>,
    mut pause: impl FnMut() -> connect_protocol::Result<()>,
    current: impl Fn() -> bool,
    retry_until_deadline: impl Fn(&T) -> bool,
    mut prepare: impl FnMut(&T) -> connect_protocol::Result<()>,
    first_error: &mut Option<connect_protocol::Error>,
) -> connect_protocol::Result<(usize, usize)> {
    let mut prepared = 0;
    let mut deferred = Vec::new();
    for route in routes {
        if !current() {
            return Err(connect_protocol::Error::forbidden());
        }
        let retry_for_full_window = retry_until_deadline(&route);
        match retry_dormant_unary(retry_for_full_window, &current, &mut pause, || {
            prepare(&route)
        }) {
            Ok(()) => prepared += 1,
            Err(error) if !retry_for_full_window && error.code == "authority-busy" => {
                deferred.push(route)
            }
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    if deferred.is_empty() {
        return Ok((prepared, 0));
    }
    if !current() {
        return Err(connect_protocol::Error::forbidden());
    }
    // Exactly one final pass after every independent pair had an opportunity.
    let retried = deferred.len();
    for route in deferred {
        if !current() {
            return Err(connect_protocol::Error::forbidden());
        }
        match prepare(&route) {
            Ok(()) => prepared += 1,
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    Ok((prepared, retried))
}

impl ReplacementAdoption {
    pub(crate) fn packet_candidate(&self) -> &Arc<super::Connection> {
        &self.entry
    }

    pub(crate) fn published_receiver_video(
        &self,
        target: &rvoip_core::staged_streams::direct_subscriptions::PublicVideoWarmTarget,
        source: &rvoip_core::staged_streams::MediaSource,
    ) -> Result<super::established_native::PublishedReceiverVideo, &'static str> {
        self.entry
            .established_quic
            .as_ref()
            .ok_or("candidate-installed-bindings")?
            .published_receiver_video(target, source)
    }

    pub(crate) fn has_native_quic_candidate(&self) -> bool {
        self.entry.established_quic.is_some()
    }

    pub(crate) fn has_published_media_cut(&self) -> bool {
        let id = ConnectionId::from_string(self.entry.origin.runtime_connection_id());
        self.entry
            .established_quic
            .as_ref()
            .is_some_and(super::established_native::NativeQuicBindings::has_published_cut)
            || self
                .target
                .base
                .published_private_replacement(&id)
                .is_some()
    }

    pub(crate) fn retains_published_media_cut(&self) -> bool {
        let id = ConnectionId::from_string(self.entry.origin.runtime_connection_id());
        self.entry
            .established_quic
            .as_ref()
            .is_some_and(super::established_native::NativeQuicBindings::retains_published_cut)
            || self
                .target
                .base
                .published_private_replacement(&id)
                .unwrap_or(false)
    }

    pub(crate) fn stage_private_rtp_cut(
        &self,
        parent: &str,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edges: &[rvoip_core::staged_streams::SelectedRtpEdge],
        attempt: &connect_store::NativeReplacementCommitAttempt,
        read: &connect_store::NativeReplacementSceneRead,
    ) -> connect_protocol::Result<
        Option<Box<dyn rvoip_core::staged_streams::PrivateAudioPublication>>,
    > {
        self.target.base.stage_private_device_replacement(
            parent,
            &self.entry,
            entries,
            edges,
            attempt,
            read,
        )
    }

    pub(crate) fn stage_native_quic_cut(
        &self,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edges: &[rvoip_core::staged_streams::SelectedRtpEdge],
        publishers: Vec<rvoip_core::staged_streams::SelectedRtpPort>,
        attempt: &connect_store::NativeReplacementCommitAttempt,
        read: &connect_store::NativeReplacementSceneRead,
    ) -> connect_protocol::Result<Option<super::NativeQuicCut>> {
        super::established_native::NativeQuicCutPlan::stage_replacement(
            &self.target.base.store,
            self.entry.clone(),
            entries,
            edges,
            publishers,
            attempt,
            read,
        )
    }

    pub(crate) fn capture_committed_projection(
        &self,
        projection: Arc<connect_store::NativeCommittedSuccessorProjection>,
        prefer_pending_unary: bool,
    ) -> ControlResult<()> {
        self.continuation.capture_committed_projection(projection)?;
        if prefer_pending_unary {
            // This exact candidate is still inactive to ordinary media. Clear its
            // eager ordinary slot before installation so registration after SQL
            // publication can adopt the original live pending unary handle.
            self.entry
                .withdraw_inactive_ordinary_unary_route()
                .map_err(|error| match error.code.as_str() {
                    "authority-busy" => StreamControlError::MetadataBusy,
                    _ => StreamControlError::Authority,
                })?;
        }
        Ok(())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn route_fixture_continuation(
        &self,
    ) -> Arc<super::public_continuation::Continuation> {
        self.continuation.clone()
    }

    /// A bounded old-route hint superset, not permission or final selection.
    /// No dormant handle becomes visible to packet routing here.
    pub(crate) fn stage_dormant_media_routes(
        &self,
        routes: &std::collections::BTreeSet<(ConnectionId, Option<ConnectionId>)>,
        until: tokio::time::Instant,
        stop: &tokio_util::sync::CancellationToken,
    ) -> connect_protocol::Result<()> {
        let root = self
            .target
            .root
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if self.metadata.target().private_consultation.is_some()
            || self.metadata.target().handoff_preparation
        {
            return Ok(());
        }
        if routes.len() > super::native_snapshots::MAX_ROUTE_SNAPSHOTS {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Dormant route hints exceed existing route bound",
            ));
        }
        let candidate = self.target.pending.binding().connection();
        let resolve = |id: &ConnectionId| -> connect_protocol::Result<_> {
            if id == candidate {
                return Ok((self.entry.clone(), Some(self.continuation.clone())));
            }
            let entry = self
                .target
                .base
                .entry(id)
                .map_err(super::native_snapshots::phase_error)?;
            if entry
                .domain
                .upgrade()
                .is_none_or(|domain| !Arc::ptr_eq(&domain, &self.target.base))
            {
                return Err(connect_protocol::Error::forbidden());
            }
            let phase = self
                .target
                .base
                .replacement_target(id)
                .map_err(super::native_snapshots::phase_error)?
                .map(|target| target.current_continuation())
                .transpose()
                .map_err(super::native_snapshots::phase_error)?
                .flatten();
            if phase
                .as_ref()
                .is_some_and(|phase| !Arc::ptr_eq(&phase.entry, &entry))
            {
                return Err(connect_protocol::Error::forbidden());
            }
            Ok((entry, phase))
        };
        let mut staged = Vec::new();
        let mut first_error = None;
        for (target, source) in routes {
            if stop.is_cancelled()
                || root.handle.cancellation().is_cancelled()
                || root.handle.is_committed()
                || tokio::time::Instant::now() >= until.min(root.deadline)
            {
                return Err(connect_protocol::Error::forbidden());
            }
            let result = (|| {
                let (target, target_phase) = resolve(target)?;
                let source = source.as_ref().map(&resolve).transpose()?;
                target.stage_dormant_snapshot_route(
                    &self.target.base.store,
                    source.as_ref().map(|(entry, _)| entry),
                    target_phase.as_ref(),
                    source.as_ref().and_then(|(_, phase)| phase.as_ref()),
                )
            })();
            match result {
                Ok(route) => staged.push(route),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        let mut original = self
            .dormant_routes
            .try_lock()
            .map_err(super::metadata_contention)
            .map_err(super::native_snapshots::phase_error)?;
        if !original.is_empty() {
            return Err(connect_protocol::Error::forbidden());
        }
        let staged_count = staged.len();
        *original = staged;
        drop(original);
        tracing::debug!(target:"connect_service::canonical_replacement",stage="pending-route-dormant-staged",
            hinted=routes.len(),staged=staged_count,deferred=first_error.is_some(),
            "Cold route descriptors staged without factory execution or packet visibility");
        first_error.map_or(Ok(()), Err)
    }

    /// First arm/publish the whole bounded descriptor set, then prepare fresh
    /// facts outside map locks. No SQL for one route delays arming the next.
    pub(crate) fn activate_dormant_media_routes(
        &self,
        until: tokio::time::Instant,
        stop: &tokio_util::sync::CancellationToken,
    ) -> connect_protocol::Result<()> {
        let staged = {
            let mut original = self
                .dormant_routes
                .try_lock()
                .map_err(super::metadata_contention)
                .map_err(super::native_snapshots::phase_error)?;
            std::mem::take(&mut *original)
        };
        let count = staged.len();
        let root = self
            .target
            .root
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let until = until.min(root.deadline);
        let current = || {
            !stop.is_cancelled()
                && !root.handle.cancellation().is_cancelled()
                && root.handle.is_committed()
                && tokio::time::Instant::now() < until
        };
        let mut first_error = None;
        let mut active = Vec::new();
        let mut existing = 0usize;
        let cancel = root.handle.cancellation();
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| connect_protocol::Error::storage())?;
        let mut events = crate::canonical_consultation::MovementWait::new(&self.target.base.store);
        events.arm()?;
        let mut pause = || {
            runtime.block_on(async {
                tokio::select! {biased;
                    _=stop.cancelled()=>Err(connect_protocol::Error::forbidden()),
                    _=cancel.cancelled()=>Err(connect_protocol::Error::forbidden()),
                    _=tokio::time::sleep_until(until)=>Err(connect_protocol::Error::forbidden()),
                    _=events.changed(true)=>events.arm(),
                }
            })
        };
        for route in staged {
            if !current() {
                return Err(connect_protocol::Error::forbidden());
            }
            match retry_dormant_unary(route.is_unary(), &current, &mut pause, || {
                route.activate_and_publish(&self.target.base.store)
            }) {
                Ok((route, already_registered)) => {
                    existing += usize::from(already_registered);
                    active.push(route);
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        let published = active.len() - existing;
        let (prepared, retried) = prepare_armed_routes(
            active,
            &mut pause,
            &current,
            super::native_snapshots::ActiveRoutePreparation::is_unary,
            |route| route.prepare_current(&self.target.base.store),
            &mut first_error,
        )?;
        tracing::debug!(target:"connect_service::canonical_replacement",stage="pending-route-preparation-summary",
            hinted=count,published,existing,prepared,retried,deferred=first_error.is_some(),
            "Bounded pending-route metadata pass completed; no readiness credit");
        first_error.map_or(Ok(()), Err)
    }

    /// One off-media pass over exact current Core-selected route hints. Hints
    /// grant nothing; every route runs its existing current Store/Core factory.
    pub(crate) fn prepare_current_media_routes(
        &self,
        routes: &std::collections::BTreeSet<(ConnectionId, Option<ConnectionId>)>,
        until: tokio::time::Instant,
        stop: &tokio_util::sync::CancellationToken,
    ) -> connect_protocol::Result<()> {
        let root = self
            .target
            .root
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        // Existing pending continuation supports public native/RTC scope only.
        // Private or unsupported preparation keeps its existing route policy.
        if self.metadata.target().private_consultation.is_some()
            || self.metadata.target().handoff_preparation
        {
            return Ok(());
        }
        let candidate = self.target.pending.binding().connection();
        let resolve = |id: &ConnectionId| -> connect_protocol::Result<_> {
            let entry = if id == candidate {
                self.entry.clone()
            } else {
                self.target
                    .base
                    .entry(id)
                    .map_err(super::native_snapshots::phase_error)?
            };
            let phase = self
                .target
                .base
                .replacement_target(id)
                .map_err(super::native_snapshots::phase_error)?
                .map(|target| target.current_continuation())
                .transpose()
                .map_err(super::native_snapshots::phase_error)?
                .flatten();
            if phase
                .as_ref()
                .is_some_and(|phase| !Arc::ptr_eq(&phase.entry, &entry))
            {
                return Err(connect_protocol::Error::forbidden());
            }
            Ok((entry, phase))
        };
        let until = until.min(root.deadline);
        let current = || {
            !stop.is_cancelled()
                && !root.handle.cancellation().is_cancelled()
                && root.handle.is_committed()
                && tokio::time::Instant::now() < until
        };
        let mut first_error = None;
        // The post-cut pass can lose its first Store attempt to retirement.
        // Reuse the same one-retry sweep without delaying every other route for
        // one busy entry. All work remains off the packet path.
        prepare_armed_routes(
            routes.iter().collect(),
            || Ok(()),
            current,
            |_| false,
            |(target, source)| {
                let (target, target_phase) = resolve(target)?;
                let source = source.as_ref().map(&resolve).transpose()?;
                target.prepare_snapshot_route_current(
                    &self.target.base.store,
                    source.as_ref().map(|(source, _)| source),
                    target_phase.as_ref(),
                    source.as_ref().and_then(|(_, phase)| phase.as_ref()),
                )
            },
            &mut first_error,
        )?;
        first_error.map_or(Ok(()), Err)
    }

    /// After successful publication, retain this exact capture's already-
    /// installed entry for lifecycle attachment; another registry
    /// lookup cannot add authority and can spuriously fail under contention.
    /// This does not publish or restore an entry removed by concurrent cleanup.
    pub(crate) fn lifecycle_entry(
        &self,
        captured: &Arc<connect_store::NativeReplacementActivation>,
    ) -> connect_protocol::Result<Arc<super::Connection>> {
        if !Arc::ptr_eq(captured, &self.metadata)
            || !Arc::ptr_eq(captured.origin(), &self.entry.origin)
        {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(self.entry.clone())
    }

    pub(crate) fn install(&self) -> ControlResult<()> {
        let target = &self.target;
        if target
            .root
            .upgrade()
            .is_none_or(|root| !root.handle.is_committed())
        {
            return Err(StreamControlError::Authority);
        }
        target
            .activation
            .get()
            .ok_or(StreamControlError::NotReady)?
            .current(
                self.entry
                    .owner(self.metadata.target(), &self.entry.principal, false)?,
            )?;
        let id = target.pending.binding().connection();
        let mut entries = target
            .base
            .entries
            .try_lock()
            .map_err(super::metadata_contention)?;
        if let Some(existing) = entries.get(id) {
            return if Arc::ptr_eq(existing, &self.entry) {
                Ok(())
            } else {
                Err(StreamControlError::Authority)
            };
        }
        let provisional = target
            .base
            .replacement_targets
            .try_lock()
            .map_err(super::metadata_contention)?;
        if provisional
            .get(id)
            .and_then(crate::back_reference::BackRef::upgrade)
            .is_none_or(|p| !Arc::ptr_eq(&p, target))
        {
            return Err(StreamControlError::Authority);
        }
        let replacing = usize::from(entries.contains_key(&target.pending.intent().source));
        if entries.len().saturating_sub(replacing) >= target.base.available_native_capacity() {
            return Err(StreamControlError::Authority);
        }
        let mut writer = self.writer.try_lock().map_err(super::metadata_contention)?;
        match (&target.data_observer, writer.take()) {
            (Some(observer), Some(writer)) => {
                #[cfg(feature = "test-support")]
                let writer = if let Some(armed) = target
                    .base
                    .replacement_data_observer_refusals
                    .try_lock()
                    .map_err(super::metadata_contention)?
                    .remove(self.metadata.origin().offer_record_id())
                {
                    armed.store(false, std::sync::atomic::Ordering::Release);
                    writer.with_mismatched_scope_for_test()
                } else {
                    writer
                };
                observer.activate(writer)?;
            }

            (None, None) => {}
            _ => return Err(StreamControlError::Authority),
        }
        // No fallible operation follows the registry changes. The original
        // physical source has already gone; its slot transfers exactly once.
        if let Some(old) = entries.remove(&target.pending.intent().source) {
            if let Some(binding) = &old.established_quic {
                binding.retire();
            }
        }
        entries.insert(id.clone(), self.entry.clone());
        // Keep exact continuation dispatch until the final SQL commit and
        // ordinary-mode publication are ordered under these same registries.
        Ok(())
    }

    /// Called while Store may own a transaction. Inspect only local leaf
    /// metadata with try_lock; never acquire Store authority or role coordination.
    pub(crate) fn hold_installed(
        &self,
        expected: &connect_store::NativeReplacementActivation,
    ) -> connect_protocol::Result<
        Option<Box<dyn connect_store::NativeReplacementInstallationGuard + '_>>,
    > {
        if !std::ptr::eq(Arc::as_ptr(&self.metadata), expected)
            || !Arc::ptr_eq(&self.entry.origin, expected.origin())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        fn busy<T>(error: std::sync::TryLockError<T>) -> connect_protocol::Error {
            match error {
                std::sync::TryLockError::WouldBlock => connect_protocol::Error::new(
                    "authority-busy",
                    "Replacement installation metadata is busy",
                ),
                std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::forbidden(),
            }
        }
        let entries = self.target.base.entries.try_lock().map_err(busy)?;
        let provisional = self
            .target
            .base
            .replacement_targets
            .try_lock()
            .map_err(busy)?;
        let id = self.target.pending.binding().connection();
        let activation = self.entry.activation.try_lock().map_err(busy)?;
        let binding = self.entry.binding.try_lock().map_err(busy)?;
        let installed = entries
            .get(id)
            .is_some_and(|entry| Arc::ptr_eq(entry, &self.entry))
            && provisional
                .get(id)
                .and_then(crate::back_reference::BackRef::upgrade)
                .is_some_and(|target| Arc::ptr_eq(&target, &self.target))
            && self
                .target
                .public_continuation
                .get()
                .is_some_and(|current| Arc::ptr_eq(current, &self.continuation))
            && self
                .target
                .data_observer
                .as_ref()
                .is_none_or(|observer| observer.installed())
            && activation
                .as_ref()
                .zip(self.target.activation.get())
                .is_some_and(|(installed, original)| {
                    let original = original.clone();
                    Arc::ptr_eq(installed, &original)
                })
            && binding.as_ref().is_some_and(|binding| {
                binding.connection() == id
                    && binding.generation() == expected.origin().generation()
                    && binding.state() == rvoip_core::relationships::BindingState::Active
            });
        if !installed {
            return Ok(None);
        }
        // Adapter registry presence can survive controller cancellation while
        // cleanup drains. Check the original sealed resources, not only its ID.
        // This try-read cannot wait under the Store publication transaction.
        let generation = self
            .target
            .activation
            .get()
            .ok_or_else(connect_protocol::Error::forbidden)?
            .try_confirmed_generation()
            .map_err(|error| match error {
                StreamControlError::NotReady => connect_protocol::Error::new(
                    "authority-busy",
                    "Native activation metadata is busy",
                ),
                _ => connect_protocol::Error::forbidden(),
            })?;
        if generation != Some(expected.origin().generation()) {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(Some(Box::new(InstalledEntry {
            #[cfg(feature = "test-support")]
            policy: &self.target.base,
            #[cfg(feature = "test-support")]
            record: self.metadata.origin().offer_record_id(),
            native: self
                .target
                .activation
                .get()
                .ok_or_else(connect_protocol::Error::forbidden)?,
            generation: expected.origin().generation(),
            continuation: &self.continuation,
            _entries: entries,
            _provisional: provisional,
            _activation: activation,
            _binding: binding,
        })))
    }
}

/// Service removal takes the same registry mutex. Keep both registries stable
/// only for the short final SQL commit, after all fallible Store work is done.
struct InstalledEntry<'a> {
    #[cfg(feature = "test-support")]
    policy: &'a super::Policy,
    #[cfg(feature = "test-support")]
    record: &'a str,
    native: &'a crate::canonical_replacement::Activation,
    generation: u64,
    continuation: &'a super::public_continuation::Continuation,
    _activation: super::published::Write<'a, Option<Arc<crate::canonical_replacement::Activation>>>,
    _binding: super::published::Write<'a, Option<rvoip_core::relationships::ConnectionBinding>>,

    _entries: super::published::Write<'a, super::native_roster::Roster<Arc<super::Connection>>>,
    _provisional: super::published::Write<
        'a,
        std::collections::BTreeMap<
            ConnectionId,
            crate::back_reference::BackRef<crate::canonical_replacement::TargetPolicy>,
        >,
    >,
}
impl connect_store::NativeReplacementInstallationGuard for InstalledEntry<'_> {
    fn publish(
        &self,
        commit: Box<dyn FnOnce() -> connect_protocol::Result<()> + '_>,
    ) -> connect_protocol::Result<()> {
        #[cfg(feature = "test-support")]
        self.policy.retire_at_publication_for_test(self.record)?;
        #[cfg(feature = "test-support")]
        let mut retirement = None;
        let published = self.native.try_publish_installed(self.generation, || {
            #[cfg(feature = "test-support")]
            {
                retirement = self
                    .policy
                    .begin_publication_retirement_for_test(self.record)?;
                if let Some(retirement) = &retirement {
                    retirement.wait_for_cancellation()?;
                }
            }
            commit()?;
            // Selected Native QUIC RTP/RTCP already use the physical cut's
            // published binding. SQL Ready advances the remaining dispatch.
            if let Some(binding) = &self.continuation.entry.established_quic {
                binding.finish_replacement();
            }
            self.continuation.publish_ordinary();
            Ok(())
        });
        // Core releases installation metadata before we join actual retirement.
        // This hook is absent from normal production builds.
        #[cfg(feature = "test-support")]
        if let Some(retirement) = retirement {
            retirement.join()?;
        }
        published.map_err(|error| match error {
            StreamControlError::NotReady => connect_protocol::Error::new(
                "authority-busy",
                "Native publication metadata is busy",
            ),
            _ => connect_protocol::Error::forbidden(),
        })?
    }
}

#[cfg(test)]
mod dormant_route_tests {
    use super::*;

    #[test]
    fn contended_pairs_retry_after_other_routes_and_only_once() {
        let mut calls = Vec::new();
        let mut first_error = None;
        let result = prepare_armed_routes(
            vec![0, 1, 2, 3],
            || Ok(()),
            || true,
            |route| *route == 2,
            |route| {
                let attempted = calls.contains(route);
                calls.push(*route);
                match (*route, attempted) {
                    (0, false) | (1, _) => Err(connect_protocol::Error::new(
                        "authority-busy",
                        "Fixture route metadata busy",
                    )),
                    (3, _) => Err(connect_protocol::Error::forbidden()),
                    _ => Ok(()),
                }
            },
            &mut first_error,
        )
        .unwrap();
        assert_eq!(calls, [0, 1, 2, 3, 0, 1]);
        assert_eq!(result, (2, 2));
        assert_eq!(first_error.unwrap().code, "forbidden");
    }

    #[test]
    fn deferred_pair_cannot_retry_after_authority_work_is_cancelled() {
        let current = std::cell::Cell::new(true);
        let mut calls = 0;
        let mut first_error = None;
        let result = prepare_armed_routes(
            vec![()],
            || Ok(()),
            || current.get(),
            |_| false,
            |_| {
                calls += 1;
                current.set(false);
                Err(connect_protocol::Error::new(
                    "authority-busy",
                    "Fixture route metadata busy",
                ))
            },
            &mut first_error,
        );
        assert_eq!(calls, 1);
        assert_eq!(result.unwrap_err().code, "forbidden");
    }
}
