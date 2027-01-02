//! The signed target remains private through resource construction. Only
//! the exact Core publication may install it in the native registry.
use super::{owner_cut::Prepared, owner_move::NativeMove, owner_turn::Publication, *};
use crate::{
    canonical_runtime::Runtime,
    session_runtime::{replace::ProjectionResult, SessionRuntime},
};
use connect_protocol::{Error, Result};
use connect_session_runtime::{AttachmentState, ConnectionId as AttachmentId, Session};
use rvoip_core::{
    orchestrator::participant_control::ParticipantRuntimeEvent,
    relationships::BindingState,
    staged_streams::{audience::AudioAudienceCommit, StreamController},
};
use tokio::sync::broadcast;

/// A single private native slot. Each increment is serialized with all
/// insertions, and abandoned attempts release their slot without a lock.
pub(super) struct TakebackSlot<'a>(&'a Policy);

impl Drop for TakebackSlot<'_> {
    fn drop(&mut self) {
        self.0
            .takeback_slots
            .fetch_sub(1, std::sync::atomic::Ordering::Release);
    }
}

impl Policy {
    pub(super) fn available_native_capacity(&self) -> usize {
        self.capacity.saturating_sub(
            self.takeback_slots
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    pub(super) fn reserve_takeback(
        &self,
        candidate: &ConnectionId,
    ) -> ControlResult<TakebackSlot<'_>> {
        let entries = self.entries.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => StreamControlError::MetadataBusy,
            std::sync::TryLockError::Poisoned(_) => StreamControlError::Authority,
        })?;
        if entries.contains_key(candidate) || entries.len() >= self.available_native_capacity() {
            return Err(StreamControlError::Authority);
        }
        self.takeback_slots
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(TakebackSlot(self))
    }
}

pub(super) struct Successor {
    pub(super) entry: Arc<Connection>,
    pub(super) id: AttachmentId,
    retained: std::sync::OnceLock<Arc<crate::session_runtime::publications::RetainedReceiver>>,
}

/// Tell one uninvolved person's own transport about the completed switch, and
/// record the revision that their own streams have now. They hear and send
/// what they did before. Nothing on their side takes the move back.
pub(super) fn observe_other(runtime: &Runtime, id: &ConnectionId, publication: &Publication) {
    let observe = || -> Result<()> {
        let commit = publication.handle.audience().commit();
        runtime
            .observe_native_audio_audience_commit(id, commit)
            .map_err(|_| Error::forbidden())?;
        let controller = runtime.connection_media_controller(id)?;
        let (before, after) = commit
            .revisions_for(&controller)
            .map_err(|_| Error::forbidden())?;
        let entry = runtime
            .media
            .entries
            .lock()
            .map_err(|_| Error::storage())?
            .get(id)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        if entry.origin.session_offer_live().is_some() {
            let gates = crate::canonical_runtime::changed_gates(commit, id)?;
            entry.origin.observe_other_move(before, after, gates)?;
        }
        Ok(())
    };
    if let Err(error) = observe() {
        if runtime.native_connection_live(id) {
            tracing::error!(
                code = error.code,
                "A completed move left another person's stream revision behind"
            );
        }
    }
}

impl Prepared {
    pub(super) fn successor(&self) -> Result<Successor> {
        let root = &self.held.root;
        let runtime = &self.runtime;
        let allocated = root.allocated.get().ok_or_else(Error::forbidden)?;
        let start = &self.held.started().map_err(|_| Error::forbidden())?.start;
        let physical = allocated.physical.upgrade().ok_or_else(Error::forbidden)?;
        if !self.active.same_incarnation(start.pending.binding())
            || self.active.state() != BindingState::Active
            || self.active.generation() != start.target.connection.generation
            || self.active.connection() != &root.candidate
            || physical.lifetime.is_cancelled()
        {
            return Err(Error::forbidden());
        }
        let origin = match &root.source.origin {
            connect_store::MoveOrigin::Installed(phone) => {
                runtime.media.store.runtime_successor_from_installed(
                    phone,
                    &allocated.credentials,
                    &allocated.session,
                    &start.target.connection,
                    root.candidate.as_str(),
                )
            }
            connect_store::MoveOrigin::Device(previous) => {
                runtime.media.store.runtime_successor_with_scope(
                    previous,
                    &allocated.credentials,
                    &allocated.session,
                    &start.target.connection,
                    root.candidate.as_str(),
                    root.private.as_ref().map(|p| p.grant.clone()),
                )
            }
        }?;
        if origin.offer_record_id() != start.record
            || origin.runtime_successor_current() != Some(true)
            || start.target.session.conversation_k != root.conversation_k
        {
            return Err(Error::forbidden());
        }
        let mut view = start.target.clone();
        view.connection.state = "ready".into();
        view.connection.revision = view
            .connection
            .revision
            .checked_add(1)
            .ok_or_else(Error::forbidden)?;
        view.session.session.topology_revision = root
            .expected_revision
            .checked_add(1)
            .ok_or_else(Error::forbidden)?;
        view.offer
            .as_object_mut()
            .and_then(|o| o.remove("replacement_preparation"))
            .ok_or_else(Error::forbidden)?;
        let activation = start
            .activation
            .get()
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let established_quic = if root.private.is_some() {
            established_native::NativeQuicBindings::for_view(&view, false)
        } else if root.video.is_none()
            && root.sip.is_none()
            && matches!(
                root.retained
                    .device()
                    .map_err(|_| Error::forbidden())?
                    .original_view
                    .endpoint_transport,
                connect_protocol::provisioning::EndpointTransport::Quic
                    | connect_protocol::provisioning::EndpointTransport::Webtransport
            )
            && start
                .plan
                .selected()
                .iter()
                .any(|s| s.requested.medium == Medium::Video)
        {
            // Only subsequent signed controls may select an unmoved camera.
            // The inherited voice programme remains the exclusive audio owner.
            established_native::NativeQuicBindings::for_post_cut_video(&view)
        } else {
            None
        };
        let entry = Arc::new(Connection {
            original_view: Arc::new(view),
            domain: Arc::downgrade(&runtime.media).into(),
            origin,
            principal: start.principal.clone(),
            profile: start.profile.clone(),
            plan: start.plan.clone(),
            routes: start.routes.clone(),
            enrollment: Default::default(),
            snapshots: Default::default(),
            private_audio_retired: Default::default(),
            physical_retirement: Default::default(),
            established_quic,
            lifetime: Default::default(),
            negotiated_remote: Published::new(start.plan.remote_capabilities().clone()),
            activation: Published::new(Some(activation)),
            binding: Published::new(Some(self.active.clone())),
            preparation: Default::default(),
            owner_view: Default::default(),
            owner_attachment: Default::default(),
            renewed: Default::default(),
        });
        entry.physical_retirement.bind(&physical.lifetime);
        let view = root.source.view().ok_or_else(Error::forbidden)?;
        if root
            .retained
            .device()
            .is_ok_and(|kept| !kept.owner_view.get().is_some_and(|v| Arc::ptr_eq(view, v)))
        {
            return Err(Error::forbidden());
        }
        entry
            .owner_view
            .set(view.clone())
            .map_err(|_| Error::forbidden())?;
        let id = AttachmentId::new(root.candidate.as_str()).map_err(|_| Error::forbidden())?;
        Ok(Successor {
            entry,
            id,
            retained: Default::default(),
        })
    }
}

// After a physical cut the staged registration is the only exact cleanup
// capability until a custodian accepts the ordinary entry. A refused worker
// must leave that registration intact even when the transport is still live.
fn transfer_custody(
    accept: impl FnOnce() -> Result<()>,
    unregister_start: impl FnOnce(),
    remove_entry: impl FnOnce(),
) -> Result<()> {
    match accept() {
        Ok(()) => {
            unregister_start();
            Ok(())
        }
        Err(error) => {
            remove_entry();
            Err(error)
        }
    }
}

/// Adapter removal can finish before Core processes ConnectionEnded. A
/// roster hint can only trigger a fresh check of this pinned Session.
async fn retired_from_roster(
    target: &ConnectionId,
    mut events: Option<broadcast::Receiver<ParticipantRuntimeEvent>>,
    stop: &tokio_util::sync::CancellationToken,
    deadline: tokio::time::Instant,
    mut absent: impl FnMut() -> Option<bool>,
) -> bool {
    use broadcast::error::RecvError;
    loop {
        if stop.is_cancelled() || tokio::time::Instant::now() >= deadline {
            return false;
        }
        let (observed, blocked) =
            rvoip_core::staged_streams::metadata_release::recording(&mut absent);
        match observed {
            Some(true) => return true,
            None => {
                if crate::lock_release::released(blocked, &[stop], Some(deadline))
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            Some(false) => {
                let Some(rx) = events.as_mut() else {
                    return false;
                };
                loop {
                    let event = tokio::select! { biased;
                        _ = stop.cancelled() => return false,
                        _ = tokio::time::sleep_until(deadline) => return false,
                        event = rx.recv() => event,
                    };
                    match event {
                        Ok(ParticipantRuntimeEvent::ConnectionEnded { connection, .. })
                            if &connection == target =>
                        {
                            break
                        }
                        Ok(_) => continue,
                        Err(RecvError::Lagged(_)) => break,
                        Err(RecvError::Closed) => {
                            events = None;
                            break;
                        }
                    }
                }
            }
        }
    }
}

impl Successor {
    pub(super) fn install(
        &self,
        runtime: &Runtime,
        root: &NativeMove,
        publication: &Publication,
        slot: Option<TakebackSlot<'_>>,
    ) -> Result<Option<Vec<rvoip_core::stream_lifecycle::ReadyMediaBinding>>> {
        if let Some(private) = &root.private {
            let next = publication
                .handle
                .private_successor()
                .ok_or_else(Error::forbidden)?;
            let mut active = runtime
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?;
            let prior = active
                .get_mut(private.grant.consultation())
                .ok_or_else(Error::forbidden)?;
            if prior.session != self.entry.origin.session_id()
                || !prior.handle.same_restoration(&private.handle)
                || !next.succeeds(&prior.handle)
                || next.primary_connection() != &root.candidate
            {
                return Err(Error::forbidden());
            }
            prior.handle = next.clone();
            if prior
                .original_receivers
                .remove(publication.observed.replaced.as_str())
            {
                prior
                    .original_receivers
                    .insert(publication.observed.admitted.as_str().to_owned());
            }
        }
        let entry = &self.entry;
        if root
            .private
            .as_ref()
            .is_some_and(|p| !p.grant.custody_current())
            || entry.origin.runtime_successor_current() != Some(true)
            || entry.physical_retirement.peer_ended()
            || !runtime.native_connection_live(&root.candidate)
            || !root.retained.live(runtime)
        {
            return Err(Error::forbidden());
        }
        let owner = entry
            .owner(&entry.original_view, &entry.principal, false)
            .map_err(|_| Error::forbidden())?;
        entry
            .activation()
            .map_err(|_| Error::forbidden())?
            .ok_or_else(Error::forbidden)?
            .current(owner)
            .map_err(|_| Error::forbidden())?;
        let commit = publication.handle.audience().commit();
        for id in commit.connections() {
            if let Some(sip) = root.sip.as_ref().filter(|leg| leg.names(id)) {
                let (before, after) = sip.observe_audience(commit).ok_or_else(Error::forbidden)?;
                if publication.sip_before != Some(before)
                    || publication.observed.media.receiver_revisions.get(id) != Some(&after)
                {
                    return Err(Error::forbidden());
                }
                sip.follow(&runtime.media.store, (before, after));
                continue;
            }
            if publication.others_before.contains_key(id) {
                if !publication.kept(id) {
                    return Err(Error::forbidden());
                }
                observe_other(runtime, id, publication);
                continue;
            }
            if id != &publication.observed.replaced {
                runtime
                    .observe_native_audio_audience_commit(id, commit)
                    .map_err(|_| Error::forbidden())?;
                // Only stage the exact retained controller. The public
                // stream counter belongs to the confirmed Finish, never to
                // this physical installation or a failed observer transfer.
                if root.private.is_none() && id == &publication.observed.retained {
                    let controller = runtime.connection_media_controller(id)?;
                    let (before, after) = commit
                        .revisions_for(&controller)
                        .map_err(|_| Error::forbidden())?;
                    let retained = &root.retained.origin;
                    if retained.runtime_connection_id() != id.as_str()
                        || controller.revision() != after
                        || publication.retained_before != Some(before)
                        || publication.observed.media.receiver_revisions.get(id) != Some(&after)
                    {
                        return Err(Error::forbidden());
                    }
                    self.retained
                        .set(
                            crate::session_runtime::publications::RetainedReceiver::stage(
                                root.retained.device().map_err(|_| Error::forbidden())?,
                                &controller,
                                before,
                                after,
                                crate::canonical_runtime::changed_gates(commit, id)?,
                            ),
                        )
                        .map_err(|_| Error::forbidden())?;
                }
            }
        }
        let expected = root.private.is_none() && !root.retained.is_phone();
        if expected != self.retained.get().is_some() {
            return Err(Error::forbidden());
        }
        let started = root.started.get().ok_or_else(Error::forbidden)?;
        // A missing description leaves the new device's streams unlisted. It
        // never refuses a move whose media already changed over.
        // Keep only the exact revision already read for installation. A fresh
        // snapshot after the writer answers could describe a later negotiation.
        let witness = match self.describe_streams(&started.controller, commit, &root.candidate) {
            Ok(bindings)
                if source_binding_witness::enabled()
                    && root.private.is_none()
                    && matches!(
                        root.endpoint.transport,
                        connect_protocol::provisioning::EndpointTransport::Webrtc
                    ) =>
            {
                Some(bindings)
            }
            Ok(_) => None,
            Err(error) => {
                tracing::debug!(?error, "Replacement streams have no complete description");
                None
            }
        };
        // Prepare the target-specific writer before taking the registry lock.
        // The pending observer is the one already attached to the transport.
        // Scope mismatch refuses adoption while Start still owns teardown.
        let writer = started
            .observer
            .as_ref()
            .map(|_| data_writes::Observer::successor(runtime.media.store.clone(), entry))
            .transpose()?;
        {
            let mut entries = runtime.media.entries.lock().map_err(|_| Error::storage())?;
            // Exchange the reservation for the real entry under the same
            // writer. No other registration can borrow this slot in between.
            if root.source.phone().is_some() != slot.is_some() {
                return Err(Error::forbidden());
            }
            drop(slot);
            let source = &publication.observed.replaced;
            let retained = &publication.observed.retained;
            let same_source = match root.source.device() {
                Ok(old) => {
                    entries.get(source).is_some_and(|e| Arc::ptr_eq(e, old))
                        && entries.len().saturating_sub(1)
                            < runtime.media.available_native_capacity()
                }
                // The phone owns a reserved slot. A concurrent device move
                // can temporarily keep both entries during its receive drain,
                // but it cannot consume that slot or undo this physical cut.
                Err(_) => root.source.names_phone(source) && !entries.contains_key(source),
            };
            if !same_source
                || (!root.retained.is_phone()
                    && !entries
                        .get(retained)
                        .is_some_and(|e| root.retained.is_device(e)))
                || entries.contains_key(&root.candidate)
            {
                return Err(Error::forbidden());
            }
            if let (Some(observer), Some(writer)) = (&started.observer, writer) {
                #[cfg(feature = "test-support")]
                let writer = if let Some(armed) = runtime
                    .media
                    .replacement_data_observer_refusals
                    .try_lock()
                    .map_err(|_| Error::storage())?
                    .remove(entry.origin.offer_record_id())
                {
                    armed.store(false, std::sync::atomic::Ordering::Release);
                    writer.with_mismatched_scope_for_test()
                } else {
                    writer
                };
                observer.activate(writer).map_err(|_| Error::forbidden())?;
            }
            entries.insert(root.candidate.clone(), entry.clone());
        }
        transfer_custody(
            || {
                let activate = || started.lifecycle.activate(entry.clone());
                #[cfg(feature = "test-support")]
                runtime
                    .media
                    .probe_lifecycle_registry_for_test(&root.operation, &root.candidate, activate)
                    .unwrap_or_else(activate)?;
                #[cfg(not(feature = "test-support"))]
                activate()?;
                // The RTC adapter owns its original driver. A native target
                // still needs a worker after the signed preparation ends.
                if !matches!(
                    root.endpoint.transport,
                    connect_protocol::provisioning::EndpointTransport::Webrtc
                ) {
                    root.follow_native_successor(entry.clone())?;
                }
                Ok(())
            },
            || started.start.unregister(),
            || runtime.media.remove_incarnation(&root.candidate, entry),
        )?;
        Ok(witness)
    }

    /// Reject a target which already stopped before handing the exact
    /// installed generation to the writer. No port is pinned across queue
    /// contention. Only the synchronous append can win against retirement.
    pub(super) async fn publish_installed(
        &self,
        root: &Arc<NativeMove>,
        _policy: &Arc<Policy>,
        answer: tokio::sync::oneshot::Sender<bool>,
        publish: impl FnOnce(crate::session_runtime::durable_sink::PublicationPin) -> ProjectionResult,
    ) -> ProjectionResult {
        use crate::session_runtime::durable_sink::{Denial, InstalledPublication};
        use rvoip_core::staged_streams::metadata_release;
        let Ok(Some(activation)) = self.entry.activation() else {
            return ProjectionResult::CustodyLost;
        };
        let generation = self.entry.origin.generation();
        #[cfg(feature = "test-support")]
        let record = self.entry.origin.offer_record_id().to_owned();
        #[cfg(feature = "test-support")]
        if _policy.retire_at_publication_for_test(&record).is_err() {
            return ProjectionResult::Unobserved;
        }
        loop {
            let (result, blocked) =
                metadata_release::recording(|| activation.try_publish_installed(generation, || ()));
            match result {
                Ok(()) => break,
                Err(StreamControlError::NotReady) if !blocked.is_empty() => {
                    tokio::select! {
                        _ = root.cancel.cancelled() => return ProjectionResult::CustodyLost,
                        _ = tokio::time::sleep_until(root.deadline) => return ProjectionResult::CustodyLost,
                        _ = blocked.released() => {}
                    }
                }
                Err(_) => return ProjectionResult::CustodyLost,
            }
        }
        #[cfg(feature = "test-support")]
        let policy = Arc::downgrade(_policy);
        let activation = Arc::downgrade(&activation);
        let deadline = root.deadline;
        let target = Arc::downgrade(&self.entry);
        let movement = Arc::downgrade(root);
        publish(InstalledPublication::new(deadline, answer, move |commit| {
            let (Some(activation), Some(target), Some(root)) =
                (activation.upgrade(), target.upgrade(), movement.upgrade())
            else {
                return Some(Denial::Lost);
            };
            #[cfg(feature = "test-support")]
            let Some(policy) = policy.upgrade() else {
                return Some(Denial::Lost);
            };
            #[cfg(feature = "test-support")]
            if policy.retire_before_append_for_test(&record).is_err() {
                return Some(Denial::Lost);
            }
            #[cfg(feature = "test-support")]
            let mut retiring = None;
            let (result, blocked) = metadata_release::recording(|| {
                activation.try_publish_installed(generation, || {
                    // Compare only captured negative fences. No new grant is
                    // acquired in the writer or while holding a resource pin.
                    if target.physical_retirement.peer_ended()
                        || root.retained.peer_ended()
                        || target.origin.runtime_successor_current() != Some(true)
                        || root
                            .private
                            .as_ref()
                            .is_some_and(|p| !p.grant.custody_current())
                        || root.started.get().is_none_or(|s| s.lifecycle.closing())
                    {
                        return false;
                    }
                    #[cfg(feature = "test-support")]
                    {
                        let Ok(pending) = policy.begin_publication_retirement_for_test(&record)
                        else {
                            return false;
                        };
                        retiring = pending;
                        if retiring
                            .as_ref()
                            .is_some_and(|r| r.wait_for_cancellation().is_err())
                        {
                            return false;
                        }
                    }
                    commit();
                    true
                })
            });
            #[cfg(feature = "test-support")]
            if retiring.is_some_and(|r| r.join().is_err()) {
                tracing::error!("Could not join the publication retirement probe");
            }
            match result {
                Ok(true) => None,
                Err(StreamControlError::NotReady) if !blocked.is_empty() => {
                    Some(Denial::Busy(blocked))
                }
                _ => Some(Denial::Lost),
            }
        }))
    }

    /// Check the installed target, endpoints and any private grant in the
    /// same owner turn that consumes the cut. RTC driver termination can
    /// precede control socket closure. No adapter call or fresh acquisition.
    pub(super) fn custody_current(&self, root: &NativeMove) -> bool {
        root.private
            .as_ref()
            .is_none_or(|pair| pair.grant.custody_current())
            && self.entry.origin.runtime_successor_current() == Some(true)
            && !self.entry.physical_retirement.peer_ended()
            && !root.retained.peer_ended()
            && root.started.get().is_some_and(|s| !s.lifecycle.closing())
    }

    /// Core has already switched the exact pair. A lost dependency
    /// fences both directions but can never by itself prove retirement.
    /// Join only this unpublished target and check the actual Core roster
    /// and adapter routes before committing a historical stopped result.
    pub(super) async fn stopped_after_loss(
        &self,
        runtime: &Runtime,
        root: &NativeMove,
        publication: &Publication,
        installed: bool,
        sealed: bool,
    ) -> bool {
        let target = &root.candidate;
        let Some(started) = root.started.get() else {
            return false;
        };
        // Liveness alone cannot turn a refused installation into custody.
        if installed
            && self.custody_current(root)
            && started
                .start
                .activation
                .get()
                .is_some_and(|a| a.confirmed_generation() == Some(self.entry.origin.generation()))
            && runtime.native_connection_live(target)
            && root.retained.live(runtime)
        {
            return false;
        }
        if &publication.observed.admitted != target
            || self.entry.origin.runtime_connection_id() != target.as_str()
            || self.entry.owner_attachment.get().is_some() != sealed
            || (sealed
                && self
                    .entry
                    .session_attachment()
                    .is_none_or(|(slot, _)| slot != root.slot))
        {
            return false;
        }
        // Only one of these registries owns this incarnation. Installation
        // transfers custody from Start to the connection, never to an ID.
        let owned = if installed {
            runtime
                .media
                .entry(target)
                .is_ok_and(|entry| Arc::ptr_eq(&entry, &self.entry))
        } else {
            runtime
                .media
                .staged_targets
                .get(target)
                .is_ok_and(|entry| entry.is_some_and(|s| Arc::ptr_eq(&s, &started.start)))
                && runtime
                    .media
                    .entries
                    .snapshot()
                    .is_ok_and(|entries| !entries.contains_key(target))
        };
        if !owned {
            return false;
        }
        let sid = SessionId::from_string(self.entry.origin.session_id());
        let Some(session) = runtime.core.session(&sid) else {
            return false;
        };
        // Arm before either transport can publish its terminal callback.
        // If already retired, the initial roster read observes that fact.
        let retired = runtime.core.subscribe_participant_events(&sid).ok();
        if let Some(joined) = started
            .lifecycle
            .stop_rtc(&runtime.stop, root.deadline)
            .await
        {
            // The RTC worker joins the original driver, physical binding
            // and terminal route. Never end a later binding by public ID.
            if !joined {
                return false;
            }
        } else {
            let removed = runtime
                .native_adapters()
                .into_iter()
                .find_map(|adapter| adapter.route_removal(target));
            if runtime.native_connection_live(target) {
                let _ = runtime
                    .core
                    .end_connection(target.clone(), rvoip_core::adapter::EndReason::Normal)
                    .await;
            }
            if runtime.native_connection_live(target) {
                let Some(released) = removed else {
                    return false;
                };
                tokio::select! {
                    _ = runtime.stop.cancelled() => return false,
                    _ = tokio::time::sleep_until(root.deadline) => return false,
                    _ = released => {}
                }
            }
        }
        if !retired_from_roster(target, retired, &runtime.stop, root.deadline, || {
            session
                .try_read()
                .ok()
                .map(|s| !s.connections.contains_key(target))
        })
        .await
            || runtime.native_connection_live(target)
        {
            return false;
        }
        if installed {
            // No public attachment exists yet. Retire the exact registry
            // entry and its pending authority without detaching a successor
            // belonging to another move or issuing another physical End.
            runtime.media.remove_incarnation(target, &self.entry);
        } else {
            started.start.unregister();
            runtime.media.remove_private_rtp_member(target);
        }
        true
    }

    /// The new device's streams, exactly as this cut installed them. They stay
    /// unpublished until the journal confirms the same revision.
    fn describe_streams(
        &self,
        controller: &StreamController,
        commit: &AudioAudienceCommit,
        candidate: &ConnectionId,
    ) -> Result<Vec<rvoip_core::stream_lifecycle::ReadyMediaBinding>> {
        let revision = controller.revision();
        let bindings = controller.active_bindings();
        if controller.revision() != revision {
            return Err(Error::storage());
        }
        self.entry.origin.prepare_successor_streams(
            revision,
            &crate::canonical_native_streams::codec_bindings(&bindings)?,
            &crate::canonical_runtime::changed_gates(commit, candidate)?,
        )?;
        Ok(bindings)
    }

    /// Under the owning shard. No SQL, Core callbacks or transport calls.
    pub(super) fn project(
        &self,
        owner: &SessionRuntime,
        root: &NativeMove,
        s: &Session,
        publication: &Publication,
    ) -> bool {
        let view = &self.entry.original_view;
        let target = &view.connection;
        let Some(&stream_revision) = publication
            .observed
            .media
            .receiver_revisions
            .get(&root.candidate)
        else {
            return false;
        };
        let Some(a) = s.attachment(&self.id) else {
            return false;
        };
        let registration = crate::session_runtime::NativeAttachment::successor(
            root.slot,
            a.generation,
            root.original.clone(),
        );
        if !matches!(a.state, AttachmentState::Active)
            || a.participant.as_str() != target.participant_id
            || s.topology_revision() != view.session.session.topology_revision
            || !publication.pair.seal(s)
            || self
                .entry
                .owner_attachment
                .set(registration.clone())
                .is_err()
        {
            return false;
        }
        #[cfg(feature = "test-support")]
        if let Some(runtime) = root.runtime.upgrade() {
            let faults = &runtime.media.switch_faults;
            faults.sealing(|| publication.pair.arriving_packets());
        }
        owner.project_bound_owner(
            self.id.clone(),
            &target.connection_id,
            &view.session.actor.identity_id,
            root.slot,
            &target.conversation_id,
            Some(registration),
        );
        owner.project_role(self.id.clone(), &view.presence_role);
        owner.project_origin(
            &self.id,
            root.slot,
            &target.conversation_id,
            root.conversation_k,
            &view.session.initiator_identity,
            target.membership_epoch,
        ) && owner.project_publication(
            root.slot,
            s,
            &root.source.original_view,
            view,
            self.entry.origin.clone(),
            stream_revision,
            self.retained.get().cloned(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn a_takeback_reserves_one_slot_and_refusal_or_contention_does_not_leak_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::initialize(
            &dir.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap();
        let policy = Policy::new(Arc::new(store), 1);
        let first = ConnectionId::from_string("first");
        let second = ConnectionId::from_string("second");
        let held = policy.entries.lock().unwrap();
        assert!(matches!(
            policy.reserve_takeback(&first),
            Err(StreamControlError::MetadataBusy)
        ));
        drop(held);
        let reserved = policy.reserve_takeback(&first).unwrap();
        assert_eq!(policy.available_native_capacity(), 0);
        assert!(matches!(
            policy.reserve_takeback(&second),
            Err(StreamControlError::Authority)
        ));
        // Even a competing writer cannot prevent a cancelled attempt from
        // returning its slot. No native connection has been published.
        let held = policy.entries.lock().unwrap();
        drop(reserved);
        assert_eq!(held.len(), 0);
        assert_eq!(policy.available_native_capacity(), 1);
        drop(held);
        drop(policy.reserve_takeback(&second).unwrap());
        assert_eq!(policy.available_native_capacity(), 1);
    }

    fn ended(id: &str) -> ParticipantRuntimeEvent {
        ParticipantRuntimeEvent::ConnectionEnded {
            participant: rvoip_core::ids::ParticipantId::from_string("participant"),
            connection: ConnectionId::from_string(id),
            revision: 4,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stopped_target_needs_roster_absence_after_its_own_end() {
        let (tx, rx) = broadcast::channel(8);
        let target = ConnectionId::from_string("target");
        let stop = CancellationToken::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let checks = Cell::new(0);
        let absent = Cell::new(false);
        let join = retired_from_roster(&target, Some(rx), &stop, deadline, || {
            checks.set(checks.get() + 1);
            Some(absent.get())
        });
        tokio::pin!(join);
        let mut pending = async || {
            tokio::select! { biased;
                result = &mut join => panic!("no confirmed absence: {result}"),
                _ = tokio::task::yield_now() => {}
            }
        };
        pending().await;
        assert!(tx.send(ended("other")).is_ok());
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        pending().await;
        assert_eq!(checks.get(), 1);
        assert!(tx.send(ended("target")).is_ok());
        pending().await;
        assert_eq!(checks.get(), 2, "an event is not proof of retirement");
        absent.set(true);
        assert!(tx.send(ended("target")).is_ok());
        assert!(join.await);
        assert_eq!(checks.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn stopped_target_with_no_roster_observation_fails_at_the_original_deadline() {
        let (_tx, rx) = broadcast::channel(1);
        let target = ConnectionId::from_string("target");
        let stop = CancellationToken::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(4);
        let checks = Cell::new(0);
        assert!(
            !retired_from_roster(&target, Some(rx), &stop, deadline, || {
                checks.set(checks.get() + 1);
                Some(false)
            })
            .await
        );
        assert_eq!(tokio::time::Instant::now(), deadline);
        assert_eq!(checks.get(), 1);
    }

    #[tokio::test]
    async fn a_full_control_queue_after_cut_keeps_the_original_staged_cleanup_owner() {
        let directory = tempfile::tempdir().unwrap();
        let limits = connect_protocol::Limits {
            connections: 2,
            ..Default::default()
        };
        let store = Arc::new(
            connect_store::Store::initialize(&directory.path().join("state.sqlite3"), limits)
                .unwrap(),
        );
        let runtime = Runtime::new(store.clone()).unwrap();
        let release = CancellationToken::new();
        for _ in 0..store.limits().connections * 2 {
            let until = release.clone();
            runtime
                .spawn_native_control(async move { until.cancelled().await })
                .unwrap();
        }

        // The same ownership transfer runs for both public and private
        // native targets after Core has applied the switch.
        let staged = Cell::new(true);
        let installed = Cell::new(true);
        let refusal = transfer_custody(
            || {
                assert!(staged.get() && installed.get());
                runtime.spawn_native_control(async { panic!("refused custodian ran") })
            },
            || staged.set(false),
            || installed.set(false),
        );
        assert_eq!(refusal.unwrap_err().code, "busy");
        assert!(staged.get() && !installed.get());
        // A vanished physical lease has the same rollback obligation.
        installed.set(true);
        assert!(transfer_custody(
            || Err(Error::forbidden()),
            || staged.set(false),
            || installed.set(false),
        )
        .is_err());
        assert!(staged.get() && !installed.get());

        release.cancel();
        let mut work = std::mem::take(&mut *runtime.work.lock().unwrap());
        while let Some(joined) = work.join_next().await {
            joined.unwrap();
        }
        // Independent success control. The ordinary registration now
        // owns cleanup and the staged registration must be gone.
        installed.set(true);
        transfer_custody(
            || runtime.spawn_native_control(async {}),
            || staged.set(false),
            || installed.set(false),
        )
        .unwrap();
        assert!(!staged.get() && installed.get());
        let mut work = std::mem::take(&mut *runtime.work.lock().unwrap());
        while let Some(joined) = work.join_next().await {
            joined.unwrap();
        }
    }
}
