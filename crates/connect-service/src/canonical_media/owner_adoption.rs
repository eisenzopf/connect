//! The signed target remains private through resource construction. Only
//! the exact Core publication may install it in the native registry.
use super::{owner_cut::Prepared, owner_move::NativeMove, owner_turn::Publication, *};
use crate::{canonical_runtime::Runtime, session_runtime::SessionRuntime};
use connect_protocol::{Error, Result};
use connect_session_runtime::{AttachmentState, ConnectionId as AttachmentId, Session};
use rvoip_core::relationships::BindingState;

pub(super) struct Successor {
    pub(super) entry: Arc<Connection>,
    pub(super) id: AttachmentId,
    pub(super) old: AttachmentId,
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
        let origin = runtime.media.store.runtime_successor_with_scope(
            &root.source.origin,
            &allocated.credentials,
            &allocated.session,
            &start.target.connection,
            root.candidate.as_str(),
            root.private.as_ref().map(|p| p.grant.clone()),
        )?;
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
        let established_quic = root
            .private
            .as_ref()
            .and_then(|_| established_native::NativeQuicBindings::for_view(&view, false));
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
        });
        entry.physical_retirement.bind(&physical.lifetime);
        let view = root.source.owner_view.get().ok_or_else(Error::forbidden)?;
        if !root
            .retained
            .owner_view
            .get()
            .is_some_and(|v| Arc::ptr_eq(view, v))
        {
            return Err(Error::forbidden());
        }
        entry
            .owner_view
            .set(view.clone())
            .map_err(|_| Error::forbidden())?;
        let id = AttachmentId::new(root.candidate.as_str()).map_err(|_| Error::forbidden())?;
        let old = AttachmentId::new(root.source.origin.runtime_connection_id())
            .map_err(|_| Error::forbidden())?;
        Ok(Successor { entry, id, old })
    }
}

impl Successor {
    pub(super) fn install(
        &self,
        runtime: &Runtime,
        root: &NativeMove,
        publication: &Publication,
    ) -> Result<()> {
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
            || !runtime.native_connection_live(&publication.observed.retained)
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
            if id != &publication.observed.replaced {
                runtime
                    .observe_native_audio_audience_commit(id, commit)
                    .map_err(|_| Error::forbidden())?;
            }
        }
        let started = root.started.get().ok_or_else(Error::forbidden)?;
        {
            let mut entries = runtime.media.entries.lock().map_err(|_| Error::storage())?;
            let source = &publication.observed.replaced;
            let retained = &publication.observed.retained;
            if !entries
                .get(source)
                .is_some_and(|e| Arc::ptr_eq(e, &root.source))
                || !entries
                    .get(retained)
                    .is_some_and(|e| Arc::ptr_eq(e, &root.retained))
                || entries.contains_key(&root.candidate)
                || entries.len().saturating_sub(1) >= runtime.media.capacity
            {
                return Err(Error::forbidden());
            }
            entries.insert(root.candidate.clone(), entry.clone());
        }
        if let Err(error) = started.lifecycle.activate(entry.clone()) {
            runtime.media.remove_incarnation(&root.candidate, entry);
            return Err(error);
        }
        started.start.unregister();
        // The RTC adapter already owns a transport worker. The native
        // signed preparation was a short control and needs a custodian.
        if !matches!(
            root.endpoint.transport,
            connect_protocol::provisioning::EndpointTransport::Webrtc
        ) {
            if let Err(error) = root.follow_native_successor(entry.clone()) {
                runtime.media.remove_incarnation(&root.candidate, entry);
                return Err(error);
            }
        }
        Ok(())
    }

    /// The Session checks the installed private credentials and physical
    /// cancellation tokens at the same point that consumes the issued cut.
    /// Nothing here may lock an adapter, call Core or acquire fresh authority.
    pub(super) fn private_custody_current(&self, root: &NativeMove) -> bool {
        root.private.as_ref().is_none_or(|pair| {
            pair.grant.custody_current()
                && self.entry.origin.runtime_successor_current() == Some(true)
                && !self.entry.physical_retirement.peer_ended()
                && !root.retained.physical_retirement.peer_ended()
        })
    }

    /// Core has already switched the exact pair. A lost private dependency
    /// fences both directions but can never by itself prove retirement.
    /// Join only this unpublished target and check the actual Core roster
    /// and adapter routes before committing a historical stopped result.
    pub(super) async fn stopped_after_loss(
        &self,
        runtime: &Runtime,
        root: &NativeMove,
        publication: &Publication,
        installed: bool,
    ) -> bool {
        let target = &root.candidate;
        let Some(started) = root.started.get() else {
            return false;
        };
        if root.private.is_none()
            || (self.private_custody_current(root)
                && runtime.native_connection_live(target)
                && runtime.native_connection_live(&publication.observed.retained))
        {
            return false;
        }
        if &publication.observed.admitted != target
            || self.entry.origin.runtime_connection_id() != target.as_str()
            || self.entry.owner_attachment.get().is_some()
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
        };
        if !owned {
            return false;
        }
        let sid = SessionId::from_string(self.entry.origin.session_id());
        let Some(session) = runtime.core.session(&sid) else {
            return false;
        };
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
        loop {
            let (absent, blocked) = rvoip_core::staged_streams::metadata_release::recording(|| {
                session
                    .try_read()
                    .ok()
                    .map(|s| !s.connections.contains_key(target))
            });
            match absent {
                Some(true) => break,
                Some(false) => return false,
                None => {
                    if crate::lock_release::released(blocked, &[&runtime.stop], Some(root.deadline))
                        .await
                        .is_err()
                    {
                        return false;
                    }
                }
            }
        }
        if runtime.native_connection_live(target) {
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
        if !matches!(a.state, AttachmentState::Active)
            || a.participant.as_str() != target.participant_id
            || s.topology_revision() != view.session.session.topology_revision
            || !publication.pair.seal(s)
            || self
                .entry
                .owner_attachment
                .set((root.slot, a.generation))
                .is_err()
        {
            return false;
        }
        owner.project_owner(
            self.id.clone(),
            &target.connection_id,
            &view.session.actor.identity_id,
            root.slot,
            &target.conversation_id,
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
        )
    }
}
