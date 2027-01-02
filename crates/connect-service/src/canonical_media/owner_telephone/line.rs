//! The established route retains no original native media owner, private
//! decoder, Session permit or active service. Route retirement is observed
//! once, even when it races with the Session closing.
use super::audio::Audio;
use crate::back_reference::BackRef;
use crate::canonical_media::{owner_program::Routes, owner_revocation::withdrawn, Policy};
use crate::session_runtime::SessionRuntime;
use connect_session_runtime::{ConnectionId as AttachmentId, SlotRef};
use connect_store::{RuntimeControllerMembership, RuntimeCredentialWitness, VerifiedEndpoint};
use rvoip_core::{adapter::EndReason, ids::ConnectionId};
use rvoip_sip::SipDeviceReplacementContext;
use std::sync::{Arc, OnceLock};
use tokio_util::sync::CancellationToken;

pub(crate) struct Line {
    pub(in crate::canonical_media) policy: BackRef<Policy>,
    pub(in crate::canonical_media) routes: Arc<Routes>,
    pub(in crate::canonical_media) private: BackRef<Audio>,
    // The adapter owns this controller after publication. A later move must
    // verify its muted audience receipt against this exact SIP incarnation.
    pub(super) controller: OnceLock<BackRef<rvoip_core::staged_streams::StreamController>>,
    pub(in crate::canonical_media) connection: ConnectionId,
    pub(in crate::canonical_media) generation: u64,
    pub(in crate::canonical_media) projection:
        OnceLock<Arc<connect_store::PeerConnectionProjection>>,
    pub(super) origin: OnceLock<Arc<connect_store::InstalledTelephoneOrigin>>,
    pub(in crate::canonical_media) retirement: Arc<crate::canonical_media::PhysicalRetirement>,
    pub(super) release: tokio::sync::OnceCell<bool>,
    pub(in crate::canonical_media) context: Arc<SipDeviceReplacementContext>,
    pub(super) attachment: AttachmentId,
    pub(super) slot: SlotRef,
    pub(super) issued: u64,
    /// This phone's stay in the call (`Attachment::stay`). A changed right to
    /// speak advances the attachment's generation and never its stay, so a
    /// person who is muted for a while stays on this same line.
    pub(super) stay: OnceLock<u64>,
    pub(super) public: String,
    pub(super) record: String,
    pub(super) credential: RuntimeCredentialWitness,
    pub(super) session: BackRef<SessionRuntime>,
    pub(super) stop: CancellationToken,
    // A latched acknowledgement, independent of audio and signalling permissions.
    pub(super) tone_start: CancellationToken,
    pub(crate) tone_order: crate::canonical_native_dtmf::order::Order,
    pub(super) endpoint: Arc<VerifiedEndpoint>,
    pub(in crate::canonical_media) codec: rvoip_core::capability::CodecInfo,
    pub(super) membership: Arc<RuntimeControllerMembership>,
    pub(super) host: BackRef<crate::canonical_runtime::Runtime>,
}

/// A move away from a phone is decided for these two roles. Any later change
/// of either one ends it. They give no permission to send.
#[derive(Clone)]
pub(in crate::canonical_media) struct HeldRoles([connect_store::RuntimeTelephoneRole; 2]);
impl HeldRoles {
    pub(in crate::canonical_media) fn current(&self, line: &Line) -> bool {
        line.membership.telephone_role_current(true, &self.0[0])
            && line.membership.telephone_role_current(false, &self.0[1])
    }
    async fn changed(&self) {
        tokio::select! {
            _=self.0[0].changed()=>{},
            _=self.0[1].changed()=>{},
        }
    }
}

impl Line {
    pub(in crate::canonical_media) fn installed_controller(
        &self,
    ) -> Option<Arc<rvoip_core::staged_streams::StreamController>> {
        self.controller
            .get()?
            .upgrade()
            .filter(|_| self.published_present())
    }

    /// Core put this line in another audience or back. Its receipt must name
    /// this exact controller, and only the planned step.
    pub(in crate::canonical_media) fn observe_audience(
        &self,
        commit: &rvoip_core::staged_streams::audience::AudioAudienceCommit,
        previous: u64,
    ) -> rvoip_core::staged_streams::ControlResult<()> {
        use rvoip_core::staged_streams::StreamControlError::Authority;
        let controller = self
            .controller
            .get()
            .and_then(BackRef::upgrade)
            .ok_or(Authority)?;
        let (before, after) = commit.revisions_for(&controller)?;
        if before != previous
            || before.checked_add(1) != Some(after)
            || controller.revision() != after
        {
            return Err(Authority);
        }
        Ok(())
    }

    pub(crate) fn covers(
        &self,
        slot: SlotRef,
        attachment: &AttachmentId,
        stay: u64,
        target: &connect_protocol::events::ConnectionState,
        record: &str,
    ) -> bool {
        self.slot == slot
            && &self.attachment == attachment
            && self.stay.get() == Some(&stay)
            && self.public == target.connection_id
            && self.generation == target.generation
            && self.endpoint.id == target.endpoint_id
            && self.endpoint.device == target.device_id
            && self.record == record
            && !record.is_empty()
            && self.published_present()
    }
    /// A role change can fence transmission while the same connection
    /// remains present. Public connection snapshots carry no send grant.
    pub(crate) fn published_present(&self) -> bool {
        self.stay.get().is_some() && self.route_current() && self.membership.telephone_present()
    }
    fn route_current(&self) -> bool {
        !self.stop.is_cancelled()
            && (self.stay.get().is_some() || self.membership.current())
            && self.credential.current()
            && !self.endpoint.withdrawn()
            && self
                .context
                .route_attached(&self.connection, self.generation)
    }
    pub(crate) fn current(&self) -> bool {
        self.route_current() && self.membership.telephone_duplex_current()
    }

    /// A demoted sender loses only its original packet epoch. The
    /// directed edge and both physical owners are still checked separately.
    pub(in crate::canonical_media) fn permits_direction(
        &self,
        from: &AttachmentId,
        to: &AttachmentId,
        role: Option<&connect_store::RuntimeTelephoneRole>,
    ) -> bool {
        let from_target = from == &self.attachment;
        from_target != (to == &self.attachment)
            && self.route_current()
            && match role {
                None => self.membership.telephone_sender_current(from_target),
                Some(role) => {
                    connect_protocol::session_control::role_permits_rtp_source(role.role())
                        && self.membership.telephone_role_current(from_target, role)
                }
            }
    }

    pub(in crate::canonical_media) fn names(
        &self,
        binding: &crate::canonical_media::ConnectionBinding,
    ) -> bool {
        binding.connection() == &self.connection && binding.generation() == self.generation
    }

    /// One direction with a person on a phone, who has no Session route. The
    /// membership proves the speaker's role and that both are still present.
    pub(in crate::canonical_media) fn permits_sound(&self, speaks: bool) -> bool {
        self.route_current() && self.membership.telephone_sender_current(speaks)
    }

    pub(super) fn adopt(
        &self,
        s: &connect_session_runtime::Session,
        target: &connect_protocol::events::ConnectionState,
    ) -> bool {
        s.attachment(&self.attachment).is_some_and(|a| {
            a.participant.as_str() == target.participant_id
                && a.membership_epoch == target.membership_epoch
                && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                && a.generation > self.issued
                && self.stay.set(a.stay).is_ok()
        })
    }
    pub(super) fn active(&self) -> bool {
        self.current()
            && self.session.upgrade().is_some_and(|session| {
                session.read(self.slot, |s| {
                    s.attachment(&self.attachment).is_some_and(|a| {
                        self.stay.get() == Some(&a.stay)
                            && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                    })
                }) == Ok(true)
            })
    }
    /// Name this published line for signals. The Store proves the route, the
    /// member and the endpoint again at every read.
    pub(crate) fn signal_origin(
        &self,
        store: &connect_store::Store,
        conversation: &str,
        identity: &str,
        target: &connect_protocol::events::ConnectionState,
        route_credential: &str,
    ) -> connect_protocol::Result<Arc<connect_store::InstalledTelephoneOrigin>> {
        let forbidden = connect_protocol::Error::forbidden;
        if !self.published_present()
            || self.public != target.connection_id
            || self.generation != target.generation
            || self.endpoint.id != target.endpoint_id
        {
            return Err(forbidden());
        }
        let call = self
            .context
            .prepared_call_reference()
            .map_err(|_| forbidden())?;
        store.installed_telephone_origin(
            connect_store::InstalledTelephone {
                record_id: self.record.clone(),
                connection_id: self.public.clone(),
                runtime_connection_id: self.connection.as_str().into(),
                sip_call_id: call.expose_secret().into(),
                conversation_id: conversation.into(),
                session_id: target.session_id.clone(),
                participant_id: target.participant_id.clone(),
                membership_epoch: target.membership_epoch,
                generation: target.generation,
                identity_id: identity.into(),
                route_credential_id: route_credential.into(),
                codec: self.codec.name.clone(),
                // Without a controller there is no stream that could change.
                // No audience plan names revision 0.
                receiver_revision: self
                    .controller
                    .get()
                    .and_then(BackRef::upgrade)
                    .map_or(0, |controller| controller.revision()),
            },
            self.membership.clone(),
            self.credential.clone(),
            self.endpoint.clone(),
        )
    }
    pub(in crate::canonical_media) fn in_slot(&self, slot: SlotRef, stay: u64) -> bool {
        self.slot == slot && self.stay.get() == Some(&stay)
    }

    /// The generation of this phone's attachment now, while it is the same
    /// stay. Read from the Session, so never during one of its turns.
    pub(in crate::canonical_media) fn generation_now(&self) -> Option<u64> {
        let owner = self.session.upgrade()?;
        self.generation_in(&owner)
    }

    fn generation_in(&self, owner: &SessionRuntime) -> Option<u64> {
        owner
            .read(self.slot, |s| {
                s.attachment(&self.attachment)
                    .filter(|a| {
                        self.stay.get() == Some(&a.stay)
                            && a.state != connect_session_runtime::AttachmentState::Retired
                    })
                    .map(|a| a.generation)
            })
            .ok()?
    }

    /// The receipt comes only from SessionRuntime::published_telephones.
    /// Pin the same provenance for the controller, target and cut. The
    /// credential and endpoint are live vetoes, never cached permissions.
    pub(in crate::canonical_media) fn takeback_origin(
        &self,
        store: &connect_store::Store,
        p: &crate::session_runtime::publications::PublishedTelephone,
        account: &crate::telephone_replacement::account::Account,
    ) -> connect_protocol::Result<Arc<connect_store::InstalledTelephoneOrigin>> {
        let deny = connect_protocol::Error::forbidden;
        if self.origin.get().is_none() {
            let value = self.signal_origin(
                store,
                &p.conversation,
                &p.identity,
                &p.target,
                &account.route.credential_id,
            )?;
            let _ = self.origin.set(value);
        }
        let origin = self.origin.get().ok_or_else(deny)?;
        let f = origin.facts();
        if !origin.current()
            || !self.published_present()
            || f.route_credential_id != account.route.credential_id
            || f.connection_id != p.target.connection_id
            || f.generation != p.target.generation
            || f.session_id != p.target.session_id
            || f.participant_id != p.target.participant_id
            || f.membership_epoch != p.target.membership_epoch
            || f.conversation_id != p.conversation
            || f.identity_id != p.identity.as_ref()
        {
            return Err(deny());
        }
        Ok(origin.clone())
    }

    pub(in crate::canonical_media) fn slot(&self) -> SlotRef {
        self.slot
    }
    pub(crate) fn connection(&self) -> &ConnectionId {
        &self.connection
    }
    pub(crate) fn public(&self) -> &str {
        &self.public
    }
    pub(crate) fn route_reference(&self) -> Option<&str> {
        self.endpoint.secret_ref.as_deref()
    }
    /// Cancelled when this line ended, whatever the reason. It never returns.
    pub(crate) fn ended(&self) -> CancellationToken {
        self.stop.clone()
    }
    pub(crate) fn retire(&self) {
        self.stop.cancel();
        self.tone_start.cancel();
    }
    pub(crate) fn tone_start(&self) -> CancellationToken {
        self.tone_start.clone()
    }
    /// The two roles at the start of a move away from this phone. They can
    /// differ from those the phone came with, as after a mute.
    pub(in crate::canonical_media) fn hold_roles(&self) -> Option<HeldRoles> {
        Some(HeldRoles([
            self.membership.telephone_role(true)?,
            self.membership.telephone_role(false)?,
        ]))
    }
    /// Independent of the physical dialog. A peer BYE alone must not be
    /// mistaken for a withdrawn route credential or a changed role.
    pub(in crate::canonical_media) fn takeback_authority_current(&self, held: &HeldRoles) -> bool {
        self.origin.get().is_some_and(|pin| pin.current()) && held.current(self)
    }

    pub(in crate::canonical_media) async fn withdrawn(&self) {
        tokio::select! {
            _=self.retired()=>{},
            _=self.membership.telephone_role_changed()=>{},
        }
    }
    /// As `withdrawn`, for a move that holds the roles of its own start.
    pub(in crate::canonical_media) async fn takeback_withdrawn(&self, held: &HeldRoles) {
        tokio::select! {
            _=self.retired()=>{},
            _=held.changed()=>{},
        }
    }
    pub(crate) async fn retired(&self) {
        tokio::select! {
            _=self.stop.cancelled()=>{},
            _=self.membership.telephone_retired()=>{},
            _=self.endpoint.invalidated()=>{},
            _=withdrawn(&self.credential)=>{},
            _=self.context.route_retired(&self.connection,self.generation)=>{},
        }
    }
    /// Start only after the exact replacement is public. Never reuse the
    /// confirmation digits, or carry a live host or authority across idle input.
    async fn receive_tones(self: &Arc<Self>) {
        // A refused subscription or a dropped watcher must also free the
        // completed move. Neither can undo a confirmed audio route.
        let starting = self.tone_start.clone().drop_guard();
        let Some(owner) = self.session.upgrade() else {
            return;
        };
        let published = owner
            .committed_telephone(self.slot, &self.record, self)
            .await;
        drop(owner);
        let Some(published) = published else { return };
        let Some(host) = self.host.upgrade() else {
            return;
        };
        let Some(leg) = host.installed_signal_leg(published) else {
            return;
        };
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        let subscription =
            crate::canonical_native_dtmf::wait::metadata(&host.stop, &self.stop, until, || {
                leg.subscribe(&host)
            })
            .await;
        drop(host);
        let Ok(mut received) = subscription else {
            tracing::debug!("Moved telephone could not register its signal source");
            return;
        };
        let source = crate::canonical_sip_signal::SipLeg::Installed(leg);
        // Core now queues INFO on this exact registration, including while
        // the observer is waiting for its first turn to drain it.
        drop(starting);
        while let Some(observed) = received.recv().await {
            let Some(host) = self.host.upgrade() else {
                return;
            };
            if let Err(error) = host.enqueue_received_dtmf(source.clone(), observed) {
                tracing::debug!(code=%error.code, "Moved telephone signal refused before admission");
            }
        }
    }
    pub(crate) async fn watch(self: Arc<Self>) {
        {
            let ended = async {
                tokio::select! {
                    biased;
                    _ = self.retired() => {},
                    _ = super::roles::follow(&self) => {},
                }
            };
            tokio::pin!(ended);
            tokio::select! {
                biased;
                _ = &mut ended => {},
                // Loss of a signal subscription cannot hang up an audio call.
                _ = self.receive_tones() => ended.await,
            }
        }
        Box::pin(self.end()).await;
    }
    /// True only if Core joined adapter cleanup for this exact route and
    /// the original attachment is now absent. Authority loss alone is not
    /// an adapter acknowledgement.
    pub(crate) async fn end(&self) -> bool {
        self.retire();
        *self.release.get_or_init(|| self.join_end()).await
    }

    pub(in crate::canonical_media) async fn confirmed_absent(&self) -> bool {
        matches!(
            self.context.route_ended().await,
            rvoip_sip::SipReplacementRouteEnd::Released
        ) && self.context.confirmed_bye()
            && !self
                .context
                .route_attached(&self.connection, self.generation)
    }

    /// The physical watcher can win the race with the move's own listener.
    /// Resolve that same preparation before generic detach can report a
    /// credential withdrawal for an ordinary hangup. The stop is latched
    /// before this lookup, so no subsequent move can capture this line.
    async fn end_takeback(&self, owner: &SessionRuntime, active: u64) {
        if self.origin.get().is_none() {
            return;
        }
        let Some(plans) = self.host.upgrade().and_then(|host| {
            Some(
                host.replacer
                    .get()?
                    .moves_from_installed_phone(self.slot, &self.attachment),
            )
        }) else {
            return;
        };
        for plan in plans {
            if !plan
                .source
                .phone()
                .is_some_and(|p| std::ptr::eq(p.as_ref(), self))
            {
                continue;
            }
            if owner.read(self.slot, |s| {
                matches!(
                    s.phase(&plan.original),
                    Some(connect_session_runtime::MovePhase::Preparing)
                ) && s
                    .attachment(&self.attachment)
                    .is_some_and(|a| a.generation == active)
            }) != Ok(true)
            {
                continue;
            }
            if let Some(observation) = plan.pending_cancelled_start() {
                observation.await;
            }
            let _ = owner.turn(self.slot, |s| {
                (
                    (),
                    resolve_takeback_loss(
                        s,
                        &plan.original,
                        &self.attachment,
                        active,
                        plan.source.phone_authority() == Some(true),
                    ),
                )
            });
        }
    }

    async fn join_end(&self) -> bool {
        if let Some(policy) = self.policy.upgrade() {
            // The private routes of this phone end. Whoever stays in the pair
            // is still kept apart from the call until their return.
            policy.remove_private_rtp_member(&self.connection);
        }
        if let Some(host) = self.host.upgrade() {
            self.retirement.before_detach(&host.stop).await;
        }
        if let (Some(owner), Some(&stay)) = (self.session.upgrade(), self.stay.get()) {
            if let Some(active) = self.generation_in(&owner) {
                self.end_takeback(&owner, active).await;
            }
            // A change of role can pass between the look and the end. It is
            // still the same stay, so the end is told with the new generation.
            let mut told = stay;
            while let Some(active) = self.generation_in(&owner) {
                told = active;
                if owner
                    .project_disconnect(self.slot, &self.attachment, active)
                    .is_ok()
                {
                    break;
                }
                // Publication can lose its route between Core's cut and its projection.
                let moved_on = owner.turn(self.slot, |s| {
                    if s.attachment(&self.attachment)
                        .is_none_or(|a| a.generation != active)
                    {
                        return (true, Vec::new());
                    }
                    if owner.public_of(&self.attachment).is_some() {
                        return (false, Vec::new());
                    }
                    (false, s.detach(&self.attachment))
                });
                if moved_on != Ok(true) {
                    break;
                }
            }
            self.report_gone(&owner, told);
        }
        if let Some(host) = self.host.upgrade() {
            // The admitted route now belongs to Core. Never end a different
            // context, or use the old preparation generation to detach it.
            let attached = || {
                self.context
                    .route_attached(&self.connection, self.generation)
            };
            if attached() {
                let joined = host
                    .core
                    .end_connection(self.connection.clone(), EndReason::Normal)
                    .await
                    .is_ok();
                // An adapter acknowledgement cannot substitute for removal.
                if attached() {
                    host.retirement_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    return false;
                }
                return joined;
            }
        }
        // Core can already have retired this exact route during a
        // replacement. A vanished lookup alone is never confirmation.
        matches!(
            self.context.route_ended().await,
            rvoip_sip::SipReplacementRouteEnd::Released
        )
    }
}

pub(in crate::canonical_media) fn resolve_takeback_loss(
    s: &mut connect_session_runtime::Session,
    original: &connect_session_runtime::OriginalId,
    phone: &AttachmentId,
    generation: u64,
    authorized: bool,
) -> Vec<connect_session_runtime::Effect> {
    use connect_session_runtime::{AttachmentState, MovePhase};
    if !s
        .attachment(phone)
        .is_some_and(|a| a.generation == generation && a.state == AttachmentState::Active)
        || !matches!(s.phase(original), Some(MovePhase::Preparing))
    {
        return Vec::new();
    }
    if authorized {
        s.prepare_refused(original)
    } else {
        s.revoke_preparation(original)
    }
}

impl Line {
    /// Whoever records that a person left learns that this line is gone, as
    /// for a device. A plain detach wakes them only when nobody is connected
    /// any more, so without this nothing is saved while others stay.
    fn report_gone(&self, owner: &SessionRuntime, active: u64) {
        let session = owner.read(self.slot, |s| {
            s.delivery_fence().map(|(session, _)| session.clone())
        });
        if let (Ok(Some(session)), Some(writer)) = (session, owner.membership.get()) {
            writer
                .delivery
                .disconnected(session.as_str(), &self.attachment, active);
        }
    }
}
