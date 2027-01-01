//! The source of a move is either one admitted device or the exact SIP
//! programme that a completed move installed. A receipt alone is not a line.
use super::{
    owner_program::renewal::Sender,
    owner_telephone::line::{HeldRoles, Line},
    *,
};
use crate::canonical_runtime::Runtime;
use connect_protocol::{provisioning::EndpointTransport, Error, Result};
use connect_session_runtime::{AttachmentState, ConnectionId as Attachment, SlotRef};
use connect_store::MoveOrigin;
use rvoip_core::staged_streams::{reliable_data::same_credential, MediaParticipantSource};

pub(crate) struct Source {
    pub(crate) origin: MoveOrigin,
    pub(super) original_view: Arc<PeerConnectionProjection>,
    pub(super) principal: AuthenticatedPrincipal,
    pub(crate) physical_retirement: Arc<PhysicalRetirement>,
    route: Route,
}

enum Route {
    Native(Arc<Connection>),
    Installed(Arc<Line>, Sender, HeldRoles),
}

impl Runtime {
    pub(crate) fn move_origin(&self, sid: &str, id: &ConnectionId) -> Result<MoveOrigin> {
        if let Ok(entry) = self.media.entry(id) {
            return (entry.origin.runtime_connection_id() == id.as_str())
                .then(|| MoveOrigin::Device(entry.origin.clone()))
                .ok_or_else(Error::forbidden);
        }
        self.published_source(sid, id).map(|(_, origin)| origin)
    }

    fn published_source(&self, sid: &str, id: &ConnectionId) -> Result<(Arc<Line>, MoveOrigin)> {
        let mut published = self
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .published_telephones(sid)?
            .into_iter()
            .filter(|p| p.line.connection() == id);
        let p = published.next().ok_or_else(Error::forbidden)?;
        if published.next().is_some() || !p.line.published_present() {
            return Err(Error::forbidden());
        }
        let (_, account) =
            self.telephone_account(p.line.route_reference().ok_or_else(Error::forbidden)?)?;
        let origin = p.line.takeback_origin(&self.media.store, &p, &account)?;
        Ok((p.line, MoveOrigin::Installed(origin)))
    }
}

impl Source {
    pub(super) fn find(
        runtime: &Runtime,
        slot: SlotRef,
        sid: &str,
        id: &ConnectionId,
        retained: &owner_kept::Kept,
        allow_phone: bool,
    ) -> Result<Self> {
        if let Ok(entry) = runtime.media.entry(id) {
            return Ok(Self {
                origin: MoveOrigin::Device(entry.origin.clone()),
                original_view: entry.original_view.clone(),
                principal: entry.principal.clone(),
                physical_retirement: entry.physical_retirement.clone(),
                route: Route::Native(entry),
            });
        }
        if !allow_phone {
            return Err(Error::forbidden());
        }
        let kept = retained.device().map_err(denied_source)?;
        let (line, origin) = runtime.published_source(sid, id)?;
        let sender = Sender::capture(&line, true).ok_or_else(Error::forbidden)?;
        if !sender.beside(kept) {
            return Err(Error::forbidden());
        }
        let roles = line.hold_roles().ok_or_else(Error::forbidden)?;
        let source = Self {
            origin,
            original_view: line
                .projection
                .get()
                .cloned()
                .ok_or_else(Error::forbidden)?,
            principal: sender.principal().clone(),
            physical_retirement: line.retirement.clone(),
            route: Route::Installed(line, sender, roles),
        };
        source.check_phone(runtime, slot, kept)?;
        Ok(source)
    }

    pub(super) fn device(&self) -> ControlResult<&Arc<Connection>> {
        match &self.route {
            Route::Native(device) => Ok(device),
            Route::Installed(..) => Err(StreamControlError::Authority),
        }
    }

    pub(super) fn phone(&self) -> Option<&Arc<Line>> {
        match &self.route {
            Route::Native(_) => None,
            Route::Installed(line, ..) => Some(line),
        }
    }

    /// Whether the phone's account and both roles are still those this move
    /// began with. None for a device.
    pub(super) fn phone_authority(&self) -> Option<bool> {
        match &self.route {
            Route::Native(_) => None,
            Route::Installed(line, _, roles) => Some(line.takeback_authority_current(roles)),
        }
    }

    /// The same question without the source, for the guard of a writer.
    pub(super) fn phone_guard(&self) -> Option<impl Fn() -> bool + Send + Sync + 'static> {
        match &self.route {
            Route::Native(_) => None,
            Route::Installed(line, _, roles) => {
                let (line, roles) = (line.clone(), roles.clone());
                Some(move || line.published_present() && roles.current(&line))
            }
        }
    }

    /// Wait until this move may no longer leave the phone. Never for a device.
    pub(super) fn phone_withdrawn(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let phone = match &self.route {
            Route::Native(_) => None,
            Route::Installed(line, _, roles) => Some((line.clone(), roles.clone())),
        };
        async move {
            match phone {
                Some((line, roles)) => line.takeback_withdrawn(&roles).await,
                None => std::future::pending().await,
            }
        }
    }

    pub(super) fn names_phone(&self, id: &ConnectionId) -> bool {
        self.phone().is_some_and(|line| line.connection() == id)
    }

    pub(crate) fn current_phone(&self) -> bool {
        match &self.route {
            Route::Native(_) => true,
            Route::Installed(line, _, roles) => {
                line.published_present()
                    && roles.current(line)
                    && !self.principal.is_expired()
                    && self.origin.installed().is_some_and(|pin| pin.current())
            }
        }
    }

    pub(super) fn check_phone(
        &self,
        runtime: &Runtime,
        slot: SlotRef,
        kept: &Arc<Connection>,
    ) -> Result<()> {
        let Route::Installed(line, sender, _) = &self.route else {
            return Err(Error::forbidden());
        };
        let old = Attachment::new(self.origin.runtime_connection_id()).map_err(denied_source)?;
        let remote = Attachment::new(kept.origin.runtime_connection_id()).map_err(denied_source)?;
        let present = runtime
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .read(slot, |s| {
                s.attachment(&old).is_some_and(|a| {
                    line.in_slot(slot, a.stay)
                        && a.state == AttachmentState::Active
                        && a.participant.as_str() == self.origin.participant_id()
                        && a.membership_epoch == self.origin.membership_epoch()
                        && s.permit_of(&a.participant)
                            .is_some_and(|p| p.epoch == a.membership_epoch)
                        && !s.consults(&a.participant)
                }) && s
                    .attachment(&remote)
                    .is_some_and(|a| !s.consults(&a.participant))
                    && s.floor(&old).is_none()
                    && s.floor(&remote).is_none()
            });
        if present != Ok(true)
            || !sender.installed(line)
            || !sender.beside(kept)
            || !self.current_phone()
            || runtime.media.in_private_audio(line.connection())
            || runtime
                .media
                .in_private_audio(&ConnectionId::from_string(remote.as_str()))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(super) fn active(&self) -> ControlResult<MediaOwner> {
        match &self.route {
            Route::Native(entry) => owner_members::active(entry),
            Route::Installed(line, sender, _)
                if self.current_phone()
                    && sender.installed(line)
                    && line.names(&sender.owner().connection) =>
            {
                let mut owner = sender.owner().clone();
                owner.may_route_source = false;
                Ok(owner)
            }
            _ => Err(StreamControlError::Authority),
        }
    }

    pub(super) fn phone_stream(&self, source: &MediaSource) -> bool {
        matches!(&self.route, Route::Installed(_, sender, _)
            if self.current_phone() && sender.matches_source(source))
    }

    pub(super) fn phone_participant(&self, source: &MediaParticipantSource) -> bool {
        self.names_phone(&source.connection)
            && self.current_phone()
            && source.medium == Medium::Audio
            && source.conversation.as_str() == self.origin.conversation_id()
            && source.session.as_str() == self.origin.session_id()
            && source.participant.as_str() == self.origin.participant_id()
            && source.identity.as_str() == self.original_view.session.actor.identity_id
            && source.membership_epoch == self.origin.membership_epoch()
            && same_credential(&source.principal, &self.principal)
    }

    pub(super) fn view(&self) -> Option<&Arc<connect_session_runtime::RouteView>> {
        match &self.route {
            Route::Native(device) => device.owner_view.get(),
            Route::Installed(_, sender, _) => sender.view(),
        }
    }

    pub(super) fn lifetime_changes(
        &self,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
        self.device().ok()?.lifetime_changes()
    }

    pub(super) fn has_ordinary_established_rtp(&self) -> bool {
        self.device()
            .is_ok_and(|d| d.has_ordinary_established_rtp())
    }
}

fn denied_source<T>(_: T) -> Error {
    Error::forbidden()
}

pub(super) fn native_destination(
    transport: &EndpointTransport,
    provisional: bool,
    video: bool,
) -> bool {
    matches!(
        transport,
        EndpointTransport::Quic | EndpointTransport::Webtransport
    ) && !provisional
        && !video
}

// No permission is held between the private capture and final publication.
// Each synchronous turn must prove the same physical route and codec afresh.
use rvoip_core::orchestrator::participant_control::ParticipantControlError;
use rvoip_sip::adapter::{
    SipCurrentMediaRoute, SipManagedRouteResource, SipManagedRouteRole, SipManagedRouteScope,
};

pub(super) struct RouteGuard<'a> {
    line: &'a Line,
    owner: SipManagedRouteResource,
    scope: SipManagedRouteScope,
}

impl Source {
    pub(super) fn route_guard(
        &self,
        record: &str,
        attempt: &crate::session_runtime::durable_sink::ExternalAttempt,
    ) -> Result<Option<RouteGuard<'_>>> {
        let Some(line) = self.phone() else {
            return Ok(None);
        };
        let scope = SipManagedRouteScope::new(
            (record, &attempt.id, &attempt.idempotency_key),
            line.connection.clone(),
            line.generation,
            SipManagedRouteRole::ReplacementSource,
        )
        .map_err(denied_source)?;
        Ok(Some(RouteGuard {
            line,
            owner: line.context.capture_managed_route_resource(),
            scope,
        }))
    }
}

pub(super) fn with_route<T>(
    route: Option<&RouteGuard<'_>>,
    enter: impl for<'a> FnOnce(
        Option<&SipCurrentMediaRoute<'a>>,
    ) -> std::result::Result<T, ParticipantControlError>,
) -> std::result::Result<T, ParticipantControlError> {
    let Some(route) = route else {
        return enter(None);
    };
    route
        .line
        .context
        .try_with_managed_final_route(&route.owner, &route.scope, |proof| {
            if !proof.is_current() || proof.codec() != &route.line.codec {
                return Err(ParticipantControlError::Authority);
            }
            enter(Some(&proof))
        })
        .map_err(|failure| {
            let error = failure.error();
            failure.finish();
            ParticipantControlError::Media(error)
        })?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_moved_phone_can_return_only_to_a_new_audio_device() {
        use EndpointTransport::*;
        for transport in [Quic, Webtransport] {
            assert!(native_destination(&transport, false, false));
            assert!(!native_destination(&transport, true, false));
            assert!(!native_destination(&transport, false, true));
        }
        for unsupported in [Telephone, Webrtc] {
            assert!(!native_destination(&unsupported, false, false));
        }
    }
}
