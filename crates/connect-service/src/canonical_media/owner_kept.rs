//! The person who stays while the other one changes device. Their own line is
//! never called, re-invited or muted by the move, whichever kind it is.
use super::*;
use crate::{canonical_runtime::Runtime, initial_telephone::policy::Leg};
use connect_media::replace::{
    live::{ConnectionProjection, NativeMedia, SessionProjection},
    target::Refusal,
    OwnerConnection,
};
use connect_protocol::{
    connection_control::PreparedConnection, provisioning::EndpointTransport, Error, Result,
};
use connect_session_runtime::{AttachmentState, ConnectionId as Attachment, SlotRef};
use connect_store::RetainedOrigin;

pub(crate) struct Kept {
    pub(crate) origin: RetainedOrigin,
    line: Line,
}

enum Line {
    Device(Arc<Connection>),
    /// A phone that this server called. Its sound has no Session route: the
    /// installed pair rights of [`sip_installed::Retained`] name both people.
    Phone(Arc<Leg>),
}

impl Policy {
    /// The live admission behind one line, of a device or of a called phone.
    pub(crate) fn retained_origin(&self, id: &ConnectionId) -> Result<RetainedOrigin> {
        Ok(match self.entry(id) {
            Ok(entry) if entry.origin.runtime_connection_id() == id.as_str() => {
                entry.origin.clone().into()
            }
            Ok(_) => return Err(Error::forbidden()),
            Err(_) => RetainedOrigin::Phone(
                self.initial_target(id)
                    .ok()
                    .flatten()
                    .ok_or_else(Error::forbidden)?
                    .origin()
                    .map_err(|_| Error::forbidden())?,
            ),
        })
    }
}

impl Kept {
    pub(super) fn find(runtime: &Runtime, id: &ConnectionId) -> Result<Self> {
        if let Ok(entry) = runtime.media.entry(id) {
            return Ok(Self {
                origin: entry.origin.clone().into(),
                line: Line::Device(entry),
            });
        }
        let leg = runtime
            .media
            .initial_target(id)
            .map_err(|_| Error::forbidden())?
            .ok_or_else(Error::forbidden)?;
        Ok(Self {
            origin: runtime.media.retained_origin(id)?,
            line: Line::Phone(leg),
        })
    }

    /// Only a device has the native connection that the callers of this ask
    /// for. What a phone cannot take part in is refused here.
    pub(super) fn device(&self) -> ControlResult<&Arc<Connection>> {
        match &self.line {
            Line::Device(entry) => Ok(entry),
            Line::Phone(_) => Err(StreamControlError::Authority),
        }
    }

    pub(super) fn is_phone(&self) -> bool {
        matches!(self.line, Line::Phone(_))
    }

    pub(super) fn is_device(&self, entry: &Arc<Connection>) -> bool {
        self.device().is_ok_and(|kept| Arc::ptr_eq(kept, entry))
    }

    pub(super) fn subject(&self) -> &str {
        match &self.line {
            Line::Device(entry) => &entry.principal.subject,
            Line::Phone(leg) => &leg.target.principal.subject,
        }
    }

    pub(super) fn peer_ended(&self) -> bool {
        match &self.line {
            Line::Device(entry) => entry.physical_retirement.peer_ended(),
            Line::Phone(leg) => !leg.admitted_dialog_is_live(),
        }
    }

    pub(super) fn live(&self, runtime: &Runtime) -> bool {
        let id = ConnectionId::from_string(self.origin.runtime_connection_id());
        match &self.line {
            Line::Device(_) => runtime.native_connection_live(&id),
            Line::Phone(leg) => {
                !self.peer_ended()
                    && runtime
                        .media
                        .initial_target(&id)
                        .is_ok_and(|now| now.is_some_and(|now| Arc::ptr_eq(&now, leg)))
            }
        }
    }

    pub(super) fn lifetime_changes(
        &self,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
        match &self.line {
            Line::Device(entry) => entry.lifetime_changes(),
            // The Session and the phone's own route say when a phone ends.
            Line::Phone(_) => None,
        }
    }

    /// The very same call is still in this Session, and nobody has taken the
    /// phone aside into a private consultation or put it on hold for one.
    pub(super) fn phone_current(&self, runtime: &Runtime, slot: SlotRef) -> Result<()> {
        let origin = &self.origin;
        let id = Attachment::new(origin.runtime_connection_id()).map_err(|_| Error::forbidden())?;
        let runtime_id = ConnectionId::from_string(origin.runtime_connection_id());
        let present = runtime
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .read(slot, |s| {
                s.attachment(&id).is_some_and(|a| {
                    a.participant.as_str() == origin.participant_id()
                        && a.membership_epoch == origin.membership_epoch()
                        && matches!(a.state, AttachmentState::Active)
                        && s.permit_of(&a.participant)
                            .is_some_and(|p| p.epoch == origin.membership_epoch())
                        && !s.consults(&a.participant)
                }) && s.floor(&id).is_none()
            })
            .map_err(|_| Error::forbidden())?;
        if !self.is_phone()
            || !present
            || !self.live(runtime)
            || runtime.media.in_private_audio(&runtime_id)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// What the preparation of the new device may know about a phone. No
    /// native offer exists and none is made up: the document is empty.
    fn project_phone(
        &self,
        expected: &OwnerConnection,
        source: &NativeMedia,
        deadline: i64,
    ) -> std::result::Result<NativeMedia, Refusal> {
        let Line::Phone(leg) = &self.line else {
            return Err(Refusal::forbidden());
        };
        let known = self.origin.phone().ok_or_else(Refusal::forbidden)?.source();
        let until = leg
            .target
            .principal
            .expires_at
            .ok_or_else(Refusal::forbidden)?
            .timestamp();
        if expected.runtime_connection_id != self.origin.runtime_connection_id()
            || expected.connection_id != self.origin.connection_id()
        {
            return Err(Refusal::forbidden());
        }
        let session = &source.target.session;
        Ok(NativeMedia {
            target: ConnectionProjection {
                session: SessionProjection {
                    session: session.session.clone(),
                    actor: known.target.clone(),
                    conversation_revision: session.conversation_revision,
                    present: true,
                },
                connection: PreparedConnection {
                    connection_id: self.origin.connection_id().into(),
                    conversation_id: self.origin.conversation_id().into(),
                    session_id: self.origin.session_id().into(),
                    participant_id: self.origin.participant_id().into(),
                    membership_epoch: self.origin.membership_epoch(),
                    endpoint_id: known.endpoint_id.clone(),
                    generation: self.origin.generation(),
                    revision: 1,
                    state: "ready".into(),
                },
                runtime_connection_id: self.origin.runtime_connection_id().into(),
                device_id: known.device_id.clone(),
                endpoint_address: known.destination.clone(),
                endpoint_transport: EndpointTransport::Telephone,
                endpoint_capabilities: Vec::new(),
                accepted_capabilities: serde_json::json!({}),
                presence_role: known.target.role.clone(),
                offer: serde_json::json!({}),
                private_consultation: None,
                handoff_preparation: false,
                publication_suspended: false,
            },
            source: None,
            snapshot_stamp: None,
            packet_epoch: None,
            permits_subscriptions: false,
            expires_at: deadline.min(until),
        })
    }
}

impl owner_move::NativeMove {
    /// The kept person is heard by the moving device, or may only listen and so
    /// has nothing to be heard. For a phone the pair
    /// right answers that names both people, never its right to speak alone.
    pub(super) fn hears_kept(&self) -> bool {
        match &self.sip {
            Some(sip) if self.retained.is_phone() => sip.current(),
            _ => self.edges.remote_current() || self.beside_silence(),
        }
    }

    /// The moving device has a direction to send in. Beside a phone the kept
    /// person hears it. In a larger call of devices it may be somebody else, so
    /// this never says what the kept person receives.
    pub(super) fn mover_heard(&self) -> bool {
        match &self.sip {
            Some(sip) if self.retained.is_phone() => sip.current(),
            _ => self.heard(),
        }
    }

    /// The kept person's own current owner, whichever line they are on.
    pub(super) fn kept_owner(&self) -> ControlResult<MediaOwner> {
        match (self.retained.device(), &self.sip) {
            (Ok(kept), _) => owner_members::active(kept),
            (Err(_), Some(phone)) => phone.control_owner(),
            (Err(denied), None) => Err(denied),
        }
    }

    pub(super) fn kept_principal(&self) -> ControlResult<&AuthenticatedPrincipal> {
        match (self.retained.device(), &self.sip) {
            (Ok(kept), _) => Ok(&kept.principal),
            (Err(_), Some(phone)) => Ok(&phone.phone.principal),
            (Err(denied), None) => Err(denied),
        }
    }

    pub(crate) fn project_incumbents(
        &self,
        source: &OwnerConnection,
        retained: &OwnerConnection,
        deadline: i64,
    ) -> std::result::Result<(NativeMedia, NativeMedia), Refusal> {
        let runtime = self.current().map_err(|_| Refusal::forbidden())?;
        if let Ok(kept) = self.retained.device() {
            return self.project_devices(&runtime, kept, source, retained, deadline);
        }
        // The mover may have taken this phone over from somebody. The private
        // invitation that began it is spent: both current directions prove so.
        let source = self
            .source
            .device()
            .map_err(|_| Refusal::forbidden())?
            .project_beside_phone(source, deadline)?;
        let phone = self.retained.project_phone(retained, &source, deadline)?;
        Ok((source, phone))
    }
}
