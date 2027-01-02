//! The one phone that a handoff may keep. Every phone of the Session is
//! accounted for here. Only the retained caller may be one of them.
use super::*;

/// Current facts of the kept phone, read with the rest of the scene.
pub(super) struct Phone {
    pub connection: String,
    pub identity: String,
    /// The same description that a private consultation records.
    pub slot: serde_json::Value,
    pub expires_at: i64,
    /// Devices that hear the phone once the switch is made.
    pub listeners: BTreeSet<String>,
    // The endpoint credential comes first where the phone has one.
    actors: Vec<crate::Actor>,
}

impl Phone {
    /// Neither credential of the phone may speak for the other.
    pub(super) fn permits_recipient(&self, identity: &str) -> bool {
        self.actors.iter().all(|a| a.permits_recipient(identity))
    }

    pub(super) fn may_receive(&self) -> bool {
        self.actors
            .first()
            .is_some_and(|a| a.permits("stream.subscribe"))
    }
}

fn unsupported(code: &str, message: &str) -> Error {
    Error::new(code, message)
}

/// The phone in the caller's place. A phone in any other place is refused
/// before anything changes, whatever its own grants say.
pub(super) fn kept<'a>(
    phones: &'a [SipAudienceOrigin],
    context: &NativeHandoffContext,
) -> Result<Option<&'a SipAudienceOrigin>> {
    if phones.iter().any(|phone| {
        phone.participant_id() == context.source_participant
            || phone.participant_id() == context.target_participant
    }) {
        return Err(unsupported(
            "telephone-agent-unsupported",
            "A person on a phone can't give or take a handoff",
        ));
    }
    match phones {
        [] => Ok(None),
        [SipAudienceOrigin::Installed(_)] => Err(super::super::moved_telephone_stays()),
        [phone] if phone.connection_id() == context.retained_connection_id => Ok(Some(phone)),
        _ => Err(unsupported(
            "telephone-audience-unsupported",
            "A handoff supports no phone besides the caller",
        )),
    }
}

/// Resolve the phone against current rows, never against its cached origin.
/// `natives` are the devices already counted in this Session.
pub(super) fn resolve(
    store: &Store,
    c: &Connection,
    selection: &NativeHandoffSelection,
    context: &NativeHandoffContext,
    natives: &BTreeSet<String>,
    scopes: &mut Vec<AuthorityScope>,
) -> Result<Option<Phone>> {
    let phone = kept(&selection.phones, context)?;
    store.require_sip_roster(
        c,
        &context.conversation_id,
        &context.session_id,
        &phone
            .iter()
            .map(|phone| phone.runtime_connection_id().to_owned())
            .collect(),
        false,
    )?;
    let Some(phone) = phone else {
        return Ok(None);
    };
    if phone.session_id() != context.session_id
        || phone.conversation_id() != context.conversation_id
        || natives.contains(phone.connection_id())
    {
        return Err(Error::forbidden());
    }
    let (needed, slot, expires_at) = phone.facts(store, c)?;
    // The credentials, member and call that were selected stay the ones used.
    if selection.kept.as_ref().is_some_and(|kept| *kept != slot) {
        return Err(Error::forbidden());
    }
    let member = crate::runtime_membership::adapters::require(
        c,
        &context.session_id,
        phone.participant_id(),
        phone.membership_epoch(),
    )?;
    let identity = slot["identity_id"].as_str().ok_or_else(Error::storage)?;
    if member.identity != identity
        || !connect_protocol::session_control::role_permits_rtp_source(&member.role)
    {
        return Err(Error::forbidden());
    }
    let actors = ["endpoint_credential_id", "route_credential_id"]
        .iter()
        .filter_map(|name| slot[*name].as_str())
        .map(|credential| crate::identity::actor_from_connection(c, credential))
        .collect::<Result<Vec<_>>>()?;
    if actors.is_empty() {
        return Err(Error::storage());
    }
    scopes.extend(needed);
    Ok(Some(Phone {
        connection: phone.connection_id().into(),
        identity: identity.into(),
        slot,
        expires_at,
        listeners: BTreeSet::new(),
        actors,
    }))
}

/// Current readers of the kept phone under the handoff's own interval.
pub(super) struct PhoneRead {
    pub connection: String,
    pub incoming: String,
    pub listeners: BTreeSet<String>,
    pub read: Arc<SipAudienceRead>,
}

impl NativeHandoffRead {
    /// Whether the caller who stays is on a phone.
    pub fn keeps_phone(&self) -> bool {
        self.phone.is_some()
    }

    /// The kept caller's own current read, when the caller is on a phone.
    pub fn sip(&self, id: &str) -> Option<Arc<SipAudienceRead>> {
        self.phone
            .as_ref()
            .filter(|phone| phone.connection == id)
            .map(|phone| phone.read.clone())
    }

    /// `native` hears the phone after the switch. An agent who leaves, and an
    /// observer outside this handoff, have no such pair.
    pub fn sip_receive(
        &self,
        native: &str,
        sip: &str,
    ) -> Option<(&SipAudienceRead, &NativeMediaRead)> {
        let phone = self
            .phone
            .as_ref()
            .filter(|phone| phone.connection == sip)?;
        let native = phone
            .listeners
            .contains(native)
            .then(|| self.media(native, None))??;
        Some((&phone.read, native))
    }

    /// Only the incoming agent is heard by the phone.
    pub fn sip_send(
        &self,
        sip: &str,
        native: &str,
    ) -> Option<(&SipAudienceRead, &NativeMediaRead)> {
        let phone = self
            .phone
            .as_ref()
            .filter(|phone| phone.connection == sip)?;
        let native = (phone.incoming == native).then(|| self.media(native, None))??;
        Some((&phone.read, native))
    }
}

impl NativeHandoffSelection {
    /// Accept a phone only through its own origin. The device list cannot
    /// carry one, so a phone never stands in for an agent by mistake.
    pub(crate) fn new(
        origin: NativeHandoffOrigin,
        sources: Vec<Arc<NativeMediaOrigin>>,
        phones: Vec<SipAudienceOrigin>,
    ) -> Self {
        Self {
            origin,
            sources,
            phones,
            kept: None,
        }
    }
}

#[cfg(test)]
impl Store {
    /// Read the scene of a handoff whose Session has phones.
    pub(crate) fn try_handoff_read_with_phones_for_test(
        &self,
        origin: &NativeHandoffOrigin,
        sources: &[Arc<NativeMediaOrigin>],
        phones: &[SipAudienceOrigin],
    ) -> Result<NativeHandoffRead> {
        self.try_handoff_scene_read(NativeHandoffSelection::new(
            origin.clone(),
            sources.to_vec(),
            phones.to_vec(),
        ))
    }
}
