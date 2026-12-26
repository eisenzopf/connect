//! Resolve the signed receiver and its current Session peers without
//! consulting connection rows or enumerating other Rooms.
use super::*;
use connect_protocol::{membership::MemberView, native_streams::Command};

pub(crate) fn appearance(original: &MemberView, current: &MemberView) -> bool {
    original.active
        && current.active
        && original.conversation_id == current.conversation_id
        && original.identity_id == current.identity_id
        && original.participant_id == current.participant_id
        && original.membership_epoch == current.membership_epoch
        && original.membership_epoch != 0
}

impl control::PreparedControl {
    pub fn validate_selection_sources(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
        resumed: Option<&crate::RuntimeOffer>,
        defaults: &[String],
    ) -> Result<()> {
        let check = || match resumed {
            Some(receipt) => self.check_resumed(store, proof, receipt),
            None => self.check(store, proof),
        };
        check()?;
        match self.intent().command {
            Command::Subscribe => proof._owner.memberships.validate_selectors(
                &proof.metadata.actor,
                self.intent(),
                self.audience(),
                defaults,
            )?,
            Command::Unsubscribe => (),
            _ => return Err(Error::forbidden()),
        }
        check()
    }

    /// A signed receiver may select an original public telephone appearance.
    /// Its command audience and the telephone invitation must both contain
    /// the exact appearances. A finished handoff that put the receiver and
    /// the phone together stands in for that invitation, and for nothing else. The pair read separately enforces the endpoint,
    /// route, private floors, native signer and their current recipient grants.
    pub fn initial_selection_source(
        &self,
        store: &Store,
        target: &NativeMediaRead,
        phone: Arc<crate::InitialTelephoneMediaOrigin>,
    ) -> Result<Option<crate::InitialTelephoneNativeRead>> {
        let origin = self.origin();
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        let receiver = target.target();
        let member = &receiver.session.actor;
        let source = phone.source();
        if !matches!(
            self.intent().command,
            Command::Subscribe | Command::Unsubscribe
        ) && !self.intent().codec_update()
        {
            return Err(Error::forbidden());
        }
        if !active.current()
            || !target.current()
            || target.source().is_some()
            || receiver.runtime_connection_id != origin.runtime_connection_id()
            || receiver.connection.state != "ready"
            || receiver.session.conversation_k != self.conversation_key()
            || !appearance(&active.view.session.actor, member)
        {
            return Err(Error::forbidden());
        }
        if source.is_private_candidate()
            || source.session_id != origin.session_id()
            || source.conversation_id != origin.conversation_id()
            || source.target.participant_id == member.participant_id
            || !active.audience.addressed_to(&source.target)
            || !target.permits_subscriptions()
        {
            return Ok(None);
        }
        if !source.invited(member) {
            let c = store.try_connection()?;
            match handed_phone_pair(store, &c, origin, phone.connection_id()) {
                Ok(Some(_)) => {}
                Ok(None) => return Ok(None),
                Err(error) if error.code == "forbidden" => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        let pair = match store.try_initial_telephone_native_read(phone, origin.clone()) {
            Ok(pair) => pair,
            Err(error) if error.code == "forbidden" => return Ok(None),
            Err(error) => return Err(error),
        };
        if !target.current()
            || !pair.current()
            || pair.native().target().session_lifetime != receiver.session_lifetime
        {
            return Err(changed());
        }
        if !pair.native().permits_subscriptions()
            || !pair.phone().is_connected()
            || !appearance(&pair.phone().source().target, pair.phone().member())
            || !connect_protocol::session_control::role_permits_rtp_source(pair.phone().role())
        {
            return Ok(None);
        }
        Ok(Some(pair))
    }

    /// A retained receipt never grants a scene. The original subscriber
    /// must be current at both ends of the read, including after any
    /// parameter exchange. Only mutual grants can be offered to Core.
    pub fn selection_reads(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
        resumed: Option<&crate::RuntimeOffer>,
    ) -> Result<(
        NativeMediaRead,
        Vec<(Arc<NativeMediaOrigin>, NativeMediaRead)>,
    )> {
        // Codec renegotiation can preserve existing media sources. It has
        // no second, resumed subscription dispatch or new selector rights.
        let permitted = matches!(
            self.intent().command,
            Command::Subscribe | Command::Unsubscribe
        ) || (self.intent().codec_update() && resumed.is_none());
        if !permitted || self.intent().expected_revision != Some(self.stream_revision()) {
            return Err(Error::forbidden());
        }
        let check = || match resumed {
            Some(receipt) => self.check_resumed(store, proof, receipt),
            None => self.check(store, proof),
        };
        check()?;
        let receiver = self.origin();
        let target = store.session_media_read(receiver, None, Some(&proof._scopes))?;
        if target.target().connection.state != "ready" {
            return Err(Error::forbidden());
        }
        let target = store.seal_session_selection(receiver, None, target)?;
        let sources = store.selected_session_sources(receiver)?;
        check()?;
        if !target.current() {
            return Err(changed());
        }
        Ok((target, sources))
    }
}

fn changed() -> Error {
    // A captured roster or paired read already lost its generation. There
    // need not be a second event before the original can take a fresh read.
    crate::installation_ownership::native_work_changed();
    Error::new(
        "authority-busy",
        "Session selection changed during admission",
    )
}

type Sources = Vec<(Arc<NativeMediaOrigin>, NativeMediaRead)>;

impl crate::NativeSessionCodecRead {
    pub fn session_sources(
        &self,
        store: &Store,
        receiver: &Arc<NativeMediaOrigin>,
    ) -> Result<Sources> {
        self.require(store)?;
        let active = receiver.session_active().ok_or_else(Error::forbidden)?;
        if !self
            .origin
            .session_active()
            .is_some_and(|own| Arc::ptr_eq(own, active))
            || self.stream_revision() != active.revision()?
        {
            return Err(Error::forbidden());
        }
        // These are the candidates for the selector this connection already
        // has, which a codec change keeps as it is. Somebody who joined later
        // and was chosen must stay among them, or the change can't settle.
        let sources = store.selected_session_sources(receiver)?;
        self.require(store)?;
        Ok(sources)
    }
}

impl NativeReconciliationRead {
    pub fn session_owned(&self) -> bool {
        self.selector.is_some()
    }

    /// Select the same eligible publishers as a foreground command. The
    /// scene lookup is bounded by one Session rather than every live peer.
    pub fn session_sources(
        &self,
        store: &Store,
        receiver: &Arc<NativeMediaOrigin>,
    ) -> Result<Sources> {
        self.require(store)?;
        let selector = self.selector.as_ref().ok_or_else(Error::forbidden)?;
        let active = receiver.session_active().ok_or_else(Error::forbidden)?;
        {
            let control = active.control.lock().map_err(|_| Error::storage())?;
            if !selector.matches(active, control.selector.as_ref()) {
                return Err(Error::forbidden());
            }
        }
        let sources = store.selected_session_sources(receiver)?;
        self.require(store)?;
        Ok(sources)
    }
}

// A member joined later than an audience when their first public offer was
// made in a newer topology than the one the audience was taken in. The same
// topology is not later: those two offers address each other or neither may
// hear the other. A connection that never offered publicly joined nothing.
fn joined_later(joined: Option<u64>, audience_topology: u64) -> bool {
    joined.is_some_and(|joined| joined > audience_topology)
}

impl Active {
    // Whether this is somebody who joined after `earlier` took its audience.
    // The two may select each other's public media when the newcomer's own
    // audience has the earlier member. Joining counts from the newcomer's
    // first device, the audience from the earlier member's present one, so a
    // move neither ends this nor makes it. This is current media only: the
    // later appearance never inherits the earlier member's past offer,
    // catalog, control, or journal. A re-admission is not a new participant.
    fn joined_after(&self, earlier: &Active) -> bool {
        let later = &self.view.session;
        let prior = &earlier.view.session;
        if !joined_later(self.joined, prior.session.topology_revision)
            || later.session.id != prior.session.id
            || later.conversation_k != prior.conversation_k
            || later.session.conversation_id != prior.session.conversation_id
            || !self.audience.addressed_to(&later.actor)
            || !earlier.audience.addressed_to(&prior.actor)
        {
            return false;
        }
        earlier.control_audience().is_ok_and(|original| {
            original
                .recipients
                .binary_search(&later.actor.identity_id)
                .is_err()
                && !original
                    .epochs
                    .iter()
                    .any(|(id, _)| id == &later.actor.participant_id)
        })
    }
}

impl Store {
    fn selected_session_sources(&self, receiver: &Arc<NativeMediaOrigin>) -> Result<Sources> {
        let active = receiver.session_active().ok_or_else(Error::forbidden)?;
        // An old device can retain its lease during teardown after a leave.
        // Only a permanently withdrawn physical presence can be skipped here.
        // Keep strict roster checks for suspended roles and successor offers.
        let (origins, generation) = self.session_roster_where(
            receiver.conversation_id(),
            receiver.session_id(),
            |origin| {
                !matches!(&origin.attempt, NativeMediaAdmission::Session(prior)
                    if !prior.generation.current())
            },
        )?;
        if !origins.iter().any(|item| Arc::ptr_eq(item, receiver)) {
            return Err(Error::forbidden());
        }
        let mut reads = Vec::with_capacity(origins.len());
        for origin in origins {
            if Arc::ptr_eq(receiver, &origin) {
                continue;
            }
            let peer = origin.session_active().ok_or_else(Error::forbidden)?;
            // These are candidates only. The selector that picks among them
            // was checked when it was subscribed, and an unsubscription, a
            // codec change or a reconciliation keeps or narrows it, so none
            // of them can add a source. session_media_read and the seal below
            // require both current physical roles and both independent
            // credential ceilings.
            // Of two offers, only the later one can address somebody the other
            // doesn't know yet. Each kind of command needs the same answer, or
            // a codec change would drop a chosen guest and could not settle.
            let selects =
                active.audience.addressed_to(&peer.view.session.actor) || peer.joined_after(active);
            let addressed =
                peer.audience.addressed_to(&active.view.session.actor) || active.joined_after(peer);
            if !selects || !addressed {
                continue;
            }
            match self.session_media_read(receiver, Some(&origin), None) {
                Ok(read) => {
                    let source = read.source().ok_or_else(Error::forbidden)?;
                    if source.connection.state == "ready"
                        && source.presence_role != "observer"
                        && !source.publication_suspended
                        && read.permits_subscriptions()
                    {
                        let pair = self.seal_session_selection(receiver, Some(&origin), read)?;
                        reads.push((origin, pair));
                    }
                }
                Err(error) if error.code == "forbidden" => (),
                Err(error) => return Err(error),
            }
        }
        if !generation.current() || reads.iter().any(|(_, read)| !read.current()) {
            return Err(changed());
        }
        Ok(reads)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_first_public_offer_in_a_newer_topology_counts_as_joining_later() {
        assert!(joined_later(Some(8), 7));
        assert!(joined_later(Some(u64::MAX), 0));
        // The same topology, an older one, and no public offer at all.
        assert!(!joined_later(Some(7), 7));
        assert!(!joined_later(Some(3), 7));
        assert!(!joined_later(Some(0), 0));
        assert!(!joined_later(None, 0));
        assert!(!joined_later(None, u64::MAX));
    }

    #[test]
    fn initial_leg_membership_requires_the_same_active_appearance_in_both_audiences() {
        let original = MemberView {
            participant_id: "pid".into(),
            conversation_id: "room".into(),
            identity_id: "caller".into(),
            kind: connect_protocol::provisioning::IdentityKind::Human,
            role: "participant".into(),
            membership_epoch: 8,
            active: true,
            removal_reason: None,
        };
        assert!(appearance(&original, &original));
        for current in [
            MemberView {
                active: false,
                ..original.clone()
            },
            MemberView {
                identity_id: "other".into(),
                ..original.clone()
            },
            MemberView {
                conversation_id: "other".into(),
                ..original.clone()
            },
            MemberView {
                participant_id: "other".into(),
                ..original.clone()
            },
            MemberView {
                membership_epoch: 9,
                ..original.clone()
            },
        ] {
            assert!(!appearance(&original, &current));
            assert!(!appearance(&current, &original));
        }
    }
}
