//! Resolve the signed receiver and its current Session peers without
//! consulting connection rows or enumerating other Rooms.
use super::*;
use connect_protocol::native_streams::Command;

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
    Error::new(
        "authority-busy",
        "Session selection changed during admission",
    )
}

type Sources = Vec<(Arc<NativeMediaOrigin>, NativeMediaRead)>;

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

impl Store {
    fn selected_session_sources(&self, receiver: &Arc<NativeMediaOrigin>) -> Result<Sources> {
        let active = receiver.session_active().ok_or_else(Error::forbidden)?;
        let (origins, generation) =
            self.session_roster(receiver.conversation_id(), receiver.session_id())?;
        if !origins.iter().any(|item| Arc::ptr_eq(item, receiver)) {
            return Err(Error::forbidden());
        }
        let mut reads = Vec::with_capacity(origins.len());
        for origin in origins {
            if Arc::ptr_eq(receiver, &origin) {
                continue;
            }
            let peer = origin.session_active().ok_or_else(Error::forbidden)?;
            if !active.audience.addressed_to(&peer.view.session.actor)
                || !peer.audience.addressed_to(&active.view.session.actor)
            {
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
