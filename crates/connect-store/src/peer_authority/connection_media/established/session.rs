//! Public Session offers carry their immutable device, membership and
//! credential dependencies with them. They never have SQL lifetime rows.
use super::*;

impl Store {
    /// Only selected RTP preparation gets a reusable installation proof.
    /// Ordinary Session media reads remain temporary. Recheck both origins
    /// against the held interval before binding the publisher and receiver.
    pub(in crate::peer_authority::connection_media) fn seal_session_selection(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        mut read: NativeMediaRead,
    ) -> Result<NativeMediaRead> {
        read.established = Some(Seal::session(self, target, source, &read)?);
        Ok(read)
    }
}

impl Seal {
    pub(super) fn session_current(&self) -> bool {
        self.captured.target.session.current()
            && self
                .captured
                .source
                .as_ref()
                .is_none_or(|source| source.session.current())
    }

    pub(super) fn session_terminal(&self) -> bool {
        self.captured.target.session.terminal()
            || self
                .captured
                .source
                .as_ref()
                .is_some_and(|source| source.session.terminal())
    }

    pub(super) fn session_pair(
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
    ) -> bool {
        target.session_active().is_some()
            && source.is_none_or(|source| source.session_active().is_some())
    }

    pub(super) fn ordinary(
        store: &Store,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
    ) -> Result<Arc<Self>> {
        if Self::session_pair(target, source) {
            Self::session(store, target, source, read)
        } else {
            let c = store.try_connection()?;
            Self::checked(store, &c, target, source, read)
        }
    }

    pub(super) fn session(
        store: &Store,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
    ) -> Result<Arc<Self>> {
        let facts = Capture::session(target, source, &read.owner)?;
        Self::from_facts(store, target, source, read, None, facts)
    }
}

impl Capture {
    pub(super) fn session(
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        let mut keys = BTreeSet::new();
        let mut resolve = |origin: &NativeMediaOrigin| {
            check_original_runtime(origin, owner)?;
            if !origin.credential_matches()
                || (origin.rtp_credential_projection.is_some()
                    && !matches!(&origin.attempt, NativeMediaAdmission::Session(_)))
            {
                return Err(Error::forbidden());
            }
            let active = origin.session_active().ok_or_else(Error::forbidden)?;
            let (view, scopes, expires) = active.facts()?;
            anchor_keys(origin, &view, &mut keys);
            keys.extend(active.keys().cloned());
            attach_recipient_key(origin, active.actor(), &mut keys);
            Ok((view, scopes, expires))
        };
        let (view, mut scopes, mut expires_at) = resolve(target)?;
        let actor = target
            .session_active()
            .ok_or_else(Error::forbidden)?
            .actor();
        let may_subscribe = actor.permits("stream.subscribe");
        let origin = source;
        let source = if let Some(source) = source {
            if !may_subscribe
                || target.session_id() != source.session_id()
                || target.conversation_id() != source.conversation_id()
            {
                return Err(Error::forbidden());
            }
            let (publishing, more, end) = resolve(source)?;
            let sender = source
                .session_active()
                .ok_or_else(Error::forbidden)?
                .actor();
            require_pair_recipient_ceilings(actor, sender, &view, &publishing)?;
            require_private_scope(owner, target, source)?;
            scopes.extend(more);
            expires_at = expires_at.min(end);
            Some(publishing)
        } else {
            None
        };
        if let Some((_, source)) = source.as_ref().zip(origin) {
            attach_private_keys(target, source, &mut keys);
        }
        Ok(CheckedFacts {
            captured: Self {
                target: Rights::capture(&view)?,
                source: source.as_ref().map(Rights::capture).transpose()?,
                may_subscribe,
                expires_at,
            },
            target: view,
            source,
            keys,
            scopes: AuthorityScope::merged(&scopes)?,
            may_subscribe,
        })
    }
}
