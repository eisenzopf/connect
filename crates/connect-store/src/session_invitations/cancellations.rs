//! Immutable cancellation observations for the exact pending target, with fresh
//! current recipient reads only during actual notification IO.
use super::*;
#[derive(Clone, PartialEq, Eq)]
pub struct SessionInvitationCancellation {
    pub conversation_id: String,
    pub session_id: String,
    pub by_participant_id: String,
    pub by_membership_epoch: u64,
    pub reason_code: u64,
    pub reason: String,
    pub cancelled_at: i64,
}
impl std::fmt::Debug for SessionInvitationCancellation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionInvitationCancellation(redacted)")
    }
}
/// Held from before dispatch through the final physical-current check.
/// A later refresh cannot re-arm an exchange that lost its owner.
#[derive(Clone)]
pub struct SessionInvitationWatch {
    signal: Arc<crate::runtime_membership::InvitationSignal>,
    owner: Arc<InstallationOwnership>,
}
impl SessionInvitationWatch {
    pub fn current(&self) -> bool {
        self.owner.current() && self.signal.generation.current()
    }
    pub fn invalidated(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let generation = self.signal.generation.clone();
        async move { generation.invalidated().await }
    }
    /// Only the successful writer that withdrew this exact target can
    /// supply its receipt. Delivery still requires current route authority.
    pub fn committed(&self) -> Option<&SessionInvitationResolution> {
        if !self.owner.current() || self.signal.generation.current() {
            return None;
        }
        self.signal.terminal.get().map(Arc::as_ref)
    }
}
impl SessionInvitationSource {
    /// A decision can commit after caller registration but before a route
    /// starts its request. It belongs to the same held generation.
    pub fn committed(&self) -> Option<&SessionInvitationResolution> {
        let signal = self.registered.as_ref()?;
        if !self.owner.current() || signal.generation.current() {
            return None;
        }
        signal.terminal.get().map(Arc::as_ref)
    }
    /// Register before sending. None means the target is no longer pending
    /// or its owner is unavailable. If a request was already sent, only
    /// the original journal may confirm cancellation and supply its reason.
    pub fn watch(&self, session_id: &str) -> Option<SessionInvitationWatch> {
        if !self.owner.current() {
            return None;
        }
        let signal = self
            .owner
            .memberships
            .invitation_generation(session_id, self)?;
        if self
            .registered
            .as_ref()
            .is_some_and(|old| !Arc::ptr_eq(old, &signal))
        {
            return None;
        }
        Some(SessionInvitationWatch {
            signal,
            owner: self.owner.clone(),
        })
    }
}

pub(crate) fn freeze(
    c: &Connection,
    r: &Request,
    by: &MemberView,
    limit: usize,
) -> Result<Option<Box<publication::Publication>>> {
    let connect_protocol::session_control::Action::Cancel {
        reason_code,
        reason,
    } = &r.action
    else {
        return Err(Error::storage());
    };
    let cancelled_at = crate::now();
    let mut statement = c.prepare(
        "INSERT INTO session_invitation_cancellations(source_id,participant_id,membership_epoch,
         by_participant_id,by_membership_epoch,reason_code,reason,cancelled_at)
         SELECT source_id,participant_id,membership_epoch,?2,?3,?4,?5,?6
         FROM pending_session_invitations WHERE session_id=?1
         RETURNING source_id,participant_id,membership_epoch",
    ).map_err(|_| Error::storage())?;
    let mut rows = statement
        .query(params![
            r.session_id,
            by.participant_id,
            by.membership_epoch,
            reason_code,
            reason,
            cancelled_at
        ])
        .map_err(|_| Error::storage())?;
    let mut targets = Some(std::collections::HashMap::new());
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        if let Some(current) = &mut targets {
            let source = row.get(0).map_err(|_| Error::storage())?;
            let participant = row.get(1).map_err(|_| Error::storage())?;
            let epoch = row.get(2).map_err(|_| Error::storage())?;
            if current.len() == limit || current.insert(participant, (source, epoch)).is_some() {
                // Historical appearances outside the live bound must use
                // their exact durable receipt. Never publish a partial set.
                targets = None;
            }
        }
    }
    Ok(targets.map(|targets| {
        publication::Publication::cancelled(
            SessionInvitationCancellation {
                conversation_id: r.conversation_id.clone(),
                session_id: r.session_id.clone(),
                by_participant_id: by.participant_id.clone(),
                by_membership_epoch: by.membership_epoch,
                reason_code: *reason_code,
                reason: reason.clone(),
                cancelled_at,
            },
            targets,
        )
    }))
}
fn load(
    c: &Connection,
    source: &SessionInvitationSource,
) -> Result<Option<SessionInvitationCancellation>> {
    crate::authority_facts::row(c, "SELECT s.conversation_id,s.session_id,c.by_participant_id,c.by_membership_epoch,c.reason_code,c.reason,c.cancelled_at FROM session_invitation_cancellations c JOIN session_invitation_sources s ON s.id=c.source_id WHERE c.source_id=?1 AND c.participant_id=?2 AND c.membership_epoch=?3", params![source.source,source.participant,source.epoch], |r|Ok(SessionInvitationCancellation{conversation_id:r.get(0)?,session_id:r.get(1)?,by_participant_id:r.get(2)?,by_membership_epoch:r.get(3)?,reason_code:r.get(4)?,reason:r.get(5)?,cancelled_at:r.get(6)?}))
}
/// Immutable result of one exact, fenced notification admission. It dies
/// with that request's peer guard. Physical delivery checks the route anew.
pub(crate) struct Delivery {
    source: SessionInvitationSource,
    receipt: SessionInvitationCancellation,
}

pub(crate) fn admission(
    c: &Connection,
    command: &crate::PeerCommand,
) -> Result<Option<Box<Delivery>>> {
    let crate::PeerCommand::SessionInvitationCancellationRead(source) = command else {
        return Ok(None);
    };
    let receipt = load(c, source)?.ok_or_else(Error::forbidden)?;
    Ok(Some(Box::new(Delivery {
        source: source.clone(),
        receipt,
    })))
}

/// Plan the recipient fences without reading protected cancellation data.
/// Only the final check in the same committed view can issue a delivery.
pub(crate) fn scopes(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    source: &SessionInvitationSource,
) -> Result<Vec<AuthorityScope>> {
    if !source.owner.current() || source.runtime != store.runtime_epoch {
        return Err(Error::forbidden());
    }
    // Both original and current access, inviter/target epochs, and the
    // recipient ceiling still apply to resolved invitation metadata.
    metadata_state(c, actor, source, true).map(|(_, scopes)| scopes)
}
impl Store {
    /// Protected runtime metadata only; no recipient authorization is retained.
    pub fn session_invitation_cancellation_template(
        &self,
        source: &SessionInvitationSource,
    ) -> Result<Option<SessionInvitationCancellation>> {
        self.require_runtime_owner()?;
        if !source.owner.current() || source.runtime != self.runtime_epoch {
            return Err(Error::forbidden());
        }
        load(&*self.connection()?, source)
    }
    pub fn session_invitation_cancellation_with_peer(
        &self,
        source: &SessionInvitationSource,
        credential: &str,
        peer: &crate::PeerAuthorityGuard,
    ) -> Result<SessionInvitationCancellation> {
        if !matches!(&peer.request.command,crate::PeerCommand::SessionInvitationCancellationRead(exact) if exact==source)
        {
            return Err(Error::forbidden());
        }
        let delivery = peer
            .invitation_cancellation
            .as_deref()
            .filter(|delivery| &delivery.source == source)
            .ok_or_else(Error::forbidden)?;
        let c = self.connection()?;
        self.require_peer_source(&c, peer, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let needed = scopes(self, &c, &actor, source)?;
        if !self.authority_covers(Self::peer_scopes(peer), &needed) || !peer.current() {
            return Err(Error::forbidden());
        }
        Ok(delivery.receipt.clone())
    }
}
