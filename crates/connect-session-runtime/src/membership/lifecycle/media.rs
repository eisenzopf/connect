//! Device attachment and route admission under current membership.
use super::*;

impl SessionMembership {
    /// Admit a device attachment for the actor and record it here. Session's
    /// gate admits only a permitted participant and opens the send gate only
    /// for a role that may send. No durable write: attachments are live state.
    pub fn attach(
        &mut self,
        session: &mut Session,
        actor: &Actor,
        connection: ConnectionId,
    ) -> Result<Vec<Effect>, Refusal> {
        if self.phase == Phase::Reserved {
            return Err(Refusal::Forbidden);
        }
        self.require_routes(session)?;
        if matches!(self.phase, Phase::Ended(_)) || !self.admits_new_device(session) {
            return Err(Refusal::Ended);
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        if !self.permits(&participant, Permission::Receive) {
            return Err(Refusal::Forbidden);
        }
        session
            .attach(connection.clone(), participant.clone())
            .map_err(|e| match e {
                MoveError::NotPermitted => Refusal::Forbidden,
                _ => Refusal::InvalidRequest,
            })?;
        self.connections
            .insert(connection.clone(), participant.clone());
        let p = self.presence.get_mut(&participant).expect("present");
        p.connections.insert(connection);
        Ok(Vec::new())
    }

    /// Install a subscription. Session's gate checks both ends against the
    /// permits this owner published.
    pub fn subscribe(&mut self, session: &mut Session, edge: Edge) -> Result<bool, Refusal> {
        self.require_routes(session)?;
        if matches!(self.phase, Phase::Ended(_)) {
            return Err(Refusal::Ended);
        }
        session.subscribe(edge).map_err(|e| match e {
            MoveError::Busy => Refusal::WrongState,
            MoveError::NotPermitted => Refusal::Forbidden,
            _ => Refusal::UnknownConnection,
        })
    }

    /// The connection ended. Its routes stop in this turn.
    pub fn detach(
        &mut self,
        session: &mut Session,
        connection: &ConnectionId,
    ) -> Result<Vec<Effect>, Refusal> {
        self.require_routes(session)?;
        let had_public = session.public_participants() != 0;
        let effects = session.detach(connection);
        self.device_lost(session, connection, had_public);
        Ok(effects)
    }

    pub(super) fn device_lost(
        &mut self,
        session: &Session,
        connection: &ConnectionId,
        had_public: bool,
    ) {
        if let Some(p) = self.connections.remove(connection) {
            if let Some(presence) = self.presence.get_mut(&p) {
                presence.connections.remove(connection);
            }
        }
        if had_public && session.public_participants() == 0 {
            self.lost_last(session, true);
        }
    }
}
