//! Immutable public resource names and authority subjects. These name
//! the facts the caller must reauthorize. They are never a retained grant.
use crate::{check, Command, Error, OpKey, ReplacementTransport, Result};
use rusqlite::Row;

/// The normalized Session command, including wire assertions and reason.
/// Live acceptance and the guarded terminal write compare the same bytes.
pub fn session_end_digest(normalized: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::new()
        .chain_update(b"connect:session.end:v1\0")
        .chain_update(normalized)
        .finalize()
        .into()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationSource {
    pub conversation_id: String,
    pub session_id: String,
    pub connection_id: Option<String>,
    pub expected_revision: Option<u64>,
    pub authority: Option<OperationAuthority>,
}

/// The original command selects one interpretation of the normalized
/// authority columns. An offer must not borrow another participant's scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperationAuthority {
    Offer(OfferAuthority),
    End(OfferAuthority),
    SessionEnd(OfferAuthority),
    Update(OfferAuthority),
    Subscribe(OfferAuthority),
    Unsubscribe(OfferAuthority),
    Reconcile {
        actor: OfferAuthority,
        subscription: OpKey,
    },
    Advertise(OfferAuthority),
    Replacement(ReplacementAuthority),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfferAuthority {
    // The participant that signed connection.offer may be an invited guest.
    pub actor_participant_id: String,
    pub actor_epoch: u64,
    /// Issuer of this offer. The Session may have a different initiator.
    pub initiator_identity: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacementAuthority {
    /// A signed movement records the exact established private audience.
    /// Earlier and public movements never acquire this scope on replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_consultation: Option<String>,
    /// Missing only before destination capture, or on records before v9.
    pub transport: Option<ReplacementTransport>,
    pub actor_participant_id: String,
    pub actor_epoch: u64,
    pub initiator_identity: String,
    pub retained_identity: String,
    pub source_connection_id: String,
    pub retained_connection_id: String,
    pub candidate_connection_id: Option<String>,
    pub video: Option<std::sync::Arc<crate::VideoReservation>>,
}

impl ReplacementAuthority {
    pub fn membership(&self) -> (String, u64) {
        (self.actor_participant_id.clone(), self.actor_epoch)
    }

    fn validate(&self, source: Option<&str>) -> Result<()> {
        if self.actor_epoch == 0 || self.actor_epoch > i64::MAX as u64 {
            return Err(Error::Invalid("actor_epoch"));
        }
        check::id(&self.actor_participant_id, "actor_participant_id")?;
        check::id(&self.initiator_identity, "initiator_identity")?;
        check::id(&self.retained_identity, "retained_identity")?;
        check::id(&self.retained_connection_id, "retained_connection_id")?;
        check::optional_id(
            self.candidate_connection_id.as_deref(),
            "candidate_connection_id",
        )?;
        if self.transport == Some(ReplacementTransport::Telephone)
            && self.candidate_connection_id.is_some()
        {
            return Err(Error::Invalid("telephone cannot adopt a pending peer"));
        }
        if let Some(parent) = &self.private_consultation {
            check::id(parent, "private consultation")?;
            if self.transport != Some(ReplacementTransport::Native)
                || self.video.is_some()
                || self.candidate_connection_id.is_some()
            {
                return Err(Error::Invalid("private replacement scope"));
            }
        }
        if let Some(reservation) = &self.video {
            if self
                .transport
                .is_some_and(|t| t != ReplacementTransport::Webrtc)
            {
                return Err(Error::Invalid("video reservation requires WebRTC"));
            }
            reservation.validate()?;
        }
        if source != Some(self.source_connection_id.as_str())
            || self.source_connection_id == self.retained_connection_id
            || self.candidate_connection_id.as_ref().is_some_and(|id| {
                id == &self.source_connection_id || id == &self.retained_connection_id
            })
        {
            return Err(Error::Invalid("replacement connection scope"));
        }
        Ok(())
    }
}

impl OperationSource {
    pub fn replacement(&self) -> Option<&ReplacementAuthority> {
        match self.authority.as_ref()? {
            OperationAuthority::Replacement(a) => Some(a),
            _ => None,
        }
    }

    pub fn offer(&self) -> Option<&OfferAuthority> {
        match self.authority.as_ref()? {
            OperationAuthority::Offer(a) => Some(a),
            _ => None,
        }
    }

    pub fn end(&self) -> Option<&OfferAuthority> {
        self.control(Command::ConnectionEnd)
    }

    /// This subject names the participant who ended the Session. It never
    /// grants access to a Connection, even one with the same public name.
    pub fn session_end(&self) -> Option<&OfferAuthority> {
        match self.authority.as_ref()? {
            OperationAuthority::SessionEnd(a) => Some(a),
            _ => None,
        }
    }

    /// Admission identity for a journaled device command. The Session
    /// initiator and the participant making an offer may be different.
    pub fn device_issuer(&self) -> Option<&OfferAuthority> {
        match self.authority.as_ref()? {
            OperationAuthority::Offer(a)
            | OperationAuthority::End(a)
            | OperationAuthority::Update(a)
            | OperationAuthority::Subscribe(a)
            | OperationAuthority::Unsubscribe(a)
            | OperationAuthority::Advertise(a)
            | OperationAuthority::Reconcile { actor: a, .. } => Some(a),
            _ => None,
        }
    }

    pub(crate) fn device_subject(&self, command: Command) -> Option<&OfferAuthority> {
        match command {
            Command::ConnectionOffer => self.offer(),
            Command::SessionEnd => self.session_end(),
            _ => self.control(command),
        }
    }

    /// Encode this original key with the installation's ID codec. It is
    /// still meaningful after retention purges the selection operation.
    pub fn subscription(&self) -> Option<OpKey> {
        match self.authority.as_ref()? {
            OperationAuthority::Reconcile { subscription, .. } => Some(*subscription),
            _ => None,
        }
    }

    pub fn control(&self, command: Command) -> Option<&OfferAuthority> {
        match (command, self.authority.as_ref()?) {
            (Command::ConnectionEnd, OperationAuthority::End(a))
            | (Command::ConnectionUpdate, OperationAuthority::Update(a))
            | (Command::StreamSubscribe, OperationAuthority::Subscribe(a))
            | (Command::StreamReconcile, OperationAuthority::Reconcile { actor: a, .. })
            | (Command::CapabilityAdvertise, OperationAuthority::Advertise(a))
            | (Command::StreamUnsubscribe, OperationAuthority::Unsubscribe(a)) => Some(a),
            _ => None,
        }
    }

    pub(crate) fn subjects(&self) -> Option<(&str, u64, &str)> {
        Some(match self.authority.as_ref()? {
            OperationAuthority::Replacement(a) => (
                &a.actor_participant_id,
                a.actor_epoch,
                &a.initiator_identity,
            ),
            OperationAuthority::Offer(a)
            | OperationAuthority::End(a)
            | OperationAuthority::SessionEnd(a)
            | OperationAuthority::Update(a)
            | OperationAuthority::Subscribe(a)
            | OperationAuthority::Reconcile { actor: a, .. }
            | OperationAuthority::Advertise(a)
            | OperationAuthority::Unsubscribe(a) => (
                &a.actor_participant_id,
                a.actor_epoch,
                &a.initiator_identity,
            ),
        })
    }

    pub(crate) fn bound_bytes(&self, command: Command) -> Result<usize> {
        check::id(&self.conversation_id, "conversation_id")?;
        check::id(&self.session_id, "session_id")?;
        check::optional_id(self.connection_id.as_deref(), "connection_id")?;
        if let Some(revision) = self.expected_revision {
            check::to_i64(revision, "expected_revision")?;
        }
        let mut bytes = 16
            + self.conversation_id.len()
            + self.session_id.len()
            + self.connection_id.as_ref().map_or(0, String::len);
        if matches!(
            command,
            Command::ConnectionOffer
                | Command::SessionEnd
                | Command::ConnectionEnd
                | Command::ConnectionUpdate
                | Command::StreamSubscribe
                | Command::StreamReconcile
                | Command::CapabilityAdvertise
                | Command::StreamUnsubscribe
        ) {
            let a = self
                .device_subject(command)
                .ok_or(Error::Invalid("missing device authority"))?;
            if command == Command::SessionEnd {
                if self.connection_id.is_some()
                    || !matches!(self.expected_revision, Some(0..=9_007_199_254_740_991))
                {
                    return Err(Error::Invalid("Session end scope"));
                }
            } else if self.connection_id.is_none() {
                return Err(Error::Invalid("native connection authority scope"));
            }
            check::id(&a.actor_participant_id, "actor_participant_id")?;
            check::id(&a.initiator_identity, "initiator_identity")?;
            if a.actor_epoch == 0 || a.actor_epoch > i64::MAX as u64 {
                return Err(Error::Invalid("actor_epoch"));
            }
            bytes += 8 + a.actor_participant_id.len() + a.initiator_identity.len();
            if let Some(subscription) = self.subscription() {
                if subscription.get() <= 0
                    || !matches!(self.expected_revision, Some(1..=9_007_199_254_740_991))
                {
                    return Err(Error::Invalid("reconciliation selection scope"));
                }
                bytes += 8;
            }
        } else if self.authority.is_some() && self.replacement().is_none() {
            return Err(Error::Invalid("native authority on another command"));
        }
        if let Some(a) = self.replacement() {
            if command != Command::ConnectionReplace {
                return Err(Error::Invalid("replacement authority on another command"));
            }
            a.validate(self.connection_id.as_deref())?;
            bytes += 8
                + usize::from(a.transport.is_some())
                + a.actor_participant_id.len()
                + a.initiator_identity.len()
                + a.private_consultation.as_ref().map_or(0, String::len)
                + a.retained_identity.len()
                + a.retained_connection_id.len()
                + a.candidate_connection_id.as_ref().map_or(0, String::len);
        }
        Ok(bytes)
    }

    /// The source uses the original connection column. A partial scope
    /// must fail the read, never become an unrestricted None.
    pub(crate) fn from_row(r: &Row<'_>, command: Command) -> rusqlite::Result<Option<Self>> {
        let Some(conversation_id) = r.get::<_, Option<String>>(7)? else {
            if matches!(command, Command::StreamReconcile | Command::SessionEnd) {
                return Err(rusqlite::Error::InvalidQuery);
            }
            for col in [8, 9, 10, 12, 13, 14, 15, 16, 17, 18, 19] {
                if r.get_ref(col)?.data_type() != rusqlite::types::Type::Null {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            return Ok(None);
        };
        let connection_id = r.get::<_, Option<String>>(9)?;
        let authority = if let Some(actor_participant_id) = r.get::<_, Option<String>>(12)? {
            match command {
                Command::ConnectionOffer
                | Command::SessionEnd
                | Command::ConnectionEnd
                | Command::ConnectionUpdate
                | Command::StreamSubscribe
                | Command::StreamReconcile
                | Command::CapabilityAdvertise
                | Command::StreamUnsubscribe => {
                    for col in 15..=19 {
                        if col == 18 && command == Command::StreamReconcile {
                            continue;
                        }
                        if r.get_ref(col)?.data_type() != rusqlite::types::Type::Null {
                            return Err(rusqlite::Error::InvalidQuery);
                        }
                    }
                    let scope = OfferAuthority {
                        actor_participant_id,
                        actor_epoch: r.get(13)?,
                        initiator_identity: r.get(14)?,
                    };
                    Some(match command {
                        Command::ConnectionOffer => OperationAuthority::Offer(scope),
                        Command::ConnectionEnd => OperationAuthority::End(scope),
                        Command::SessionEnd => OperationAuthority::SessionEnd(scope),
                        Command::ConnectionUpdate => OperationAuthority::Update(scope),
                        Command::StreamSubscribe => OperationAuthority::Subscribe(scope),
                        Command::StreamReconcile => OperationAuthority::Reconcile {
                            actor: scope,
                            subscription: OpKey(r.get(18)?),
                        },
                        Command::CapabilityAdvertise => OperationAuthority::Advertise(scope),
                        Command::StreamUnsubscribe => OperationAuthority::Unsubscribe(scope),
                        _ => return Err(rusqlite::Error::InvalidQuery),
                    })
                }
                Command::ConnectionReplace => {
                    Some(OperationAuthority::Replacement(ReplacementAuthority {
                        actor_participant_id,
                        actor_epoch: r.get(13)?,
                        initiator_identity: r.get(14)?,
                        retained_identity: r.get(15)?,
                        source_connection_id: connection_id
                            .clone()
                            .ok_or(rusqlite::Error::InvalidQuery)?,
                        retained_connection_id: r.get(16)?,
                        candidate_connection_id: r.get(17)?,
                        video: crate::VideoReservation::read(r, 18)?,
                        private_consultation: None,
                        transport: r.get(19)?,
                    }))
                }
                _ => return Err(rusqlite::Error::InvalidQuery),
            }
        } else {
            for col in 13..=19 {
                if r.get_ref(col)?.data_type() != rusqlite::types::Type::Null {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            None
        };
        let source = Self {
            conversation_id,
            session_id: r.get(8)?,
            connection_id,
            expected_revision: r.get(10)?,
            authority,
        };
        source
            .bound_bytes(command)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok(Some(source))
    }
}
