//! Immutable public resource names and authority subjects. These name
//! the facts the caller must reauthorize. They are never a retained grant.
use crate::{check, Command, Error, Result};
use rusqlite::Row;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationSource {
    pub conversation_id: String,
    pub session_id: String,
    pub connection_id: Option<String>,
    pub expected_revision: Option<u64>,
    pub authority: Option<ReplacementAuthority>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplacementAuthority {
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
        if let Some(reservation) = &self.video {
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
    pub(crate) fn bound_bytes(&self) -> Result<usize> {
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
        if let Some(a) = &self.authority {
            a.validate(self.connection_id.as_deref())?;
            bytes += 8
                + a.actor_participant_id.len()
                + a.initiator_identity.len()
                + a.retained_identity.len()
                + a.retained_connection_id.len()
                + a.candidate_connection_id.as_ref().map_or(0, String::len);
        }
        Ok(bytes)
    }

    /// The source uses the original connection column. A partial scope
    /// must fail the read, never become an unrestricted None.
    pub(crate) fn from_row(r: &Row<'_>, command: Command) -> rusqlite::Result<Option<Self>> {
        let Some(conversation_id) = r.get::<_, Option<String>>(9)? else {
            for col in [10, 11, 12, 14, 15, 16, 17, 18, 19, 20] {
                if r.get_ref(col)?.data_type() != rusqlite::types::Type::Null {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            return Ok(None);
        };
        let connection_id = r.get::<_, Option<String>>(11)?;
        let authority = if let Some(actor_participant_id) = r.get::<_, Option<String>>(14)? {
            if command != Command::ConnectionReplace {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Some(ReplacementAuthority {
                actor_participant_id,
                actor_epoch: r.get(15)?,
                initiator_identity: r.get(16)?,
                retained_identity: r.get(17)?,
                source_connection_id: connection_id.clone().ok_or(rusqlite::Error::InvalidQuery)?,
                retained_connection_id: r.get(18)?,
                candidate_connection_id: r.get(19)?,
                video: crate::VideoReservation::read(r, 20)?,
            })
        } else {
            for col in 15..=20 {
                if r.get_ref(col)?.data_type() != rusqlite::types::Type::Null {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            None
        };
        let source = Self {
            conversation_id,
            session_id: r.get(10)?,
            connection_id,
            expected_revision: r.get(12)?,
            authority,
        };
        source
            .bound_bytes()
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok(Some(source))
    }
}
