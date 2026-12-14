//! One layout for the single Session read and the ordered startup load.
//! A directory load decodes these columns only once per Session.
use connect_protocol::{session_control::SessionView, Error, Result};
use rusqlite::{params, Connection};
use std::sync::LazyLock;
#[derive(Clone)]
pub(crate) struct SessionProjection {
    pub session: SessionView,
    pub initiator_identity: String,
    pub conversation_k: i64,
    pub conversation_revision: u64,
    closed: bool,
}
impl SessionProjection {
    pub(crate) fn is_open(&self) -> bool {
        !self.closed
    }
    pub(crate) fn open(self) -> Result<Self> {
        if self.closed {
            Err(Error::forbidden())
        } else {
            Ok(self)
        }
    }
}

pub(crate) const COLUMNS:&str="s.id,s.conversation_id,s.state,s.media,sc.intent,
                EXISTS(SELECT 1 FROM main_sessions m WHERE m.conversation_id=s.conversation_id AND m.session_id=s.id),
                s.state_revision,s.topology_revision,s.created_at,s.updated_at,s.ended_reason,
                sc.capabilities_json,sc.codec_preferences_json,s.initiator_id,
                room.conversation_k,room.revision,room.closed";

pub(crate) fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionProjection> {
    let media: String = row.get(3)?;
    let decode = |_: serde_json::Error| rusqlite::Error::InvalidQuery;
    Ok(SessionProjection {
        session: SessionView {
            id: row.get(0)?,
            conversation_id: row.get(1)?,
            state: row.get(2)?,
            media: serde_json::from_str(&media).map_err(decode)?,
            intent: row.get(4)?,
            is_main: row.get(5)?,
            revision: row.get(6)?,
            topology_revision: row.get(7)?,
            created_at: row.get(8)?,
            updated_at: row.get(9)?,
            ended_reason: row.get(10)?,
            capabilities_offer: row
                .get::<_, Option<String>>(11)?
                .map(|raw| serde_json::from_str(&raw).map_err(decode))
                .transpose()?,
            codec_preferences: row
                .get::<_, Option<String>>(12)?
                .map(|raw| serde_json::from_str(&raw).map_err(decode))
                .transpose()?
                .unwrap_or_default(),
        },
        initiator_identity: row.get(13)?,
        conversation_k: row.get(14)?,
        conversation_revision: row.get(15)?,
        closed: row.get(16)?,
    })
}

pub(crate) fn projection(c: &Connection, cid: &str, sid: &str) -> Result<SessionProjection> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT {COLUMNS}
         FROM sessions s JOIN conversations room ON room.id=s.conversation_id
         LEFT JOIN session_control sc ON sc.session_id=s.id AND sc.conversation_id=s.conversation_id
         WHERE s.id=?1 AND s.conversation_id=?2"
        )
    });
    crate::authority_facts::row(c, &QUERY, params![sid, cid], decode)?.ok_or_else(Error::forbidden)
}
