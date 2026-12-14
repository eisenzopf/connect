//! Read the original audience directly. A history share carries no authority
//! to continue an existing operation, and membership alone grants no media.
use super::*;
use connect_protocol::Limits;
use rusqlite::{Connection, Row};

use crate::session_control::projected;
use std::sync::LazyLock;

fn active(tail: &str) -> String {
    let cols = projected::COLUMNS;
    format!("SELECT {cols},room.tenant_id,source.id,
       a.participant_id,i.id,a.membership_epoch,
       (p.active=1 AND i.revoked=0 AND p.membership_epoch=a.membership_epoch AND i.tenant_id=room.tenant_id),
       CASE WHEN sp.state='present' THEN sp.role END,p.kind,p.role,cap.capabilities_json,b.deadline_millis,
       (SELECT COUNT(*) FROM connections n
          WHERE n.session_id=s.id AND n.observed_runtime_id=?1
            AND n.state IN ('ready','active','held')
            AND n.participant_id=a.participant_id AND n.membership_epoch=a.membership_epoch),
       target.source_id,sp.state,
       target.invitation_k,issue.owner_id,issue.from_participant_id,issue.from_epoch
FROM sessions s
LEFT JOIN session_reconnect_boundaries b ON b.session_id=s.id
JOIN conversations room ON room.id=s.conversation_id
LEFT JOIN session_control sc ON sc.session_id=s.id AND sc.conversation_id=s.conversation_id
JOIN identities initiator ON initiator.id=s.initiator_id AND initiator.tenant_id=room.tenant_id
LEFT JOIN audience_resources r ON r.kind='session' AND r.id=s.id AND r.conversation_id=room.id
LEFT JOIN identities source ON source.id=r.owner_id AND source.tenant_id=room.tenant_id
LEFT JOIN resource_audiences a ON a.kind='session' AND a.id=s.id AND a.conversation_id=room.id
LEFT JOIN participants p ON p.participant_id=a.participant_id AND p.conversation_id=room.id AND p.tenant_id=room.tenant_id
LEFT JOIN identities i ON i.id=p.identity_id AND i.tenant_id=room.tenant_id
LEFT JOIN session_participants sp ON sp.session_id=s.id AND sp.participant_id=p.participant_id
     AND sp.membership_epoch=a.membership_epoch AND sp.conversation_id=room.id AND sp.tenant_id=room.tenant_id
LEFT JOIN session_invitation_targets target ON target.invitation_k=(
    SELECT t.invitation_k FROM session_invitation_targets t
    WHERE sp.state='invited' AND t.session_id=sp.session_id AND t.participant_id=sp.participant_id
      AND t.membership_epoch=sp.membership_epoch
    ORDER BY t.invitation_k DESC LIMIT 1)
LEFT JOIN session_invitation_sources issue ON issue.id=target.source_id
    AND issue.session_id=s.id AND issue.conversation_id=room.id AND issue.tenant_id=room.tenant_id
    AND target.identity_id=i.id
LEFT JOIN session_presence_capabilities cap ON cap.session_id=sp.session_id
     AND cap.participant_id=sp.participant_id AND cap.membership_epoch=sp.membership_epoch
WHERE s.state NOT IN ('ended','rejected','cancelled','failed') {tail}")
}

pub(super) fn capacity() -> Error {
    Error::new(
        "capacity-exceeded",
        "Runtime Session membership bound exceeded",
    )
}

fn header(row: &Row<'_>) -> rusqlite::Result<Session> {
    Ok(Session {
        id: row.get::<_, String>(0)?.into(),
        view: Arc::new(projected::decode(row)?),
        tenant: row.get(17)?,
        source: row.get(18)?,
        reconnect_deadline: row.get(27)?,
        original: HashMap::new(),
        identities: HashSet::new(),
        generation: Generation::default(),
        controls: OnceLock::new(),
        enrollment: OnceLock::new(),
    })
}

fn member(session: &mut Session, row: &Row<'_>) -> rusqlite::Result<()> {
    let Some(id) = row.get::<_, Option<String>>(19)? else {
        return Ok(());
    };
    let Some(identity) = row.get::<_, Option<String>>(20)? else {
        return Ok(());
    };
    let state = row
        .get_ref(30)?
        .as_str_or_null()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    let member = Member {
        presence: OnceLock::new(),
        assistant: OnceLock::new(),
        left: state == Some("left"),
        pending: match row.get::<_, Option<String>>(29)? {
            Some(id) => Some(invitations::Pending::new(
                id,
                row.get(31)?,
                row.get(32)?,
                row.get(33)?,
                row.get(34)?,
            )),
            None => None,
        },
        identity: identity.clone(),
        epoch: row.get(21)?,
        enrolled: row.get(28)?,
        active: row.get::<_, Option<bool>>(22)?.unwrap_or(false),
        present_role: row.get(23)?,
        affected_by_end: state.is_some_and(|s| !matches!(s, "left" | "removed")),
        kind: serde_json::from_value(serde_json::Value::String(row.get(24)?))
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
        role: row.get(25)?,
        accepted: row
            .get::<_, Option<String>>(26)?
            .map(|raw| {
                serde_json::from_str(&raw)
                    .map(Arc::new)
                    .map_err(|_| rusqlite::Error::InvalidQuery)
            })
            .transpose()?,
    };
    // A historical recipient's identity is retained for scope checks. Only
    // an active grant matching the exact original epoch authorizes its owner.
    session.identities.insert(identity);
    if member.active || !session.original.contains_key(&id) {
        session.original.insert(id, member);
    }
    Ok(())
}

fn storage(_: rusqlite::Error) -> Error {
    Error::storage()
}

pub(super) fn all(c: &Connection, limits: &Limits, runtime: &str) -> Result<Directory> {
    static ALL: LazyLock<String> = LazyLock::new(|| active("ORDER BY s.id"));
    let mut result = Directory::default();
    let mut statement = c.prepare(&ALL).map_err(storage)?;
    let mut rows = statement.query([runtime]).map_err(storage)?;
    let mut current: Option<Session> = None;
    while let Some(row) = rows.next().map_err(storage)? {
        let id = row
            .get_ref(0)
            .map_err(storage)?
            .as_str()
            .map_err(|_| Error::storage())?;
        if current.as_ref().is_none_or(|s| s.id.as_ref() != id) {
            if let Some(session) = current.take() {
                result.install(session, limits)?;
            }
            if result.sessions.len() as u64 >= limits.sessions {
                return Err(capacity());
            }
            current = Some(header(row).map_err(storage)?);
        }
        let session = current.as_mut().ok_or_else(Error::storage)?;
        member(session, row).map_err(storage)?;
        if session.original.len() > limits.participants {
            return Err(capacity());
        }
    }
    if let Some(session) = current {
        result.install(session, limits)?;
    }
    Ok(result)
}

pub(super) fn one(
    c: &Connection,
    id: &str,
    limits: &Limits,
    runtime: &str,
) -> Result<Option<Session>> {
    static ONE: LazyLock<String> = LazyLock::new(|| active("AND s.id=?2"));
    let mut query = c.prepare_cached(&ONE).map_err(storage)?;
    let mut rows = query.query([runtime, id]).map_err(storage)?;
    let Some(row) = rows.next().map_err(storage)? else {
        return Ok(None);
    };
    let mut session = header(row).map_err(storage)?;
    member(&mut session, row).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        member(&mut session, row).map_err(storage)?;
        if session.original.len() > limits.participants {
            return Err(capacity());
        }
    }
    Ok(Some(session))
}
