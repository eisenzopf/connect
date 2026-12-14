//! Read the original audience directly. A history share carries no authority
//! to continue an existing operation, and membership alone grants no media.
use super::*;
use connect_protocol::Limits;
use rusqlite::{Connection, Row};

const ACTIVE:&str="
SELECT s.id,s.conversation_id,v.tenant_id,s.initiator_id,source.id,
       a.participant_id,i.id,a.membership_epoch,
       (p.active=1 AND i.revoked=0 AND p.membership_epoch=a.membership_epoch AND i.tenant_id=v.tenant_id),
       CASE WHEN sp.state='present' THEN sp.role END
FROM sessions s
JOIN conversations v ON v.id=s.conversation_id
JOIN identities initiator ON initiator.id=s.initiator_id AND initiator.tenant_id=v.tenant_id
LEFT JOIN audience_resources r ON r.kind='session' AND r.id=s.id AND r.conversation_id=v.id
LEFT JOIN identities source ON source.id=r.owner_id AND source.tenant_id=v.tenant_id
LEFT JOIN resource_audiences a ON a.kind='session' AND a.id=s.id AND a.conversation_id=v.id
LEFT JOIN participants p ON p.participant_id=a.participant_id AND p.conversation_id=v.id AND p.tenant_id=v.tenant_id
LEFT JOIN identities i ON i.id=p.identity_id AND i.tenant_id=v.tenant_id
LEFT JOIN session_participants sp ON sp.session_id=s.id AND sp.participant_id=p.participant_id
     AND sp.membership_epoch=a.membership_epoch AND sp.conversation_id=v.id AND sp.tenant_id=v.tenant_id
WHERE s.state NOT IN ('ended','rejected','cancelled','failed')";

pub(super) fn capacity() -> Error {
    Error::new(
        "capacity-exceeded",
        "Runtime Session membership bound exceeded",
    )
}

fn header(row: &Row<'_>) -> rusqlite::Result<Session> {
    Ok(Session {
        id: row.get::<_, String>(0)?.into(),
        conversation: row.get(1)?,
        tenant: row.get(2)?,
        initiator: row.get(3)?,
        source: row.get(4)?,
        original: HashMap::new(),
        identities: HashSet::new(),
        generation: Generation(Arc::new(AtomicBool::new(true))),
    })
}

fn member(session: &mut Session, row: &Row<'_>) -> rusqlite::Result<()> {
    let Some(id) = row.get::<_, Option<String>>(5)? else {
        return Ok(());
    };
    let Some(identity) = row.get::<_, Option<String>>(6)? else {
        return Ok(());
    };
    let member = Member {
        identity: identity.clone(),
        epoch: row.get(7)?,
        active: row.get::<_, Option<bool>>(8)?.unwrap_or(false),
        present_role: row.get(9)?,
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

pub(super) fn all(c: &Connection, limits: &Limits) -> Result<Directory> {
    let mut result = Directory::default();
    let mut statement = c
        .prepare(&format!("{ACTIVE} ORDER BY s.id"))
        .map_err(storage)?;
    let mut rows = statement.query([]).map_err(storage)?;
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

pub(super) fn one(c: &Connection, id: &str, limits: &Limits) -> Result<Option<Session>> {
    let mut query = c
        .prepare_cached(&format!("{ACTIVE} AND s.id=?1"))
        .map_err(storage)?;
    let mut rows = query.query([id]).map_err(storage)?;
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
