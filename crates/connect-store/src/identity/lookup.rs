//! Each lookup reads current authority by its unique index. An open row
//! pins the same SQLite snapshot for any delegated issuer check.
use super::*;
use rusqlite::{Connection, Row};

pub(crate) fn actor(row: &Row<'_>, at: i64) -> Result<Actor> {
    let decode = || -> rusqlite::Result<Actor> {
        let scope = |column: usize| {
            serde_json::from_str(&row.get::<_, String>(column)?)
                .map_err(|_| rusqlite::Error::InvalidQuery)
        };
        Ok(Actor {
            credential_id: row.get(0)?,
            identity_id: row.get(1)?,
            scope: Scope {
                operations: scope(2)?,
                recipients: scope(3)?,
            },
            expires_at: row.get(4)?,
        })
    };
    let actor = decode().map_err(|_| Error::storage())?;
    if actor.expires_at <= at {
        return Err(Error::unauthorized());
    }
    Ok(actor)
}

macro_rules! query {
    ($column:literal) => {
        concat!(
            "SELECT c.id,c.identity_id,c.operations,c.recipients,c.expires_at,
                    EXISTS(SELECT 1 FROM user_delegations d WHERE d.credential_id=c.id)
                FROM credentials c JOIN identities i ON i.id=c.identity_id
                WHERE c.revoked=0 AND i.revoked=0 AND c.",
            $column,
            "=?1"
        )
    };
}

fn current(
    c: &Connection,
    sql: &str,
    key: &str,
    at: i64,
    validate_delegation: bool,
) -> Result<Actor> {
    let mut statement = c.prepare_cached(sql).map_err(|_| Error::storage())?;
    let mut rows = statement.query([key]).map_err(|_| Error::storage())?;
    let row = rows
        .next()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::unauthorized)?;
    let actor = actor(row, at)?;
    if validate_delegation && row.get::<_, bool>(5).map_err(|_| Error::storage())? {
        crate::user_delegation::revalidate(c, &actor, at)?.ok_or_else(Error::unauthorized)?;
    }
    Ok(actor)
}
pub(super) fn for_id(c: &Connection, id: &str, at: i64) -> Result<Actor> {
    current(c, query!("id"), id, at, true)
}
pub(super) fn for_verifier(c: &Connection, digest: &str, at: i64) -> Result<Actor> {
    current(c, query!("verifier"), digest, at, true)
}
/// Used to validate the issuer inside a delegation. Avoid recursively
/// following delegation chains. The caller checks the issuer's own status.
pub(super) fn base(c: &Connection, id: &str, at: i64) -> Result<Actor> {
    current(c, query!("id"), id, at, false)
}
