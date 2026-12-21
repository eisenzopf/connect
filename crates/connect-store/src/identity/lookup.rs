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
                    EXISTS(SELECT 1 FROM user_delegations d WHERE d.credential_id=c.id),
                    (SELECT e.id FROM client_enrollments e WHERE e.credential_id=c.id)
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
) -> Result<(Actor, Option<crate::EnrollmentCredentialBinding>)> {
    let mut statement = c.prepare_cached(sql).map_err(|_| Error::storage())?;
    let mut rows = statement.query([key]).map_err(|_| Error::storage())?;
    let row = rows
        .next()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::unauthorized)?;
    let actor = actor(row, at)?;
    super::grants::require_bootstrap_live(c, &actor, None)?;
    if validate_delegation && row.get::<_, bool>(5).map_err(|_| Error::storage())? {
        crate::user_delegation::revalidate(c, &actor, at)?.ok_or_else(Error::unauthorized)?;
    }
    let enrollment = if validate_delegation {
        let id: Option<String> = row.get(6).map_err(|_| Error::storage())?;
        id.map(|id| crate::enrollment::binding_by_id(c, id))
            .transpose()?
    } else {
        None
    };
    Ok((actor, enrollment))
}
/// The binding validator itself has loaded the exact enrollment. Avoid
/// following the child back to its parent while validating it.
pub(crate) fn enrollment_actor(c: &Connection, id: &str, expected: &str, at: i64) -> Result<Actor> {
    if let Some(meta) = super::direct::Directory::metadata(c, id, at)? {
        if meta
            .enrollment
            .as_ref()
            .is_none_or(|binding| binding.enrollment_id != expected)
        {
            return Err(Error::forbidden());
        }
        return Ok(meta.actor);
    }
    let mut statement = c
        .prepare_cached(query!("id"))
        .map_err(|_| Error::storage())?;
    let mut rows = statement.query([id]).map_err(|_| Error::storage())?;
    let row = rows
        .next()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::unauthorized)?;
    if row.get::<_, bool>(5).map_err(|_| Error::storage())?
        || row
            .get::<_, Option<String>>(6)
            .map_err(|_| Error::storage())?
            .as_deref()
            != Some(expected)
    {
        return Err(Error::forbidden());
    }
    actor(row, at)
}
pub(crate) fn task_issuer(
    c: &Connection,
    id: &str,
    at: i64,
) -> Result<(Actor, Option<crate::EnrollmentCredentialBinding>)> {
    if let Some(grant) = super::direct::Directory::admission(c, id, at)? {
        return Ok((grant.actor, grant.enrollment.map(|b| *b)));
    }
    current(c, query!("id"), id, at, true)
}
// Tests count admissions at the actual lookup boundary. A mounted actor
// read executes no credential query, so SQL traces cannot detect retries.
#[cfg(test)]
thread_local! {
    static ACTOR_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
pub(crate) fn actor_reads() -> usize {
    ACTOR_READS.get()
}

pub(super) fn for_id(c: &Connection, id: &str, at: i64) -> Result<Actor> {
    #[cfg(test)]
    ACTOR_READS.set(ACTOR_READS.get() + 1);
    if let Some(grant) = super::direct::Directory::metadata(c, id, at)? {
        return Ok(grant.actor);
    }
    current(c, query!("id"), id, at, true).map(|(actor, _)| actor)
}
pub(super) fn for_verifier(c: &Connection, digest: &str, at: i64) -> Result<Actor> {
    current(c, query!("verifier"), digest, at, true).map(|(actor, _)| actor)
}
/// Used to validate the issuer inside a delegation. Avoid recursively
/// following delegation chains. The caller checks the issuer's own status.
pub(super) fn base(c: &Connection, id: &str, at: i64) -> Result<Actor> {
    current(c, query!("id"), id, at, false).map(|(actor, _)| actor)
}
