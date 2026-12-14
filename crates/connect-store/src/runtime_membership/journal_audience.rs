//! SQLite owns the historical envelope. These predicates only consult the
//! confirmed Rust roster for this handle's installation, without SQL re-entry.
//! They intentionally have no deterministic flag: every read checks anew.
use super::*;
use rusqlite::{functions::FunctionFlags, Connection};
use std::sync::Weak;

fn unavailable() -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(Box::new(std::io::Error::other(
        "Session audience unavailable",
    )))
}

pub(crate) fn register(
    db: &Connection,
    installation: &Weak<crate::InstallationOwnership>,
) -> Result<()> {
    let owner = installation.clone();
    db.create_scalar_function(
        "connect_session_source_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |row| {
            let cid: String = row.get(0)?;
            let Some(sid) = row.get::<Option<String>>(1)? else {
                return Ok(None::<String>);
            };
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            owner
                .memberships
                .session_access(&cid, &sid, None)
                .map(|entry| entry.map(|(issuer, _)| issuer))
                .map_err(|_| unavailable())
        },
    )
    .map_err(|_| Error::storage())?;
    let owner = installation.clone();
    db.create_scalar_function(
        "connect_session_original_v1",
        5,
        FunctionFlags::SQLITE_UTF8,
        move |row| {
            let cid: String = row.get(0)?;
            let Some(sid) = row.get::<Option<String>>(1)? else {
                return Ok(false);
            };
            let pid: String = row.get(2)?;
            let epoch: u64 = row.get(3)?;
            let identity: String = row.get(4)?;
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            owner
                .memberships
                .matches_original(&cid, &sid, &[(&pid, epoch, &identity)])
                .map_err(|_| unavailable())
        },
    )
    .map_err(|_| Error::storage())
}
