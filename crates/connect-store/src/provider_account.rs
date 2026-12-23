//! An original and its restored copies share one provider and carrier account.
//! Only one of them may look for incoming calls there or make one its own.
//! Every path that adopts a provider call passes `require_provider_account`.
use crate::{authority_fences as fences, InstallationOwnership, Store};
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection, OpenFlags, TransactionBehavior};
use std::path::Path;

impl Store {
    /// False in a restored copy that no operator told to take over, and in an
    /// installation whose file moved to another disk or got another owner.
    pub fn takes_incoming_calls(&self) -> bool {
        self.authority.provider_account_since().is_some()
    }
    /// Known calls are not concerned: the copy that accepted a call decides
    /// about that one, and reading its state changes nothing.
    pub(crate) fn require_provider_account(&self) -> Result<()> {
        if !self.takes_incoming_calls() {
            return Err(Error::new(
                "authority-unavailable",
                "Temporarily unavailable: this restored copy takes no incoming calls",
            ));
        }
        Ok(())
    }
    /// Unfinished phone calls and SIP legs that another copy accepted. This copy
    /// shows them only as uncertain or as last seen.
    pub fn calls_of_another_copy(&self) -> Result<usize> {
        let index = self.telephone()?;
        Ok(index.unfinished_elsewhere()? + index.sip.unfinished_elsewhere()?)
    }
    /// The operator's word that the original is stopped for good, recorded in
    /// this stopped installation. Returns false if it already takes the calls,
    /// and then writes nothing.
    pub fn take_over_provider_account(owner: &InstallationOwnership, path: &Path) -> Result<bool> {
        owner.check(path)?;
        let mut c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(|_| Error::storage())?;
        let schema: u32 = c
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|_| Error::storage())?;
        if schema != crate::SCHEMA_VERSION {
            return Err(Error::new(
                "unsupported-schema",
                "Use the matching binary for this state",
            ));
        }
        c.pragma_update(None, "synchronous", "FULL")
            .map_err(|_| Error::storage())?;
        crate::authority_writer_boundary::own_offline(&c)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let changed = hold(&tx, path, crate::now())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(changed)
    }
}
/// One row update names this exact file, so an interruption leaves all of the
/// record or none of it.
pub(crate) fn hold(c: &Connection, path: &Path, since: i64) -> Result<bool> {
    let (secret, copy): (String, String) = c
        .query_row(
            "SELECT cursor_key,copy_id FROM installation WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|_| Error::storage())?;
    let identity = fences::effect_identity(
        &secret,
        fences::fingerprint(&fences::validate_path(path)?)?,
        &copy,
    )?;
    let changed = c
        .execute(
            "UPDATE installation SET provider_account_copy=?1,provider_account_at=?2
             WHERE singleton=1 AND provider_account_copy<>?1",
            params![identity, since],
        )
        .map_err(|_| Error::storage())?;
    Ok(changed == 1)
}

#[cfg(test)]
mod tests;
