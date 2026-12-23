//! An original and its restored copies share one provider and carrier account.
//! Only one of them may look for incoming calls there or make one its own.
//! Every path that adopts a provider call passes `require_provider_account`.
use crate::{authority_fences as fences, Store};
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
use std::path::Path;

impl Store {
    /// False in a restored copy, in a copy made by hand, and in an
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
