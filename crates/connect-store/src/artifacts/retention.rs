//! Payload retention only. Existing references and artifact metadata remain
//! resolvable; existing expiry checks already refuse use of the bytes.
use crate::Store;
use connect_protocol::{Error, Result};

pub(super) fn upload_deadline(
    store: &Store,
    created_at: i64,
    requested: Option<i64>,
) -> Option<i64> {
    if !store.is_ephemeral() {
        return requested;
    }
    let cap =
        created_at.saturating_add(crate::authority_writer_boundary::history_retention::MINIMUM_AGE);
    Some(requested.map_or(cap, |deadline| deadline.min(cap)))
}

impl Store {
    /// The second at which the first retained ephemeral bytes expire.
    pub fn next_artifact_payload_expiry(&self) -> Result<Option<i64>> {
        if !self.is_ephemeral() {
            return Ok(None);
        }
        let registry = self.artifact_registry()?;
        let state = registry.state.lock().map_err(super::io)?;
        Ok(state.payload_expiry.keys().next().map(|(at, _)| *at))
    }

    /// Expire only ephemeral bytes. Receipts and generation metadata stay
    /// available for exact replay. A staged reader keeps its bounded buffer
    /// and must still pass the current deadline before disclosure.
    pub fn sweep_expired_artifact_payloads(&self, limit: u32) -> Result<u32> {
        if !self.is_ephemeral() {
            return Ok(0);
        }
        if !(1..=1000).contains(&limit) {
            return Err(Error::forbidden());
        }
        let reg = self.artifact_registry()?;
        let mut state = reg.state.lock().map_err(super::io)?;
        let at = crate::now();
        let mut bytes = 0u64;
        let mut count = 0;
        while count < limit {
            let Some(((expiry, id), (size, armed))) = state.payload_expiry.first_key_value() else {
                break;
            };
            bytes = bytes.saturating_add(*size);
            if *expiry > at || (count != 0 && bytes > 16 * 1024 * 1024) {
                break;
            }
            let upload = state.uploads.get(id).ok_or_else(Error::storage)?;
            super::rules::expiry(&upload.metadata, upload.revision, *armed, id, *expiry, at)?;
            let ((_, id), _) = state
                .payload_expiry
                .pop_first()
                .ok_or_else(Error::storage)?;
            let u = state.uploads.get_mut(&id).ok_or_else(Error::storage)?;
            u.retired = true;
            let names = u.pieces.iter().map(|p| p.name.clone()).collect::<Vec<_>>();
            for name in names {
                state.memory.remove(&name);
            }
            count += 1;
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests;
