//! Exact two-step physical expiry for an already inaccessible artifact.
use super::{Permit, Rows, State, Store};
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
use std::{collections::BTreeMap, sync::Arc};

/// Keep both row work and the usual rollback payload under one file's
/// default allowance. The first row can exceed this threshold if a larger
/// single artifact was explicitly configured.
const BATCH_BYTES: u64 = 16 * 1024 * 1024;

enum Stage {
    Payload,
    Revision,
}

pub(super) struct Batch(BTreeMap<String, Stage>);
impl Batch {
    pub(super) fn consume(&mut self, kind: &str, id: &[u8]) -> bool {
        let Ok(id) = std::str::from_utf8(id) else {
            return false;
        };
        match (kind, self.0.get_mut(id)) {
            ("artifact-payload", Some(stage @ Stage::Payload)) => {
                *stage = Stage::Revision;
                true
            }
            ("artifact-revision", Some(Stage::Revision)) => self.0.remove(id).is_some(),
            _ => false,
        }
    }
}

impl Permit<'_> {
    pub(crate) fn artifact_rows_complete(&self) -> Result<()> {
        let slot = self.state.slot.lock().map_err(|_| Error::storage())?;
        let complete = slot.history.as_ref().is_some_and(|batch| {
            batch.nonce == self.nonce
                && matches!(&batch.rows, Rows::Artifacts(rows) if rows.0.is_empty())
        });
        if !complete {
            return Err(Error::storage());
        }
        Ok(())
    }
}

impl State {
    pub(crate) fn capture_artifact_retention<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        limit: u32,
    ) -> Result<(Vec<String>, Permit<'a>)> {
        self.require_history_transaction(store, c, limit)?;
        if !store.is_ephemeral() {
            return Err(Error::forbidden());
        }
        let mut query = c
            .prepare_cached(
                "SELECT id,length(content) FROM artifacts
                 WHERE expires_at IS NOT NULL AND expires_at<=?1 AND length(content)>0
                 ORDER BY expires_at,id LIMIT ?2",
            )
            .map_err(|_| Error::storage())?;
        let mut candidates = query
            .query(params![crate::now(), limit])
            .map_err(|_| Error::storage())?;
        let mut rows = Vec::new();
        let mut bytes = 0u64;
        while let Some(candidate) = candidates.next().map_err(|_| Error::storage())? {
            let size: u64 = candidate.get(1).map_err(|_| Error::storage())?;
            bytes = bytes.saturating_add(size);
            if !rows.is_empty() && bytes > BATCH_BYTES {
                break;
            }
            rows.push(
                candidate
                    .get::<_, String>(0)
                    .map_err(|_| Error::storage())?,
            );
        }
        let batch = Batch(
            rows.iter()
                .cloned()
                .map(|id| (id, Stage::Payload))
                .collect(),
        );
        let permit = self.install_history_batch(c, Rows::Artifacts(batch))?;
        Ok((rows, permit))
    }
}
