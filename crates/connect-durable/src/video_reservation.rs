//! One bounded WebRTC A/B receiver reservation, immutable on accept. No
//! permission, negotiated transport, decoder observation or delivery proof.
use crate::{check, Error, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoReservation {
    pub reservation_id: String,
    pub nonce: String,
    pub previous_publication: String,
    pub preview_stream_id: String,
    pub previous_receiver: String,
    pub public_stream_id: String,
    pub precut_bridge: bool,
}

// Opaque to SQLite. Six IDs <= 128 bytes, with room for escaping and names.
const VERSION: u8 = 1;
const LIMIT: usize = 2048;

impl VideoReservation {
    pub(super) fn validate(&self) -> Result<()> {
        for id in [
            &self.reservation_id,
            &self.nonce,
            &self.previous_publication,
            &self.preview_stream_id,
            &self.previous_receiver,
            &self.public_stream_id,
        ] {
            if !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
            {
                return Err(Error::Invalid("video reservation ID"));
            }
            check::key_bytes(id.as_bytes(), "video reservation ID")?;
        }
        if self.preview_stream_id == self.public_stream_id || self.reservation_id == self.nonce {
            return Err(Error::Invalid("video reservation mapping"));
        }
        Ok(())
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut body = vec![VERSION];
        serde_json::to_writer(&mut body, self).map_err(|_| Error::Storage)?;
        check::payload(Some(&body), LIMIT, "video reservation")?;
        Ok(body)
    }

    pub(super) fn read(
        row: &rusqlite::Row<'_>,
        column: usize,
    ) -> rusqlite::Result<Option<Arc<Self>>> {
        use rusqlite::{types::ValueRef, Error::InvalidQuery};
        match row.get_ref(column)? {
            ValueRef::Null => Ok(None),
            ValueRef::Blob([VERSION, body @ ..]) if body.len() < LIMIT => {
                let saved: Self = serde_json::from_slice(body).map_err(|_| InvalidQuery)?;
                saved.validate().map_err(|_| InvalidQuery)?;
                Ok(Some(Arc::new(saved)))
            }
            _ => Err(InvalidQuery),
        }
    }
}
