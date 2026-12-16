//! Authorized blob reads allocate and read only the requested byte window.
use super::{expired, invalid, verification::open_blob};
use crate::Store;
use base64::engine::general_purpose::STANDARD;
use connect_protocol::{ArtifactChunk, Error, Operation, Result};
use rusqlite::Connection;
use std::io::{self, Read, Seek, SeekFrom, Write};

pub(crate) fn get_chunk(
    c: &Connection,
    conversation_id: &str,
    artifact_id: &str,
    offset: u64,
    limit: u32,
    store: &Store,
) -> Result<ArtifactChunk> {
    if limit == 0 || limit > store.limits.artifact_chunk_bytes {
        return Err(invalid("Artifact chunk limit exceeds configured bounds"));
    }
    let (artifact, revision) = super::registry(c)?.metadata(conversation_id, artifact_id)?;
    if artifact.state != "ready" || expired(&artifact) || offset > artifact.size {
        return Err(Error::forbidden());
    }
    let blob_name = super::final_blob_name(artifact_id)?;
    let mut windows = store.uploads.windows.lock().map_err(|_| Error::storage())?;
    if !windows
        .get(artifact_id)
        .is_some_and(|w| w.worker == std::thread::current().id())
    {
        return Err(Error::storage());
    }
    let staged = windows.remove(artifact_id).ok_or_else(Error::storage)?;
    drop(windows);
    if staged.revision != revision
        || staged.name != blob_name
        || staged.offset != offset
        || staged.limit != limit
        || staged.size != artifact.size
    {
        return Err(Error::storage());
    }
    Ok(ArtifactChunk {
        eof: offset + staged.length == artifact.size,
        artifact,
        offset,
        data: staged.data?,
    })
}

pub(super) struct Window {
    worker: std::thread::ThreadId,
    revision: u64,
    name: String,
    offset: u64,
    limit: u32,
    length: u64,
    size: u64,
    data: Result<String>,
}

impl Store {
    pub(super) fn prepare_artifact_window<'a>(
        &'a self,
        operation: &Operation,
        context: Option<&crate::artifact_links::TaskLinkContext>,
        authorize: impl FnOnce(&Connection) -> Result<Option<crate::Actor>>,
    ) -> Result<Option<super::verification::Reservation<'a>>> {
        let (conversation, id, offset, limit) = match operation {
            Operation::ArtifactGet {
                conversation_id,
                artifact_id,
                offset,
                limit,
            }
            | Operation::ArtifactLinkGet {
                conversation_id,
                artifact_id,
                offset,
                limit,
                ..
            } => (conversation_id, artifact_id, *offset, *limit),
            _ => return Ok(None),
        };
        let snapshot: Result<_> = (|| {
            let mut connection = self.connection()?;
            let c = connection.transaction().map_err(|_| Error::storage())?;
            let Some(actor) = authorize(&c)? else {
                return Ok(None);
            };
            actor.require(operation.required_scope())?;
            crate::artifact_links::check_operation(&c, &actor, operation, context, self)?;
            if matches!(operation, Operation::ArtifactGet { .. }) {
                crate::conversations::authorized_conversation(&c, &actor, conversation)?;
                crate::audience::require(
                    &c,
                    &actor,
                    conversation,
                    connect_protocol::membership::ContentKind::Artifact,
                    id,
                )?;
            }
            let registry = super::registry(&c)?;
            let (artifact, revision) = registry.metadata(conversation, id)?;
            if artifact.state != "ready"
                || expired(&artifact)
                || offset > artifact.size
                || limit == 0
                || limit > self.limits.artifact_chunk_bytes
            {
                return Ok(None);
            }
            let name = super::final_blob_name(id)?;
            let tenant = crate::transitions::authority::tenant(&c, &actor)?;
            Ok(Some((artifact, name, revision, tenant, registry)))
        })();
        let (artifact, name, revision, tenant, registry) = match snapshot {
            Ok(Some(v)) => v,
            Ok(None) => return Ok(None),
            Err(e) if e.code != "storage-unavailable" => return Ok(None),
            Err(e) => return Err(e),
        };
        let reserve = self
            .uploads
            .reserve((self.path.clone(), id.clone()), tenant)?;
        let length = (artifact.size - offset).min(u64::from(limit));
        let data = (|| {
            if self.is_ephemeral() {
                encoded_window(offset, length, |at, n| {
                    registry.memory_window(id, revision, at, n)
                })
            } else {
                let mut file = open_blob(self, &name, artifact.size)?;
                encoded_window(offset, length, |at, n| {
                    read_at(&mut file, at, n).map_err(|_| Error::storage())
                })
            }
        })();
        #[cfg(test)]
        {
            let hook = self
                .uploads
                .hold
                .lock()
                .map_err(|_| Error::storage())?
                .clone();
            if let Some(hook) = hook {
                hook(id);
            }
        }
        self.uploads
            .windows
            .lock()
            .map_err(|_| Error::storage())?
            .insert(
                id.clone(),
                Window {
                    worker: std::thread::current().id(),
                    revision,
                    name,
                    offset,
                    limit,
                    length,
                    size: artifact.size,
                    data,
                },
            );
        Ok(Some(reserve))
    }
}

// The caller's response owns the exact requested window. Worker scratch never
// grows with the file or requested response length.
fn encoded_window(
    offset: u64,
    length: u64,
    mut read: impl FnMut(u64, usize) -> Result<Vec<u8>>,
) -> Result<String> {
    let mut output =
        Vec::with_capacity(base64::encoded_len(length as usize, true).ok_or_else(Error::storage)?);
    {
        let mut encoder = base64::write::EncoderWriter::new(&mut output, &STANDARD);
        let mut done = 0;
        while done < length {
            let amount = (length - done).min(super::verification::CHUNK_BYTES as u64) as usize;
            let bytes = read(offset + done, amount)?;
            if bytes.len() != amount {
                return Err(Error::storage());
            }
            encoder.write_all(&bytes).map_err(|_| Error::storage())?;
            done += amount as u64;
        }
        encoder.finish().map_err(|_| Error::storage())?;
    }
    String::from_utf8(output).map_err(|_| Error::storage())
}

fn read_at(reader: &mut (impl Read + Seek), offset: u64, length: usize) -> io::Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(offset))?;
    let mut content = vec![0; length];
    reader.read_exact(&mut content)?;
    Ok(content)
}

#[cfg(test)]
mod tests;
