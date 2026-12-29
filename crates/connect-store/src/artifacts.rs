//! One immutable upload generation. The installed registry owns current
//! visibility, verified ranges, original receipts and audience appearances.
mod command;
mod journal;
mod read;
mod retention;
pub(crate) mod rules;
pub(crate) mod verification;
pub(crate) use command::{mutate, Transaction};
pub(crate) use journal::{
    inventory, journal_answer, journal_event, recall_reference, registry, Registry,
};
pub(crate) use read::get_chunk;

use crate::{now, Actor, Store};
use connect_protocol::{Artifact, Error, Result};
use rusqlite::Connection;
use std::sync::Arc;

fn io<T>(_: T) -> Error {
    Error::storage()
}

pub(crate) fn metadata(c: &Connection, cid: &str, id: &str) -> Result<Artifact> {
    registry(c)?.metadata(cid, id).map(|(a, _)| a)
}
pub(crate) fn authorize_attachment(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    attachment: &connect_protocol::messages::AttachmentRef,
    recipients: &[connect_protocol::membership::MemberView],
) -> Result<()> {
    use connect_protocol::membership::ContentKind;
    actor.require("artifact_get")?;
    crate::audience::require(c, actor, cid, ContentKind::Artifact, &attachment.id)?;
    let artifact = metadata(c, cid, &attachment.id)?;
    if artifact.state != "ready"
        || expired(&artifact)
        || artifact.media_type != attachment.content_type
        || artifact.size != attachment.size_bytes
    {
        return Err(Error::forbidden());
    }
    for recipient in recipients {
        if !recipient.active
            || recipient.conversation_id != cid
            || !crate::audience::visible_to_identity(
                c,
                &recipient.identity_id,
                cid,
                ContentKind::Artifact,
                &attachment.id,
            )?
        {
            return Err(Error::forbidden());
        }
    }
    Ok(())
}
pub(crate) struct BeginRequest<'a> {
    pub conversation_id: &'a str,
    pub name: &'a str,
    pub media_type: &'a str,
    pub size: u64,
    pub sha256: &'a str,
    pub expires_at: Option<i64>,
}

fn begin(actor: &Actor, request: BeginRequest<'_>, store: &Store) -> Result<Artifact> {
    let BeginRequest {
        conversation_id,
        name,
        media_type,
        size,
        sha256,
        expires_at,
    } = request;
    if name.is_empty() || name.len() > 255 || name.contains(['/', '\\', '\0']) {
        return Err(invalid("Artifact name is invalid"));
    }
    if media_type.is_empty()
        || media_type.len() > 127
        || !media_type
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '+' | '-' | '.' | '_'))
    {
        return Err(invalid("Artifact media type is invalid"));
    }
    if size == 0 || size > store.limits.artifact_file_bytes {
        return Err(invalid("Artifact size is outside configured bounds"));
    }
    if sha256.len() != 64 || !sha256.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(invalid(
            "Artifact SHA-256 must be 64 hexadecimal characters",
        ));
    }
    let created_at = now();
    if expires_at.is_some_and(|value| value <= created_at) {
        return Err(invalid("Artifact expiry must be in the future"));
    }
    let artifact = Artifact {
        id: uuid::Uuid::new_v4().to_string(),
        conversation_id: conversation_id.into(),
        owner_id: actor.identity_id.clone(),
        name: name.into(),
        media_type: media_type.into(),
        size,
        received: 0,
        sha256: sha256.to_ascii_lowercase(),
        state: "uploading".into(),
        created_at,
        expires_at: retention::upload_deadline(store, created_at, expires_at),
    };
    Ok(artifact)
}

fn invalid(message: &str) -> Error {
    Error::new("invalid-request", message)
}
fn conflict(message: &str) -> Error {
    Error::new("conflict", message)
}

fn expired(artifact: &Artifact) -> bool {
    artifact.expires_at.is_some_and(|value| value <= now())
}

pub(crate) fn valid_blob_name(name: &str) -> bool {
    name.len() == 41
        && name
            .strip_suffix(".blob")
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
        && !name.contains(['/', '\\', '\0'])
}

pub(crate) fn valid_temporary_blob_name(name: &str) -> bool {
    let Some(body) = name
        .strip_prefix('.')
        .and_then(|value| value.strip_suffix(".tmp"))
    else {
        return false;
    };
    let Some((artifact, nonce)) = body.split_once('.') else {
        return false;
    };
    uuid::Uuid::parse_str(artifact).is_ok()
        && uuid::Uuid::parse_str(nonce).is_ok()
        && !name.contains(['/', '\\', '\0'])
}

fn final_blob_name(artifact_id: &str) -> Result<String> {
    let name = format!("{artifact_id}.blob");
    if !valid_blob_name(&name) {
        return Err(Error::storage());
    }
    Ok(name)
}

#[cfg(test)]
pub(crate) fn bind_test_writer(
    store: &Store,
    identities: &[&str],
) -> Arc<connect_durable::Durable> {
    let config = connect_durable::Config {
        installation_id: [4; 16],
        id_secret: [3; 32],
        transition_journal: Some(crate::runtime_transition_journal()),
        ..Default::default()
    };
    let bound = store.test_writer();
    let owned = bound.is_some();
    let writer = bound.unwrap_or_else(|| {
        Arc::new(if store.is_ephemeral() {
            let lease = store.claim_ephemeral_journal().unwrap();
            let uri = lease.uri().to_owned();
            connect_durable::Durable::open_ephemeral(&uri, config, lease).unwrap()
        } else {
            connect_durable::Durable::open(store.path(), config).unwrap()
        })
    });
    for &id in identities {
        let known = store.identity_durable_keys(id).unwrap();
        if known.keys.is_some() {
            continue;
        }
        let principal = id.to_owned();
        let key = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(writer.write(move |tx| {
                let tenant = match tx.reads().tenant_by_id(&known.tenant_id)? {
                    Some(t) => t,
                    None => tx.provision_tenant(&known.tenant_id)?,
                };
                tx.provision_principal(tenant, &principal)
            }))
            .unwrap()
            .value;
        store
            .record_identity_durable_keys(id, key.tenant().get(), key.get())
            .unwrap();
    }
    if !owned {
        store.bind_session_writer(&writer).unwrap();
    }
    writer
}
