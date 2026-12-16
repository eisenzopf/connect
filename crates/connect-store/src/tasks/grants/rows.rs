//! Metadata projection; no plaintext bearer is stored.
use connect_protocol::{
    tasks::{GrantDefinition, InvocationBinding, InvocationGrant},
    Error, Result,
};
use rusqlite::{Connection, OptionalExtension, Row};
use serde::de::DeserializeOwned;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GrantRow {
    pub grant: InvocationGrant,
    pub credential_id: String,
    pub nonce: String,
    pub digest: String,
    pub verifier: String,
}
impl GrantRow {
    pub fn definition(&self) -> GrantDefinition {
        GrantDefinition {
            task_id: self.grant.task_id.clone(),
            binding: self.grant.binding.clone(),
            operations: self.grant.operations.clone(),
            expires_at: self.grant.expires_at,
        }
    }
}
fn parse<T: DeserializeOwned>(s: String) -> rusqlite::Result<T> {
    serde_json::from_str(&s).map_err(|_| rusqlite::Error::InvalidQuery)
}
fn row(r: &Row<'_>) -> rusqlite::Result<GrantRow> {
    let kind = serde_json::from_value(serde_json::Value::String(r.get(4)?))
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(GrantRow {
        grant: InvocationGrant {
            id: r.get(0)?,
            task_id: r.get(1)?,
            binding: InvocationBinding {
                adapter: r.get(3)?,
                kind,
                external_id: r.get(5)?,
            },
            operations: parse(r.get(6)?)?,
            expires_at: r.get(7)?,
            revoked: r.get(11)?,
        },
        credential_id: r.get(2)?,
        nonce: r.get(8)?,
        digest: r.get(9)?,
        verifier: r.get(10)?,
    })
}
const COLUMNS: &str="id,task_id,credential_id,adapter,binding_kind,external_id,operations_json,expires_at,nonce,issuance_digest,verifier,revoked";
/// One cold import of pre-cutover grants. Live lookups and revocations
/// share the journal owner's index, including historical grant ids.
pub(super) fn import(
    c: &Connection,
    mut add: impl FnMut(String, String, GrantRow) -> Result<()>,
) -> Result<()> {
    let mut q = c
        .prepare(&format!(
            "SELECT {COLUMNS},issuance_actor,issuance_request_id FROM task_grants"
        ))
        .map_err(|_| Error::storage())?;
    let mut rows = q.query([]).map_err(|_| Error::storage())?;
    while let Some(r) = rows.next().map_err(|_| Error::storage())? {
        add(
            r.get(12).map_err(|_| Error::storage())?,
            r.get(13).map_err(|_| Error::storage())?,
            row(r).map_err(|_| Error::storage())?,
        )?;
    }
    Ok(())
}
pub(crate) fn get(c: &Connection, id: &str) -> Result<GrantRow> {
    let mut row = for_invocation(c, id)?;
    if super::journal::index(c).is_some() {
        let task = super::storage::load(c, &row.grant.task_id)?;
        row.grant.revoked |= task.record.state.is_terminal();
    }
    Ok(row)
}
/// Invocation code checks task terminality in current_with_origin after
/// proving the opaque secret. Do not load a task twice per admission.
pub(super) fn for_invocation(c: &Connection, id: &str) -> Result<GrantRow> {
    if let Some(index) = super::journal::index(c) {
        return index.get(id)?.ok_or_else(Error::unauthorized);
    }
    c.query_row(
        &format!("SELECT {COLUMNS} FROM task_grants WHERE id=?1"),
        [id],
        row,
    )
    .optional()
    .map_err(|_| Error::storage())?
    .ok_or_else(Error::unauthorized)
}
pub(super) fn issuance(c: &Connection, actor: &str, request: &str) -> Result<Option<GrantRow>> {
    if let Some(index) = super::journal::index(c) {
        return index.original(actor, request);
    }
    c.query_row(
        &format!(
            "SELECT {COLUMNS} FROM task_grants WHERE issuance_actor=?1 AND issuance_request_id=?2"
        ),
        rusqlite::params![actor, request],
        row,
    )
    .optional()
    .map_err(|_| Error::storage())
}
pub(super) fn kind(binding: &InvocationBinding) -> Result<String> {
    serde_json::from_value(serde_json::to_value(binding.kind).map_err(|_| Error::storage())?)
        .map_err(|_| Error::storage())
}
