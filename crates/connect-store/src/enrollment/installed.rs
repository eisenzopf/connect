//! Private enrollment rows are derived from the approval and its one settlement.
//! Never index the bearer, challenge or a client signature.
use super::*;
use crate::{identity::grants::Issued, operations::application::Originals};
use std::{
    collections::{HashMap, HashSet},
    sync::RwLock,
};
type Keys = (i64, i64);
#[derive(Default)]
struct State {
    rows: HashMap<String, (Keys, Row)>,
    approvals: HashMap<(String, String, String), String>,
    keys: HashSet<String>,
    pending: HashMap<String, HashMap<String, i64>>,
}
#[derive(Default)]
pub(crate) struct Registry(RwLock<State>);
fn err<T>(_: T) -> Error {
    Error::storage()
}
impl Registry {
    pub(super) fn get(&self, id: &str) -> Result<Option<Row>> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .rows
            .get(id)
            .map(|(_, row)| row.clone()))
    }
    pub(super) fn approval(
        &self,
        tenant: &str,
        owner: &str,
        operation: &str,
    ) -> Result<Option<String>> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .approvals
            .get(&(tenant.into(), owner.into(), operation.into()))
            .cloned())
    }
    pub(crate) fn reserved(&self, key: &str) -> Result<bool> {
        Ok(self.0.read().map_err(err)?.keys.contains(key))
    }
    pub(super) fn pending(&self, identity: &str, at: i64) -> Result<u64> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .pending
            .get(identity)
            .into_iter()
            .flat_map(|entries| entries.values())
            .filter(|until| **until > at)
            .count() as u64)
    }
    pub(super) fn restore_completed(&self, row: Row, keys: Keys) -> Result<()> {
        let mut s = self.0.write().map_err(err)?;
        let name = (
            row.tenant.clone(),
            row.issuer_identity.clone(),
            row.request.operation_id.clone(),
        );
        if row.state != "completed"
            || row.credential.is_none()
            || !s.keys.insert(row.request.key_id.clone())
            || s.approvals.insert(name, row.id.clone()).is_some()
            || s.rows.insert(row.id.clone(), (keys, row)).is_some()
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(super) fn approve(&self, row: Row, keys: Keys, at: i64) -> Result<()> {
        let mut request = row.request.clone();
        request.normalize()?;
        if request != row.request
            || row.state != "pending"
            || row.credential.is_some()
            || row.issued_at.is_some()
            || row.attempts != 0
            || row.digest != digest(&intent(&row.issuer, &request)?)
            || row.challenge_hash.len() != 64
            || request.challenge_expires_at <= at
        {
            return Err(Error::storage());
        }
        let name = (
            row.tenant.clone(),
            row.issuer_identity.clone(),
            request.operation_id.clone(),
        );
        let mut s = self.0.write().map_err(err)?;
        if s.rows.contains_key(&row.id)
            || s.approvals.contains_key(&name)
            || s.keys.contains(&request.key_id)
        {
            return Err(Error::storage());
        }
        let pending = s.pending.entry(request.identity_id).or_default();
        pending.retain(|_, until| *until > at);
        if pending.len() >= 32 {
            return Err(capacity());
        }
        pending.insert(row.id.clone(), request.challenge_expires_at);
        s.keys.insert(request.key_id);
        s.approvals.insert(name, row.id.clone());
        s.rows.insert(row.id.clone(), (keys, row));
        Ok(())
    }
    pub(crate) fn attempt(&self, id: &str, keys: Keys, number: u32) -> Result<()> {
        let mut s = self.0.write().map_err(err)?;
        let (owner, row) = s.rows.get_mut(id).ok_or_else(Error::storage)?;
        if *owner != keys || row.state != "pending" || number != row.attempts + 1 || number >= 5 {
            return Err(Error::storage());
        }
        row.attempts = number;
        Ok(())
    }
    pub(super) fn save(&self, row: Row) -> Result<()> {
        let mut s = self.0.write().map_err(err)?;
        if let Some(p) = s.pending.get_mut(&row.request.identity_id) {
            p.remove(&row.id);
        }
        let old = &mut s.rows.get_mut(&row.id).ok_or_else(Error::storage)?.1;
        if old.state != "pending" && row.state != "revoked" {
            return Err(Error::storage());
        }
        *old = row;
        Ok(())
    }
}

pub(super) fn binding(row: &Row, record: &str) -> EnrollmentCredentialBinding {
    EnrollmentCredentialBinding {
        completion_record_id: record.into(),
        enrollment_id: row.id.clone(),
        identity_id: row.request.identity_id.clone(),
        device_id: row.request.device.id.clone(),
        key_id: row.request.key_id.clone(),
        endpoint_id: row.endpoint.clone(),
        transport: row.request.transport,
        browser_origin: row.request.browser_origin.clone(),
    }
}
pub(super) fn complete(index: &Originals, mut row: Row, grant: Issued, record: &str) -> Result<()> {
    if row.state != "pending"
        || grant.consent.is_some()
        || grant.enrollment.as_deref() != Some(&binding(&row, record))
        || grant.tenant != row.tenant
        || grant.identity != row.request.identity_id
        || grant.scope.operations != row.request.operations
        || grant.scope.recipients != row.request.recipients
        || grant.issued >= row.request.challenge_expires_at
        || grant.expires != row.request.credential_expires_at
        || index.credentials.get(&grant.id)?.is_some()
    {
        return Err(Error::storage());
    }
    let changes = index.resources.enrollment(
        &row.tenant,
        &row.issuer_identity,
        &row.endpoint,
        &row.request,
        &grant.id,
        grant.issued,
    )?;
    row.issued_at = Some(grant.issued);
    row.credential = Some(grant.id.clone());
    row.state = "completed".into();
    index.resources.publish_enrollment(changes)?;
    index.credentials.issue(grant)?;
    index.enrollment_rows.save(row)
}
