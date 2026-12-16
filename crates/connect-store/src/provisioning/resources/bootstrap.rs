//! Load immutable provisioning parents once, before replaying signed changes.
//! Device, key and address uniqueness share the same index as new claims.
use super::*;

impl Directory {
    pub(crate) fn bootstrap(&self, c: &Connection) -> Result<()> {
        let mut state = self.state.write().map_err(err)?;
        let mut operations=c.prepare("SELECT tenant_id,owner_id,operation_id FROM main.operations
            WHERE command_type IN ('record-read-role.configure','identity.provision','participant.provision',
            'endpoint.provision','endpoint.verify','endpoint.revoke','identity.revoke','signing-key.enroll',
            'signing-key.revoke','device.revoke','credential.revoke','credential.issue')").map_err(err)?;
        for name in operations
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(err)?
        {
            state.legacy_admin.insert(name.map_err(err)?);
        }
        let mut devices = c
            .prepare("SELECT id,kind,platform,tenant_id,identity_id,revoked,revision FROM devices")
            .map_err(err)?;
        for row in devices
            .query_map([], |r| {
                Ok(Device {
                    spec: DeviceSpec {
                        id: r.get(0)?,
                        kind: r.get(1)?,
                        platform: r.get(2)?,
                    },
                    tenant: r.get(3)?,
                    identity: r.get(4)?,
                    revoked: r.get(5)?,
                    revision: r.get(6)?,
                })
            })
            .map_err(err)?
        {
            let d = row.map_err(err)?;
            let id = d.spec.id.clone();
            state
                .by_identity
                .entry(d.identity.clone())
                .or_default()
                .insert(id.clone());
            if state.devices.insert(id, d).is_some() {
                return Err(Error::storage());
            }
        }
        let mut q=c.prepare("SELECT id,device_id,identity_id,tenant_id,address,transport,capabilities_json,
            secret_ref,coalesce(route_owner_id,identity_id),revision,verification_evidence,verification_state FROM endpoints").map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let device = parent(&state, r)?;
            let status = r.get::<_, String>(11).map_err(err)?;
            let e = Endpoint {
                id: r.get(0).map_err(err)?,
                address: r.get(4).map_err(err)?,
                transport: serde_json::from_value(serde_json::Value::String(
                    r.get(5).map_err(err)?,
                ))
                .map_err(err)?,
                capabilities: serde_json::from_str(&r.get::<_, String>(6).map_err(err)?)
                    .map_err(err)?,
                secret_ref: r.get(7).map_err(err)?,
                route_owner: r.get(8).map_err(err)?,
                revision: r.get(9).map_err(err)?,
                evidence: if status == "verified" {
                    r.get(10).map_err(err)?
                } else {
                    None
                },
                revoked: status == "revoked",
                device,
            };
            if !e.revoked && state.claims.insert(e.address_key(), e.id.clone()).is_some() {
                return Err(Error::storage());
            }
            state
                .by_device
                .entry(e.device.spec.id.clone())
                .or_default()
                .insert(e.id.clone());
            if state.endpoints.insert(e.id.clone(), e).is_some() {
                return Err(Error::storage());
            }
        }
        let mut keys = c
            .prepare(
                "SELECT key_id,device_id,identity_id,tenant_id,algorithm,public_key,
            not_before,expires_at,revoked,revision FROM peer_signing_keys",
            )
            .map_err(err)?;
        let mut rows = keys.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let device = parent(&state, r)?;
            let algorithm = match r.get::<_, String>(4).map_err(err)?.as_str() {
                "ES256" => SigningAlgorithm::ES256,
                "EdDSA" => SigningAlgorithm::EdDSA,
                _ => return Err(Error::storage()),
            };
            *state.history.entry(device.spec.id.clone()).or_default() += 1;
            let k = Signing {
                id: r.get(0).map_err(err)?,
                algorithm,
                device,
                public_key: r.get(5).map_err(err)?,
                not_before: r.get(6).map_err(err)?,
                expires: r.get(7).map_err(err)?,
                revoked: r.get(8).map_err(err)?,
                revision: r.get(9).map_err(err)?,
                bindings: BTreeSet::new(),
            };
            if state.keys.insert(k.id.clone(), k).is_some() {
                return Err(Error::storage());
            }
        }
        let mut links = c
            .prepare("SELECT key_id,credential_id FROM credential_signing_keys")
            .map_err(err)?;
        for row in links
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(err)?
        {
            let (key, credential) = row.map_err(err)?;
            link(&mut state, key, credential)?;
        }
        Ok(())
    }
    pub(crate) fn bind_existing(&self, key: String, credential: String) -> Result<()> {
        let mut state = self.state.write().map_err(err)?;
        link(&mut state, key, credential)
    }
}
fn link(state: &mut State, key: String, credential: String) -> Result<()> {
    let k = state.keys.get_mut(&key).ok_or_else(Error::storage)?;
    if !k.bindings.insert(credential.clone()) || k.bindings.len() > 128 {
        return Err(Error::storage());
    }
    state
        .by_credential
        .entry(credential)
        .or_default()
        .insert(key);
    Ok(())
}
fn parent(state: &State, r: &rusqlite::Row<'_>) -> Result<Device> {
    let id: String = r.get(1).map_err(err)?;
    let device = state.devices.get(&id).ok_or_else(Error::storage)?;
    if device.identity != r.get::<_, String>(2).map_err(err)?
        || device.tenant != r.get::<_, String>(3).map_err(err)?
    {
        return Err(Error::storage());
    }
    Ok(device.clone())
}
