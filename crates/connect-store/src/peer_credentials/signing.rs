//! Read the current key and Device together. Enrollment, caller-supplied
//! fields and all clock bounds must still match on each use.
use super::*;

pub(crate) fn peer_signing_key(
    c: &Connection,
    credential_id: &str,
    tenant: &str,
    key_id: &str,
    algorithm: &str,
) -> Result<PeerSigningKey> {
    if let Some((meta, key)) =
        crate::identity::direct::Directory::signed(c, credential_id, key_id, algorithm, None)?
    {
        if meta.tenant_id != tenant {
            return Err(Error::forbidden());
        }
        return Ok(key);
    }
    let key = [credential_id, tenant, key_id, algorithm];
    Ok(current_key(c, key)?.key)
}

/// The key this credential signs with on one current device. The mounted
/// owner answers from its directory; only an older store reads SQL.
pub(crate) fn device_signing_key(
    c: &Connection,
    credential_id: &str,
    key_id: &str,
    algorithm: &str,
    device: &crate::PeerDeviceClaim,
) -> Result<PeerSigningKey> {
    if let Some((_, key)) = crate::identity::direct::Directory::signed(
        c,
        credential_id,
        key_id,
        algorithm,
        Some(device),
    )? {
        return Ok(key);
    }
    let tenant = crate::peer_credentials::credential_metadata(c, credential_id)?.tenant_id;
    let bound = current_key(c, [credential_id, &tenant, key_id, algorithm])?;
    if bound.key.device_id != device.id
        || bound.kind != device.kind
        || bound.platform != device.platform
    {
        return Err(Error::forbidden());
    }
    Ok(bound.key)
}

/// The signed query projects Device presence at column 13 and the bound
/// key starting at 14. Recheck the current time after validating delegated
/// and enrolled credentials while the same row is still held.
pub(super) fn signed_device_key(
    row: &rusqlite::Row<'_>,
    meta: &CredentialMetadata,
    device: &crate::PeerDeviceClaim,
    key_id: &str,
) -> Result<PeerSigningKey> {
    if meta.enrollment.as_ref().is_some_and(|enrollment| {
        enrollment.key_id != key_id
            || enrollment.identity_id != meta.actor.identity_id
            || enrollment.device_id != device.id
    }) {
        return Err(Error::forbidden());
    }
    if !row.get::<_, bool>(13).map_err(|_| Error::storage())? {
        return Err(Error::forbidden());
    }
    let bound = BoundKey::read(row, 14).map_err(|_| Error::storage())?;
    if !bound.current_at(now()) {
        return Err(Error::forbidden());
    }
    if bound.key.identity_id != meta.actor.identity_id
        || bound.key.device_id != device.id
        || bound.kind != device.kind
        || bound.platform != device.platform
    {
        return Err(Error::forbidden());
    }
    Ok(bound.key)
}

#[derive(Clone)]
struct BoundKey {
    key: PeerSigningKey,
    issued_at: i64,
    expires_at: i64,
    kind: String,
    platform: String,
}

fn current_key(c: &Connection, lookup: [&str; 4]) -> Result<BoundKey> {
    let bound = c.prepare_cached(
            "SELECT k.identity_id,k.device_id,k.algorithm,k.public_key,k.not_before,k.expires_at,
                    cr.issued_at,cr.expires_at,d.kind,d.platform
             FROM peer_signing_keys k
             JOIN issued_signing_bindings b ON b.key_id=k.key_id
             JOIN credentials cr ON cr.id=b.credential_id AND cr.identity_id=k.identity_id
             JOIN identities i ON i.id=k.identity_id AND i.tenant_id=k.tenant_id
             JOIN devices d ON d.id=k.device_id AND d.identity_id=k.identity_id AND d.tenant_id=k.tenant_id
             WHERE b.credential_id=?1 AND k.tenant_id=?2 AND k.key_id=?3 AND k.algorithm=?4
               AND i.revoked=0 AND d.revoked=0 AND k.revoked=0 AND cr.revoked=0
               AND NOT EXISTS(SELECT 1 FROM client_enrollments e WHERE e.credential_id=?1 AND e.key_id!=?3)",
        )
        .and_then(|mut statement| statement.query_row(lookup, |row| BoundKey::read(row, 0)))
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)?;
    bound
        .current_at(now())
        .then_some(bound)
        .ok_or_else(Error::forbidden)
}

impl BoundKey {
    fn read(row: &rusqlite::Row<'_>, start: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            key: PeerSigningKey {
                identity_id: row.get(start)?,
                device_id: row.get(start + 1)?,
                algorithm: decode_algorithm(row.get(start + 2)?)?,
                public_key: row.get(start + 3)?,
                not_before: row.get(start + 4)?,
                expires_at: row.get(start + 5)?,
            },
            issued_at: row.get(start + 6)?,
            expires_at: row.get(start + 7)?,
            kind: row.get(start + 8)?,
            platform: row.get(start + 9)?,
        })
    }

    fn current_at(&self, at: i64) -> bool {
        self.key.not_before <= at
            && self.key.expires_at > at
            && self.issued_at > 0
            && self.issued_at <= at
            && self.expires_at > at
    }
}

#[test]
fn the_bound_key_is_valid_only_for_the_intersection_of_both_intervals() {
    let mut row = BoundKey {
        key: PeerSigningKey {
            identity_id: "actor".into(),
            device_id: "device".into(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: vec![0; 32],
            not_before: 3,
            expires_at: 10,
        },
        issued_at: 2,
        expires_at: 11,
        kind: "desktop".into(),
        platform: "fixture".into(),
    };
    assert!(!row.current_at(2) && row.current_at(3));
    assert!(row.current_at(9) && !row.current_at(10));
    row.issued_at = 4;
    row.expires_at = 9;
    assert!(!row.current_at(3) && row.current_at(4));
    assert!(row.current_at(8) && !row.current_at(9));
    for invalid in [0, -1] {
        row.issued_at = invalid;
        assert!(!row.current_at(5));
    }
}

/// Installed public verification material. The generation includes the
/// binding, device, credential and key. Timestamps remain live conditions.
pub(crate) struct SigningGrant {
    bound: BoundKey,
    proof: crate::RuntimeCredentialWitness,
}
impl SigningGrant {
    pub(crate) fn witness(&self) -> crate::RuntimeCredentialWitness {
        self.proof.clone()
    }

    pub(crate) fn authorize(
        &self,
        meta: &CredentialMetadata,
        id: &str,
        algorithm: &str,
        device: Option<&crate::PeerDeviceClaim>,
    ) -> Result<PeerSigningKey> {
        let key = &self.bound.key;
        if !self.proof.current()
            || !self.bound.current_at(now())
            || meta.actor.identity_id != key.identity_id
            || key.algorithm.as_str() != algorithm
            || self.bound.issued_at != meta.issued_at
            || self.bound.expires_at != meta.actor.expires_at
            || device.is_some_and(|d| {
                d.id != key.device_id
                    || d.kind != self.bound.kind
                    || d.platform != self.bound.platform
            })
            || meta.enrollment.as_ref().is_some_and(|e| {
                e.key_id != id || e.device_id != key.device_id || e.identity_id != key.identity_id
            })
        {
            return Err(Error::forbidden());
        }
        Ok(key.clone())
    }
}
type Keys = std::collections::HashMap<String, SigningGrant>;
/// Rebuild a completed enrollment during activation or after a provisioning
/// change. Its old admission witness may already be withdrawn. Requalify
/// against the current Device, credential binding and key in the ordered fold.
pub(crate) fn enrollment_key(
    directory: &crate::provisioning::resources::Directory,
    actor: &Actor,
    tenant: &str,
    id: &str,
    algorithm: SigningAlgorithm,
) -> Result<PeerSigningKey> {
    let key = directory
        .keys_for(&actor.credential_id)?
        .into_iter()
        .find(|key| key.id == id)
        .ok_or_else(Error::forbidden)?;
    let at = now();
    if key.device.identity != actor.identity_id
        || key.device.tenant != tenant
        || key.algorithm != algorithm
        || key.not_before > at
        || key.expires <= at
        || actor.expires_at <= at
    {
        return Err(Error::forbidden());
    }
    Ok(PeerSigningKey {
        identity_id: key.device.identity,
        device_id: key.device.spec.id,
        algorithm: key.algorithm,
        public_key: key.public_key,
        not_before: key.not_before,
        expires_at: key.expires,
    })
}

/// One credential can carry an enrolled key and an independent administrator
/// binding. A duplicate logical key is a crossed provisioning decision.
pub(crate) fn attach_issued(
    keys: &mut Keys,
    owner: &std::sync::Arc<crate::InstallationOwnership>,
    meta: &CredentialMetadata,
    directory: &crate::provisioning::resources::Directory,
) -> Result<()> {
    for key in directory.keys_for(&meta.actor.credential_id)? {
        if key.device.identity != meta.actor.identity_id || key.device.tenant != meta.tenant_id {
            return Err(Error::storage());
        }
        if meta
            .enrollment
            .as_ref()
            .is_some_and(|e| e.device_id != key.device.spec.id || e.key_id != key.id)
        {
            continue;
        }
        let proof = crate::peer_authority::credential_witness::issued_key(
            owner,
            &meta.actor.credential_id,
            &key.id,
            &key.device.spec.id,
            &meta.actor.identity_id,
            meta.actor.expires_at.min(key.expires),
        )?;
        let bound = BoundKey {
            key: PeerSigningKey {
                identity_id: key.device.identity,
                device_id: key.device.spec.id,
                algorithm: key.algorithm,
                public_key: key.public_key,
                not_before: key.not_before,
                expires_at: key.expires,
            },
            issued_at: meta.issued_at,
            expires_at: meta.actor.expires_at,
            kind: key.device.spec.kind,
            platform: key.device.spec.platform,
        };
        if keys.insert(key.id, SigningGrant { bound, proof }).is_some() {
            return Err(Error::storage());
        }
    }
    Ok(())
}
