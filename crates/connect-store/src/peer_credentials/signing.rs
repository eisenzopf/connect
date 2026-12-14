//! Load the positive key/Device row once. Enrollment, caller-supplied
//! fields and all clock bounds must still match on each use.
use super::*;

pub(crate) fn peer_signing_key(
    c: &Connection,
    credential_id: &str,
    tenant: &str,
    key_id: &str,
    algorithm: &str,
) -> Result<PeerSigningKey> {
    let key = [credential_id, tenant, key_id, algorithm];
    let different: bool = crate::authority_facts::read(c, "other-key", &key, || {
        c.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM client_enrollments WHERE credential_id=?1 AND key_id!=?2)",
        )
        .and_then(|mut statement| statement.query_row(params![credential_id, key_id], |r| r.get(0)))
        .map_err(|_| Error::storage())
    })?;
    if different {
        return Err(Error::forbidden());
    }
    Ok(current_key(c, key)?.key)
}

/// Only for a fresh signed Session admission. The caller obtains metadata
/// in the same read and repeats both checks under the authority guard.
/// The enrollment lookup is unique by credential and checks its stored
/// key ID against the signed enrollment before issuing this binding.
pub(crate) fn session_offer_key(
    c: &Connection,
    meta: &CredentialMetadata,
    device: &crate::PeerDeviceClaim,
    key_id: &str,
    algorithm: &str,
) -> Result<PeerSigningKey> {
    if meta.enrollment.as_ref().is_some_and(|enrollment| {
        enrollment.key_id != key_id
            || enrollment.identity_id != meta.actor.identity_id
            || enrollment.device_id != device.id
    }) {
        return Err(Error::forbidden());
    }
    let bound = current_key(
        c,
        [
            &meta.actor.credential_id,
            &meta.tenant_id,
            key_id,
            algorithm,
        ],
    )?;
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
    let bound = crate::authority_facts::read(c, "signing-key", &lookup, || {
        c.prepare_cached(
            "SELECT k.identity_id,k.device_id,k.algorithm,k.public_key,k.not_before,k.expires_at,
                    cr.issued_at,cr.expires_at,d.kind,d.platform
             FROM peer_signing_keys k
             JOIN credential_signing_keys b ON b.key_id=k.key_id
             JOIN credentials cr ON cr.id=b.credential_id AND cr.identity_id=k.identity_id
             JOIN identities i ON i.id=k.identity_id AND i.tenant_id=k.tenant_id
             JOIN devices d ON d.id=k.device_id AND d.identity_id=k.identity_id AND d.tenant_id=k.tenant_id
             WHERE b.credential_id=?1 AND k.tenant_id=?2 AND k.key_id=?3 AND k.algorithm=?4
               AND i.revoked=0 AND d.revoked=0 AND k.revoked=0 AND cr.revoked=0",
        )
        .and_then(|mut statement| {
            statement.query_row(lookup, |r| {
                Ok(BoundKey {
                    key: PeerSigningKey {
                        identity_id: r.get(0)?,
                        device_id: r.get(1)?,
                        algorithm: decode_algorithm(r.get(2)?)?,
                        public_key: r.get(3)?,
                        not_before: r.get(4)?,
                        expires_at: r.get(5)?,
                    },
                    issued_at: r.get(6)?,
                    expires_at: r.get(7)?,
                    kind: r.get(8)?,
                    platform: r.get(9)?,
                })
            })
        })
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)
    })?;
    bound
        .current_at(now())
        .then_some(bound)
        .ok_or_else(Error::forbidden)
}

impl BoundKey {
    fn current_at(&self, at: i64) -> bool {
        self.key.not_before <= at
            && self.key.expires_at > at
            && self.issued_at > 0
            && self.issued_at <= at
            && self.expires_at > at
    }
}

#[test]
fn the_cached_row_is_valid_only_for_the_intersection_of_both_intervals() {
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
