//! Signed admission reads one current row per credential, including the
//! enrollment key and delegated-issuer presence. If a child exists, validate
//! it before releasing the row, inside the same SQLite snapshot.
use super::*;

macro_rules! query {
    ($column:literal) => {
        query!($column, "", "")
    };
    ($column:literal, $fields:literal, $joins:literal) => {
        concat!("SELECT c.id,c.identity_id,c.operations,c.recipients,c.expires_at,
                    c.issued_at,i.tenant_id,n.id,i.durable_tenant_k,i.durable_principal_k,
                    e.id,EXISTS(SELECT 1 FROM user_delegations d WHERE d.credential_id=c.id), e.credential_id IS NOT NULL", $fields, "
                 FROM credentials c
                 JOIN identities i ON i.id=c.identity_id
                 LEFT JOIN client_enrollments e ON e.credential_id=c.id", $joins, "
                 CROSS JOIN installation n
                 WHERE c.revoked=0 AND i.revoked=0 AND n.singleton=1 AND c.",$column,"=?1")
    }
}

/// Read only this credential's exact signing key. Preserve the credential
/// row when the binding is absent or revoked so missing credentials still
/// fail authentication and invalid keys still fail authorization.
pub(crate) fn signed_credential(
    c: &Connection,
    credential_id: &str,
    previous: Option<&CredentialMetadata>,
    device: &crate::PeerDeviceClaim,
    key_id: &str,
    algorithm: &str,
) -> Result<(CredentialMetadata, PeerSigningKey)> {
    const SQL: &str = query!(
        "id",
        ", d.id IS NOT NULL,
           k.identity_id,k.device_id,k.algorithm,k.public_key,k.not_before,k.expires_at,
           c.issued_at,c.expires_at,d.kind,d.platform",
        "
         LEFT JOIN credential_signing_keys b ON b.credential_id=c.id AND b.key_id=?2
         LEFT JOIN peer_signing_keys k ON k.key_id=b.key_id AND k.identity_id=c.identity_id
              AND k.tenant_id=i.tenant_id AND k.algorithm=?3 AND k.revoked=0
              AND NOT EXISTS(SELECT 1 FROM client_enrollments x WHERE x.credential_id=c.id AND x.key_id!=?2)
         LEFT JOIN devices d ON d.id=k.device_id AND d.identity_id=k.identity_id
              AND d.tenant_id=k.tenant_id AND d.revoked=0"
    );
    let mut statement = c.prepare_cached(SQL).map_err(|_| Error::storage())?;
    let mut rows = statement
        .query(params![credential_id, key_id, algorithm])
        .map_err(|_| Error::storage())?;
    let row = rows
        .next()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::unauthorized)?;
    let meta = metadata(c, row)?;
    if previous.is_some_and(|prior| {
        prior.actor.identity_id != meta.actor.identity_id
            || prior.tenant_id != meta.tenant_id
            || prior.installation_id != meta.installation_id
    }) {
        return Err(Error::forbidden());
    }
    let key = signing::signed_device_key(row, &meta, device, key_id)?;
    Ok((meta, key))
}

pub(crate) fn credential_metadata(
    c: &Connection,
    credential_id: &str,
) -> Result<CredentialMetadata> {
    read(c, query!("id"), credential_id)
}
pub(crate) fn metadata_for_verifier(c: &Connection, digest: &str) -> Result<CredentialMetadata> {
    read(c, query!("verifier"), digest)
}
fn read(c: &Connection, sql: &str, key: &str) -> Result<CredentialMetadata> {
    let mut statement = c.prepare_cached(sql).map_err(|_| Error::storage())?;
    let mut rows = statement.query([key]).map_err(|_| Error::storage())?;
    let row = rows
        .next()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::unauthorized)?;
    metadata(c, row)
}

fn metadata(c: &Connection, row: &rusqlite::Row<'_>) -> Result<CredentialMetadata> {
    let at = now();
    let actor = crate::identity::lookup::actor(row, at)?;
    let issued_at: i64 = row.get(5).map_err(|_| Error::storage())?;
    if issued_at <= 0 || issued_at > at || issued_at >= actor.expires_at {
        return Err(Error::unauthorized());
    }
    let durable_keys = row
        .get::<_, Option<i64>>(8)
        .map_err(|_| Error::storage())?
        .zip(row.get(9).map_err(|_| Error::storage())?);
    let user_authorization = if row.get::<_, bool>(11).map_err(|_| Error::storage())? {
        Some(crate::user_delegation::revalidate(c, &actor, at)?.ok_or_else(Error::unauthorized)?)
    } else {
        None
    };
    let enrollment = if row.get::<_, bool>(12).map_err(|_| Error::storage())? {
        Some(crate::enrollment::binding_by_id(
            c,
            row.get(10).map_err(|_| Error::storage())?,
        )?)
    } else {
        None
    };
    Ok(CredentialMetadata {
        actor,
        tenant_id: row.get(6).map_err(|_| Error::storage())?,
        installation_id: row.get(7).map_err(|_| Error::storage())?,
        issued_at,
        durable_keys,
        user_authorization,
        enrollment: enrollment.map(Box::new),
    })
}
