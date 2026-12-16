//! Reserve aliases and addresses under a scoped writer. A failed claim
//! must not try to bind authority for the current owner of that resource.
use super::{conflict, endpoint, identity, require_identity, storage, Actor};
use connect_protocol::{
    provisioning::{IdentityKind, ProvisioningCommand, ProvisioningOutcome},
    Error, Result,
};
use rusqlite::{params, Connection, OptionalExtension};

pub(super) fn insert_identity(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    alias: &str,
    kind: &IdentityKind,
    display_name: Option<&str>,
) -> Result<ProvisioningOutcome> {
    // The selected ID is generated inside this transaction, not supplied
    // by an untrusted client or silently adopted from an existing alias.
    let id = format!("id_{}", uuid::Uuid::new_v4());
    // Scoped administrators cannot manufacture a recipient outside their
    // permitted recipient set; new-identity provisioning needs wildcard.
    if !actor.permits_recipient(&id) {
        return Err(Error::forbidden());
    }
    // A plain INSERT into an occupied alias would ask the
    // writer guard for authority over the existing identity. We
    // never replace it. Decide the conflict inside this INSERT.
    let inserted = c
        .execute(
            "INSERT INTO main.identities(id,alias,capabilities,tenant_id,kind,display_name)
         SELECT ?1,?2,'[\"messaging\"]',?3,?4,?5
         WHERE NOT EXISTS(SELECT 1 FROM identities WHERE alias=?2)",
            params![id, alias, tenant, kind.as_str(), display_name],
        )
        .map_err(storage)?;
    if inserted == 0 {
        return Err(conflict());
    }
    identity(c, &id)
}

/// Insert a new Endpoint with a server-reserved ID, sharing ordinary validation.
/// Caller must normalize the command and own the target's authority fence.
pub(crate) fn insert_endpoint(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    command: &ProvisioningCommand,
    id: &str,
) -> Result<ProvisioningOutcome> {
    connect_protocol::transitions::id(id)?;
    let ProvisioningCommand::Endpoint {
        identity_id,
        device,
        transport,
        address,
        capabilities,
        secret_ref,
        ..
    } = command
    else {
        return Err(Error::forbidden());
    };
    require_identity(c, actor, tenant, identity_id, true)?;
    let previous: Option<(String, String, String, bool)> = c
        .query_row(
            "SELECT identity_id,kind,platform,revoked FROM devices WHERE id=?1",
            [&device.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    if let Some((owner, kind, platform, revoked)) = previous {
        if owner != *identity_id || kind != device.kind || platform != device.platform || revoked {
            return Err(conflict());
        }
    } else {
        c.execute(
            "INSERT INTO devices(id,identity_id,tenant_id,kind,platform) VALUES(?1,?2,?3,?4,?5)",
            params![device.id, identity_id, tenant, device.kind, device.platform],
        )
        .map_err(storage)?;
    }
    // Match endpoints_address_claim exactly. A duplicate is a conflict,
    // with no attempted write under the existing owner's authority. The
    // surrounding transaction rolls back any device newly inserted above.
    let inserted = c.execute(
        "INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,capabilities_json,secret_ref,route_owner_id)
         SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9
         WHERE NOT EXISTS(SELECT 1 FROM endpoints WHERE tenant_id=?3 AND transport=?5
             AND lower(address)=lower(?6) AND verification_state!='revoked')",
        params![
            id, identity_id, tenant, device.id, transport.as_str(), address,
            serde_json::to_string(capabilities).map_err(|_| Error::storage())?,
            secret_ref, actor.identity_id,
        ],
    ).map_err(storage)?;
    if inserted == 0 {
        return Err(conflict());
    }
    endpoint(c, id)
}
