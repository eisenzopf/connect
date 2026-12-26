//! Current-authority administrative provisioning, serialized with durable receipts.
mod claims;
#[cfg(test)]
pub(crate) mod endpoint_fixture;
pub(crate) mod journal;
pub(crate) mod resources;
use crate::{identity::actor_from_connection, now, Actor, Store};
pub(crate) use claims::insert_endpoint;
use connect_protocol::{provisioning::*, Error, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};

fn conflict() -> Error {
    Error::new(
        "conflict",
        "Provisioning intent or ownership conflicts with current state",
    )
}
// Canonicalize explicitly so another dependency enabling preserve_order on
// serde_json cannot change operation identity. RFC 8785 also covers validated metadata.
pub(crate) fn canonical_json(value: &serde_json::Value) -> Result<String> {
    serde_jcs::to_string(value).map_err(|_| Error::storage())
}

fn storage(error: rusqlite::Error) -> Error {
    match error {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            conflict()
        }
        _ => Error::storage(),
    }
}
fn identity_tenant(c: &Connection, identity: &str, active: bool) -> Result<String> {
    let person = crate::identity::directory::lookup(c, identity)?;
    if active && person.revoked {
        return Err(Error::forbidden());
    }
    Ok(person.tenant_id)
}
pub(crate) fn require_identity(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    id: &str,
    active: bool,
) -> Result<()> {
    if !actor.permits_recipient(id) || identity_tenant(c, id, active)? != tenant {
        return Err(Error::forbidden());
    }
    Ok(())
}
fn endpoint(c: &Connection, id: &str) -> Result<ProvisioningOutcome> {
    if let Some(value) = resources::outcome(c, "endpoint", id)? {
        return Ok(value);
    }
    let row: (String,String,String,String,String,u64) = c.query_row("SELECT identity_id,device_id,transport,capabilities_json,verification_state,revision FROM endpoints WHERE id=?1", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))
        .optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
    Ok(ProvisioningOutcome::Endpoint {
        endpoint_id: id.into(),
        identity_id: row.0,
        device_id: row.1,
        transport: serde_json::from_value(serde_json::Value::String(row.2))
            .map_err(|_| Error::storage())?,
        capabilities: serde_json::from_str(&row.3).map_err(|_| Error::storage())?,
        verification_state: row.4,
        revision: row.5,
    })
}
fn identity(c: &Connection, id: &str) -> Result<ProvisioningOutcome> {
    crate::identity::directory::lookup(c, id)?.outcome()
}
fn credential(c: &Connection, id: &str) -> Result<ProvisioningOutcome> {
    if let Some(g) = crate::identity::grants::find(c, id)? {
        return Ok(ProvisioningOutcome::Credential {
            credential_id: g.id.clone(),
            identity_id: g.identity.clone(),
            expires_at: g.expires,
            revoked: g.revoked,
        });
    }
    c.query_row(
        "SELECT identity_id,expires_at,revoked FROM credentials WHERE id=?1",
        [id],
        |row| {
            Ok(ProvisioningOutcome::Credential {
                credential_id: id.into(),
                identity_id: row.get(0)?,
                expires_at: row.get(1)?,
                revoked: row.get(2)?,
            })
        },
    )
    .optional()
    .map_err(|_| Error::storage())?
    .ok_or_else(Error::forbidden)
}
fn authorize_outcome(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    value: ProvisioningOutcome,
) -> Result<ProvisioningOutcome> {
    let id = match &value {
        ProvisioningOutcome::Identity { identity_id, .. }
        | ProvisioningOutcome::RecordReadRole { identity_id, .. }
        | ProvisioningOutcome::Credential { identity_id, .. }
        | ProvisioningOutcome::SigningKey { identity_id, .. }
        | ProvisioningOutcome::Device { identity_id, .. }
        | ProvisioningOutcome::Endpoint { identity_id, .. }
        | ProvisioningOutcome::Participant { identity_id, .. } => identity_id,
    };
    require_identity(c, actor, tenant, id, false)?;
    match value {
        ProvisioningOutcome::RecordReadRole { identity_id, .. } => {
            crate::records::roles::outcome(c, &identity_id)
        }
        ProvisioningOutcome::Credential {
            credential_id,
            identity_id,
            ..
        } => {
            let current = credential(c, &credential_id)?;
            if !matches!(&current, ProvisioningOutcome::Credential { identity_id: owner, .. } if owner == &identity_id)
            {
                return Err(Error::forbidden());
            }
            Ok(current)
        }
        ProvisioningOutcome::SigningKey { key_id, .. } => {
            crate::peer_credentials::key_outcome(c, &key_id)
        }
        ProvisioningOutcome::Device { device_id, .. } => {
            crate::peer_credentials::device_outcome(c, &device_id)
        }
        ProvisioningOutcome::Identity { identity_id, .. } => identity(c, &identity_id),
        ProvisioningOutcome::Endpoint { endpoint_id, .. } => endpoint(c, &endpoint_id),
        ProvisioningOutcome::Participant {
            participant_id,
            conversation_id,
            identity_id,
            membership_epoch,
        } => {
            let current = crate::audience::member(c, &identity_id, &conversation_id, true)?;
            if current.participant_id != participant_id
                || current.membership_epoch != membership_epoch
            {
                return Err(Error::forbidden());
            }
            Ok(ProvisioningOutcome::Participant {
                participant_id,
                conversation_id,
                identity_id,
                membership_epoch,
            })
        }
    }
}
impl Store {
    /// No network calls or plaintext secrets. Same current principal/operation
    /// and canonical intent returns the existing resource without duplicating it.
    /// Administration never implicitly grants the operator content access.
    pub fn execute_provisioning(
        &self,
        credential_id: &str,
        command: ProvisioningCommand,
    ) -> Result<ProvisioningOutcome> {
        self.provisioning_with_authority(credential_id, command, None)
    }
    /// Fixture callers rotate keys by the installed revision. Resolve it
    /// under current administrator scope, including journal-issued keys.
    #[cfg(feature = "test-support")]
    pub fn signing_key_revision_for_test(&self, credential_id: &str, key_id: &str) -> Result<u64> {
        let c = self.connection()?;
        let actor = actor_from_connection(&c, credential_id)?;
        actor.require("admin")?;
        let tenant = identity_tenant(&c, &actor.identity_id, true)?;
        let ProvisioningOutcome::SigningKey {
            identity_id,
            revision,
            revoked: false,
            ..
        } = crate::peer_credentials::key_outcome(&c, key_id)?
        else {
            return Err(Error::forbidden());
        };
        require_identity(&c, &actor, &tenant, &identity_id, false)?;
        Ok(revision)
    }

    /// Protected composition retains one sufficient write proof through delivery.
    /// The proof never replaces current administrator, owner or intent checks.
    pub fn execute_provisioning_with_authority(
        &self,
        credential_id: &str,
        command: ProvisioningCommand,
        held: &std::sync::Arc<crate::AuthorityGuardSet>,
    ) -> Result<ProvisioningOutcome> {
        self.provisioning_with_authority(credential_id, command, Some(held))
    }
    fn provisioning_with_authority(
        &self,
        credential_id: &str,
        mut command: ProvisioningCommand,
        held: Option<&std::sync::Arc<crate::AuthorityGuardSet>>,
    ) -> Result<ProvisioningOutcome> {
        command.normalize()?;
        let _authority = self.provisioning_authority(credential_id, &command, held)?;
        let mut connection = self.connection()?;
        connection.bind_available_mutation_authority(self, &_authority)?;
        // Reserve addresses across identity fences until publication. Acquire
        // before the SQL writer and release after the private fact is visible.
        let installed = crate::operations::application::installed(&connection);
        if installed.is_none() {
            crate::identity::directory::require_unmounted(&connection)?;
        }
        let _claims = installed
            .as_ref()
            .map(|i| i.resources.writer.lock())
            .transpose()
            .map_err(|_| Error::storage())?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential_id)?;
        actor.require("admin")?;
        let tenant = identity_tenant(&tx, &actor.identity_id, true)?;
        command.normalize()?;
        crate::operations::reject_control_id(&tx, &actor, command.operation_id())?;
        // This typed contract contains strings, arrays and safe integers only.
        let mut intent = serde_json::to_value(&command).map_err(|_| Error::storage())?;
        intent
            .as_object_mut()
            .ok_or_else(Error::storage)?
            .remove("operation_id");
        let intent = canonical_json(&intent)?;
        let digest = hex::encode(Sha256::digest(intent.as_bytes()));
        if let Some(value) = journal::replay(&tx, &actor, &tenant, &command, &digest)? {
            return Ok(value);
        }
        let legacy = installed
            .as_ref()
            .map(|i| {
                i.resources
                    .legacy_admin(&tenant, &actor.identity_id, command.operation_id())
            })
            .transpose()?
            .unwrap_or(true);
        let saved: Option<(String, String, Option<String>, bool)> = if legacy {
            tx.query_row("SELECT digest,command_type,result_json,tombstoned FROM operations WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3",params![tenant,actor.identity_id,command.operation_id()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))
            .optional().map_err(|_|Error::storage())?
        } else {
            None
        };
        if let Some((old_digest, kind, result, tombstoned)) = saved {
            if old_digest != digest || kind != command.command_type() {
                return Err(conflict());
            }
            if tombstoned {
                return Err(Error::new("gone", "Provisioning receipt has expired"));
            }
            let result = result.ok_or_else(conflict)?;
            let value = serde_json::from_str(&result).map_err(|_| Error::storage())?;
            return authorize_outcome(&tx, &actor, &tenant, value);
        }
        crate::authority_facts::require_session_writer(&tx)?;
        if !crate::tasks::budget::receipts(&tx, self.limits.operation_receipts, 1)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Durable request receipt capacity exceeded",
            ));
        }
        let resource = installed
            .as_ref()
            .map(|i| i.resources.prepare(&tx, self, &actor, &tenant, &command))
            .transpose()?
            .flatten();
        let person = if let (
            Some(installed),
            ProvisioningCommand::Identity {
                alias,
                kind,
                display_name,
                ..
            },
        ) = (&installed, &command)
        {
            let id = format!("id_{}", uuid::Uuid::new_v4());
            if !actor.permits_recipient(&id) {
                return Err(Error::forbidden());
            }
            Some(installed.identities.create(
                &id,
                alias,
                &tenant,
                kind.as_str(),
                display_name.clone(),
            )?)
        } else {
            None
        };
        let outcome = match (&resource, &person) {
            (Some(r), None) => r.outcome(),
            (None, Some(person)) => person.outcome()?,
            (None, None) => apply(&tx, &actor, &tenant, &command, self)?,
            _ => return Err(Error::storage()),
        };
        if installed.is_some() {
            use crate::identity::direct::Directory;
            let verifying = match (&command, &outcome) {
                (
                    ProvisioningCommand::VerifyEndpoint { endpoint_id, .. },
                    ProvisioningOutcome::Endpoint { identity_id, .. },
                ) => Directory::verifying_endpoint(&tx, identity_id, endpoint_id)?,
                (ProvisioningCommand::VerifyEndpoint { .. }, _) => return Err(Error::storage()),
                _ => Default::default(),
            };
            journal::commit(
                self, tx, &actor, &tenant, &command, &digest, &outcome, resource, person,
            )?;
            match &command {
                ProvisioningCommand::VerifyEndpoint { endpoint_id, .. } => {
                    Directory::verified_endpoint(&connection, endpoint_id, verifying)?
                }
                ProvisioningCommand::SigningKey {
                    identity_id,
                    credential_id,
                    ..
                } => Directory::bound_signing_key(&connection, identity_id, credential_id)?,
                ProvisioningCommand::RevokeCredential { credential_id, .. } => {
                    crate::identity::direct::Directory::retire(&connection, credential_id)?
                }
                ProvisioningCommand::RevokeIdentity { identity_id, .. } => {
                    crate::identity::direct::Directory::retire_subject(&connection, identity_id)?
                }
                _ => {}
            }
            return Ok(outcome);
        }
        crate::operations::namespace::insert!(
            tx,
            "digest,command_type,intent_json,state,result_json,created_at,updated_at",
            "?5,?6,?7,'completed',?8,?9,?9",
            params![
                format!("opr_{}", uuid::Uuid::new_v4()),
                tenant,
                actor.identity_id,
                command.operation_id(),
                digest,
                command.command_type(),
                intent,
                serde_json::to_string(&outcome).map_err(|_| Error::storage())?,
                now()
            ],
            storage,
        )?;
        // The transaction may intentionally revoke its own administrator.
        // External policy edits are fenced; recheck the unfenced clock only.
        if actor.expires_at <= now() {
            return Err(Error::unauthorized());
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(outcome)
    }
}
fn apply(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    command: &ProvisioningCommand,
    store: &Store,
) -> Result<ProvisioningOutcome> {
    match command {
        ProvisioningCommand::RecordReadRole {
            identity_id,
            role,
            private_sources,
            active,
            expected_revision,
            ..
        } => {
            require_identity(c, actor, tenant, identity_id, true)?;
            crate::records::roles::configure(
                c,
                identity_id,
                tenant,
                role,
                *private_sources,
                *active,
                *expected_revision,
            )
        }
        ProvisioningCommand::RevokeCredential { credential_id, .. } => {
            let ProvisioningOutcome::Credential {
                identity_id,
                expires_at,
                revoked,
                ..
            } = credential(c, credential_id)?
            else {
                return Err(Error::storage());
            };
            require_identity(c, actor, tenant, &identity_id, false)?;
            if crate::operations::application::installed(c).is_some() {
                if !revoked {
                    store
                        .authority_writer_boundary
                        .stage_credential_revoke(credential_id)?;
                }
                return Ok(ProvisioningOutcome::Credential {
                    credential_id: credential_id.clone(),
                    identity_id,
                    expires_at,
                    revoked: true,
                });
            }
            // Admission already owns the target Identity writer. Reentering the
            // older Store::revoke helper would deadlock this owned composition.
            c.execute(
                "UPDATE credentials SET revoked=1 WHERE id=?1",
                [credential_id],
            )
            .map_err(|_| Error::storage())?;
            credential(c, credential_id)
        }
        ProvisioningCommand::SigningKey { .. }
        | ProvisioningCommand::RevokeSigningKey { .. }
        | ProvisioningCommand::RevokeDevice { .. } => crate::peer_credentials::apply_with_binding(
            c,
            actor,
            tenant,
            command,
            crate::operations::application::installed(c).is_some(),
        ),
        ProvisioningCommand::Identity {
            alias,
            kind,
            display_name,
            ..
        } => claims::insert_identity(c, actor, tenant, alias, kind, display_name.as_deref()),
        ProvisioningCommand::Participant {
            conversation_id,
            identity_id,
            role,
            ..
        } => {
            require_identity(c, actor, tenant, identity_id, true)?;
            let room = crate::membership::journal::room(c, conversation_id)?;
            let permitted = !room.closed && room.tenant == tenant;
            if !permitted || crate::session_media::fenced(c, conversation_id)? {
                return Err(Error::forbidden());
            }
            let count = if let Some(rows) = crate::membership::journal::active(c, conversation_id)?
            {
                rows.len() as u64
            } else {
                c.query_row("SELECT COUNT(*) FROM participants p JOIN identities i ON i.id=p.identity_id WHERE p.conversation_id=?1 AND p.active=1 AND i.revoked=0",[conversation_id],|r|r.get::<_,u64>(0)).map_err(storage)?
            };
            if count >= store.limits.participants as u64 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Conversation participant capacity exceeded",
                ));
            }
            let id = format!("part_{}", uuid::Uuid::new_v4());
            let exists:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM participants WHERE conversation_id=?1 AND identity_id=?2)",
                params![conversation_id,identity_id],|r|r.get(0)).map_err(storage)?;
            if exists {
                return Err(conflict());
            }
            Ok(ProvisioningOutcome::Participant {
                participant_id: id,
                conversation_id: conversation_id.clone(),
                identity_id: identity_id.clone(),
                membership_epoch: 1,
            })
        }
        ProvisioningCommand::Endpoint { .. } => insert_endpoint(
            c,
            actor,
            tenant,
            command,
            &format!("ep_{}", uuid::Uuid::new_v4()),
        ),
        ProvisioningCommand::VerifyEndpoint {
            endpoint_id,
            expected_revision,
            evidence_ref,
            ..
        } => {
            authorize_endpoint(c, actor, tenant, endpoint_id)?;
            let changed=c.execute("UPDATE endpoints SET verification_state='verified',verification_evidence=?2,verified_at=?3,revision=revision+1 WHERE id=?1 AND revision=?4 AND verification_state!='revoked' AND EXISTS(SELECT 1 FROM identities i WHERE i.id=endpoints.identity_id AND i.revoked=0) AND EXISTS(SELECT 1 FROM devices d WHERE d.id=endpoints.device_id AND d.revoked=0)",params![endpoint_id,evidence_ref,now(),expected_revision]).map_err(storage)?;
            if changed != 1 {
                return Err(conflict());
            }
            endpoint(c, endpoint_id)
        }
        ProvisioningCommand::RevokeEndpoint {
            endpoint_id,
            expected_revision,
            ..
        } => {
            authorize_endpoint(c, actor, tenant, endpoint_id)?;
            let changed=c.execute("UPDATE endpoints SET verification_state='revoked',secret_ref=NULL,revision=revision+1 WHERE id=?1 AND revision=?2",params![endpoint_id,expected_revision]).map_err(storage)?;
            if changed != 1 {
                return Err(conflict());
            }
            endpoint(c, endpoint_id)
        }
        ProvisioningCommand::RevokeIdentity {
            identity_id,
            expected_revision,
            ..
        } => {
            require_identity(c, actor, tenant, identity_id, false)?;
            if crate::operations::application::installed(c).is_some() {
                let ProvisioningOutcome::Identity {
                    alias,
                    identity_kind,
                    revision,
                    revoked,
                    ..
                } = identity(c, identity_id)?
                else {
                    return Err(Error::storage());
                };
                if revoked || revision != *expected_revision {
                    return Err(conflict());
                }
                store
                    .authority_writer_boundary
                    .stage_provisioning("identity", identity_id)?;
                return Ok(ProvisioningOutcome::Identity {
                    identity_id: identity_id.clone(),
                    alias,
                    identity_kind,
                    revision: revision.checked_add(1).ok_or_else(conflict)?,
                    revoked: true,
                });
            }
            Err(Error::storage())
        }
    }
}
fn authorize_endpoint(c: &Connection, actor: &Actor, tenant: &str, id: &str) -> Result<()> {
    let owner: Option<String> = c
        .query_row(
            "SELECT identity_id FROM endpoints WHERE id=?1 AND tenant_id=?2",
            params![id, tenant],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    require_identity(
        c,
        actor,
        tenant,
        &owner.ok_or_else(Error::forbidden)?,
        false,
    )
}

/// Common operation status uses the exact existing provisioning replay policy.
pub(crate) fn ledger_result(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    value: serde_json::Value,
) -> Result<serde_json::Value> {
    actor.require("admin")?;
    let value = serde_json::from_value(value).map_err(|_| Error::storage())?;
    serde_json::to_value(authorize_outcome(c, actor, tenant, value)?).map_err(|_| Error::storage())
}

/// Import parents produced by an earlier installation. This test setup
/// cannot run after mounting, or create live work for an unbound command.
#[cfg(any(test, feature = "test-support"))]
impl Store {
    #[doc(hidden)]
    pub fn import_provisioning_for_test(
        &self,
        credential_id: &str,
        mut command: ProvisioningCommand,
    ) -> Result<ProvisioningOutcome> {
        assert!(!self.has_session_journal());
        command.normalize()?;
        let held = self.provisioning_authority(credential_id, &command, None)?;
        let mut connection = self.connection()?;
        connection.bind_available_mutation_authority(self, &held)?;
        crate::identity::directory::require_unmounted(&connection)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential_id)?;
        actor.require("admin")?;
        let tenant = identity_tenant(&tx, &actor.identity_id, true)?;
        let mut intent = serde_json::to_value(&command).map_err(|_| Error::storage())?;
        intent
            .as_object_mut()
            .ok_or_else(Error::storage)?
            .remove("operation_id");
        let intent = canonical_json(&intent)?;
        let digest = hex::encode(Sha256::digest(intent.as_bytes()));
        let outcome = match &command {
            ProvisioningCommand::Endpoint { .. }
            | ProvisioningCommand::SigningKey { .. }
            | ProvisioningCommand::Identity { .. }
            | ProvisioningCommand::RevokeCredential { .. }
            | ProvisioningCommand::RevokeEndpoint { .. } => {
                apply(&tx, &actor, &tenant, &command, self)?
            }
            ProvisioningCommand::RevokeIdentity {
                identity_id,
                expected_revision,
                ..
            } if identity_id == &actor.identity_id => {
                let changed = tx.execute("UPDATE main.identities SET revoked=1,revision=revision+1 WHERE id=?1 AND revision=?2 AND revoked=0",
                    params![identity_id, expected_revision]).map_err(storage)?;
                assert_eq!(changed, 1);
                identity(&tx, identity_id)?
            }
            _ => panic!("unexpected historical fixture"),
        };
        crate::operations::namespace::insert!(
            tx,
            "digest,command_type,intent_json,state,result_json,created_at,updated_at",
            "?5,?6,?7,'completed',?8,?9,?9",
            params![
                format!("opr_{}", uuid::Uuid::new_v4()),
                tenant,
                actor.identity_id,
                command.operation_id(),
                digest,
                command.command_type(),
                intent,
                serde_json::to_string(&outcome).map_err(|_| Error::storage())?,
                now()
            ],
            storage,
        )?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(outcome)
    }
}
