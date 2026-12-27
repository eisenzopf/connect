use super::*;
use connect_protocol::transitions::OperationState;
fn require(
    c: &Connection,
    issuer: &str,
    row: &Row,
) -> Result<(Actor, String, Vec<AuthorityScope>)> {
    let actor = actor_from_connection_at(c, issuer, crate::now())?;
    actor.require("admin")?;
    let tenant =
        crate::authority_facts::tenant(c, &actor.identity_id)?.ok_or_else(Error::forbidden)?;
    crate::provisioning::require_identity(c, &actor, &tenant, &row.request.identity_id, false)?;
    if tenant != row.tenant {
        return Err(Error::forbidden());
    }
    let mut scopes = vec![
        AuthorityScope::identity(&actor.identity_id, AuthorityMode::Write)?,
        AuthorityScope::identity(&row.request.identity_id, AuthorityMode::Write)?,
    ];
    if let Some(credential) = &row.credential {
        // This exact issuer credential invalidates its delegated subjects too.
        // Match the credential trigger footprint, never a broad descendant tree.
        let subjects = if let Some(index) = journal::index(c) {
            // Current enrollment grants cannot delegate. A bootstrap child
            // still requires every original issuer-specific subject fence.
            index.enrollment_rows.delegates(credential)?
        } else {
            let mut statement = c.prepare("SELECT DISTINCT child.identity_id FROM user_delegations d JOIN credentials child ON child.id=d.credential_id WHERE d.issuer_credential_id=?1 ORDER BY child.identity_id").map_err(|_| Error::storage())?;
            let rows = statement
                .query_map([credential], |row| row.get::<_, String>(0))
                .map_err(|_| Error::storage())?;
            rows.collect::<rusqlite::Result<std::collections::HashSet<_>>>()
                .map_err(|_| Error::storage())?
        };
        for subject in subjects {
            scopes.push(AuthorityScope::identity(&subject, AuthorityMode::Write)?);
        }
    }
    Ok((actor, tenant, AuthorityScope::merged(&scopes)?))
}
impl Store {
    /// Revoke this approval/credential/key. Shared Device and Endpoint resources
    /// retain independent lifetimes so an admitted replacement can keep using them.
    pub fn revoke_enrollment(
        &self,
        issuer: &str,
        enrollment_id: &str,
        operation_id: &str,
    ) -> Result<OwnedEnrollment<EnrollmentRevocation>> {
        connect_protocol::transitions::id(enrollment_id)?;
        connect_protocol::transitions::id(operation_id)?;
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let authority = self.stable_authority(&wait, || {
            let c = self.connection()?;
            let row = load(&c, enrollment_id)?;
            Ok(require(&c, issuer, &row)?.2)
        })?;
        let mut c = self.connection()?;
        c.bind_available_mutation_authority(self, &authority)?;
        let index = journal::index(&c);
        let claims = index
            .as_ref()
            .map(|i| i.resources.writer.lock())
            .transpose()
            .map_err(|_| Error::storage())?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = load(&tx, enrollment_id)?;
        let (actor, tenant, scopes) = require(&tx, issuer, &row)?;
        if !self.authority_covers(&authority, &scopes) {
            return Err(Error::forbidden());
        }
        reject_control(&tx, &actor, operation_id)?;
        let intent = crate::provisioning::canonical_json(
            &serde_json::json!({"enrollment_id":enrollment_id}),
        )?;
        let mut proofs = vec![];
        let recorded = journal::recorded_revoke(&tx, &actor, &row, operation_id, &intent)?;
        let existing: Option<(String, String, String, bool)> = if recorded {
            Some((
                "enrollment.revoke".into(),
                digest(&intent),
                "completed".into(),
                false,
            ))
        } else if index.is_some() {
            None
        } else {
            tx.query_row("SELECT command_type,digest,state,tombstoned FROM operations WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3",params![tenant,actor.identity_id,operation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(|_|Error::storage())?
        };
        if let Some((kind, old_digest, state, tombstoned)) = existing {
            if kind != "enrollment.revoke" || old_digest != digest(&intent) {
                return Err(conflict());
            }
            if tombstoned {
                return Err(Error::new("gone", "Enrollment revocation receipt expired"));
            }
            if state != "completed" || row.state != "revoked" {
                return Err(conflict());
            }
        } else {
            if !crate::tasks::budget::receipts(&tx, self.limits.operation_receipts, 1)? {
                return Err(capacity());
            }
            let managed = journal::installed(&tx)
                && (row.state != "pending" || journal::checked(&tx, &row, false)?.is_some());
            if managed {
                proofs.push(journal::revoke(&tx, &actor, &row, operation_id, &intent)?)
            }
            let installed = index
                .as_ref()
                .map(|i| i.enrollment_rows.get(enrollment_id))
                .transpose()?
                .flatten()
                .is_some();
            if installed {
                if !managed {
                    return Err(Error::storage());
                }
                if let Some(id) = &row.credential {
                    self.authority_writer_boundary.stage_credential_revoke(id)?;
                    self.authority_writer_boundary
                        .stage_provisioning("signing-key", &row.request.key_id)?;
                }
            } else {
                crate::authority_facts::refuse_retired_write(&tx)?;
                if let Some(credential) = &row.credential {
                    tx.execute(
                        "UPDATE main.credentials SET revoked=1 WHERE id=?1",
                        [credential],
                    )
                    .map_err(|_| Error::storage())?;
                    let changed=tx.execute("UPDATE peer_signing_keys SET revoked=1,revision=revision+1 WHERE key_id=?1 AND revoked=0 AND revision<9007199254740991",[&row.request.key_id]).map_err(|_|Error::storage())?;
                    let revoked: bool = tx
                        .query_row(
                            "SELECT revoked FROM peer_signing_keys WHERE key_id=?1",
                            [&row.request.key_id],
                            |r| r.get(0),
                        )
                        .map_err(|_| Error::storage())?;
                    if changed == 0 && !revoked {
                        return Err(conflict());
                    }
                } else if !managed {
                    crate::operations::update_operation(&tx, crate::operations::Prior::state(OperationState::Accepted), "UPDATE operations SET state='cancelled',revision=revision+1,updated_at=?4 WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3 AND state='accepted'",params![tenant,row.issuer_identity,row.request.completion_operation_id,crate::now()])?;
                }
                tx.execute(
                    "UPDATE client_enrollments SET state='revoked' WHERE id=?1",
                    [enrollment_id],
                )
                .map_err(|_| Error::storage())?;
            }
            let value = EnrollmentRevocation {
                enrollment_id: enrollment_id.into(),
                credential_id: row.credential.clone(),
                revoked: true,
            };
            if !managed {
                journal(
                    &tx,
                    &actor,
                    &tenant,
                    operation_id,
                    "enrollment.revoke",
                    &intent,
                    "completed",
                    Some(serde_json::to_string(&value).map_err(|_| Error::storage())?),
                    actor.expires_at,
                )?;
            }
        }
        if actor.expires_at <= crate::now() {
            return Err(Error::unauthorized());
        }
        let value = EnrollmentRevocation {
            enrollment_id: enrollment_id.into(),
            credential_id: row.credential,
            revoked: true,
        };
        journal::commit(self, tx, &actor, proofs, actor.expires_at)?;
        if let Some(credential) = &value.credential_id {
            crate::identity::direct::Directory::retire(&c, credential)?;
        }
        let original_until = actor.expires_at;
        drop(claims);
        drop(c);
        drop(authority);
        let authority = self.stable_authority(&wait, || {
            let c = self.connection()?;
            let row = load(&c, enrollment_id)?;
            let scopes = require(&c, issuer, &row)?.2;
            AuthorityScope::merged(
                &scopes
                    .iter()
                    .map(AuthorityScope::read_scope)
                    .collect::<Vec<_>>(),
            )
        })?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(|_| Error::storage())?;
        let current = load(&tx, enrollment_id)?;
        let (actor, tenant, scopes) = require(&tx, issuer, &current)?;
        let scopes = scopes
            .iter()
            .map(AuthorityScope::read_scope)
            .collect::<Vec<_>>();
        let recorded: bool = journal::recorded_revoke(&tx,&actor,&current,operation_id,&intent)? || !journal::installed(&tx) && tx.query_row("SELECT EXISTS(SELECT 1 FROM operations WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3 AND command_type='enrollment.revoke' AND digest=?4 AND state='completed' AND tombstoned=0)",params![tenant,actor.identity_id,operation_id,digest(&intent)],|row|row.get(0)).map_err(|_|Error::storage())?;
        if !self.authority_covers(&authority, &scopes)
            || !recorded
            || current.state != "revoked"
            || current.credential != value.credential_id
        {
            return Err(Error::forbidden());
        }
        let until = original_until.min(actor.expires_at);
        if until <= crate::now() {
            return Err(Error::unauthorized());
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(OwnedEnrollment {
            value,
            until,
            _authority: authority,
        })
    }
}
