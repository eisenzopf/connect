use super::*;
use connect_protocol::transitions::OperationState;
fn verify(offer: &EnrollmentOffer, signature: &[u8]) -> Result<()> {
    use p256::ecdsa::signature::Verifier;
    let key =
        crate::peer_credentials::key_material(offer.request.algorithm, &offer.request.public_key)?;
    let message = offer.proof_message()?;
    let valid = match offer.request.algorithm {
        SigningAlgorithm::EdDSA => key
            .as_slice()
            .try_into()
            .ok()
            .and_then(|bytes| ed25519_dalek::VerifyingKey::from_bytes(bytes).ok())
            .zip(ed25519_dalek::Signature::from_slice(signature).ok())
            .is_some_and(|(key, sig)| key.verify_strict(&message, &sig).is_ok()),
        SigningAlgorithm::ES256 => p256::ecdsa::VerifyingKey::from_sec1_bytes(&key)
            .ok()
            .zip(p256::ecdsa::Signature::from_slice(signature).ok())
            .is_some_and(|(key, sig)| key.verify(&message, &sig).is_ok()),
    };
    if valid {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}
impl Store {
    /// Device-key proof plus original fixed intent; possession of a challenge
    /// alone cannot issue authority. Completed recovery rechecks current state.
    pub fn claim_enrollment(
        &self,
        claim: EnrollmentClaim,
        actual_origin: Option<&str>,
    ) -> Result<OwnedEnrollment<EnrollmentCredential>> {
        connect_protocol::transitions::id(&claim.enrollment_id)?;
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let authority = self.stable_authority(&wait, || {
            let c = self.connection()?;
            let row = load(&c, &claim.enrollment_id)?;
            Ok(claim_authorize(&c, &row.issuer, &row)?.2)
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
        let row = load(&tx, &claim.enrollment_id)?;
        let (actor, tenant, scopes) = claim_authorize(&tx, &row.issuer, &row)?;
        let mutating = row.state == "pending";
        if actor.identity_id != row.issuer_identity
            || tenant != row.tenant
            || !self.authority_covers(&authority, &scopes)
        {
            return Err(Error::forbidden());
        }
        let offer = offer(&tx, &row)?;
        let signature = claim.check_binding(&offer, actual_origin)?;
        if row.state != "pending" && row.state != "completed" {
            return Err(Error::forbidden());
        }
        let record = check_operation(&tx, &row, row.state == "completed")?;
        let installed = index
            .as_ref()
            .map(|i| i.enrollment_rows.get(&row.id))
            .transpose()?
            .flatten()
            .is_some();
        if row.state == "pending" && !installed {
            crate::authority_facts::refuse_retired_write(&tx)?;
        }
        let mut proofs = vec![];
        if row.state == "pending" && row.request.challenge_expires_at <= crate::now() {
            if !installed {
                tx.execute(
                    "UPDATE client_enrollments SET state='expired' WHERE id=?1",
                    [&row.id],
                )
                .map_err(|_| Error::storage())?;
            }
            if let Some(proof) = journal::settlement(&tx, &row)? {
                proofs.push(proof)
            } else {
                crate::operations::update_operation(&tx, crate::operations::Prior::state(OperationState::Accepted), "UPDATE operations SET state='failed',revision=revision+1,updated_at=?4 WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3",params![tenant,actor.identity_id,row.request.completion_operation_id,crate::now()])?;
            }
            journal::commit(self, tx, &actor, proofs, actor.expires_at)?;
            return Err(Error::new("gone", "Enrollment challenge expired"));
        }
        if let Err(error) = verify(&offer, &signature) {
            if row.state == "pending" {
                let exhausted = row.attempts + 1 >= 5;
                if installed && !exhausted {
                    let keys = journal::attempt_keys(&tx, &row)?;
                    crate::identity::grants::failed_attempt(
                        self,
                        tx,
                        &row.id,
                        keys,
                        row.attempts + 1,
                        actor.expires_at,
                    )?;
                    return Err(error);
                }
                if !installed {
                    tx.execute(
                        "UPDATE client_enrollments SET attempts=attempts+1,state=?2 WHERE id=?1",
                        params![row.id, if exhausted { "exhausted" } else { "pending" }],
                    )
                    .map_err(|_| Error::storage())?;
                }
                if exhausted {
                    if let Some(proof) = journal::settlement(&tx, &row)? {
                        proofs.push(proof)
                    } else {
                        crate::operations::update_operation(&tx, crate::operations::Prior::state(OperationState::Accepted), "UPDATE operations SET state='failed',revision=revision+1,updated_at=?4 WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3",params![tenant,actor.identity_id,row.request.completion_operation_id,crate::now()])?;
                    }
                }
                journal::commit(self, tx, &actor, proofs, actor.expires_at)?;
            }
            return Err(error);
        }
        if row.state == "pending" {
            let request = issue_request(&row.request);
            let credential_id = uuid::Uuid::new_v4().to_string();
            let now = crate::now();
            let token = credential_issuance::token(
                &tx,
                &credential_id,
                &row.issuer,
                &request.operation_id,
                &intent(&row.issuer, &row.request)?,
            )?;
            if installed {
                let index = index.as_ref().ok_or_else(Error::storage)?;
                index.resources.enrollment(
                    &tenant,
                    &actor.identity_id,
                    &row.endpoint,
                    &row.request,
                    &credential_id,
                    now,
                )?;
                let scope = crate::Scope {
                    operations: request.operations,
                    recipients: request.recipients,
                };
                let mut grant = crate::identity::grants::Issued::prepare(
                    &tx,
                    &credential_id,
                    &request.identity_id,
                    scope,
                    now,
                    request.expires_at,
                    &crate::verifier(&token),
                )?
                .ok_or_else(Error::storage)?;
                grant.enrollment = Some(Box::new(installed::binding(&row, &record)));
                let mut completed = row;
                completed.state = "completed".into();
                completed.credential = Some(credential_id);
                completed.issued_at = Some(now);
                let metadata = grant.metadata(now)?;
                let proof = journal::settlement(&tx, &completed)?
                    .ok_or_else(conflict)?
                    .issuing(grant);
                let until = actor.expires_at.min(request.expires_at);
                journal::commit(
                    self,
                    tx,
                    &actor,
                    vec![proof],
                    until.min(completed.request.challenge_expires_at),
                )?;
                crate::identity::direct::Directory::publish(
                    self,
                    &c,
                    &crate::verifier(&token),
                    metadata,
                )?;
                let value = current_for_record(&c, &completed, record)?.0;
                drop(claims);
                drop(c);
                drop(authority);
                return self.enrollment_credential_delivery(&completed.id, &value, until, &wait);
            }
            credential_issuance::insert(&tx, &credential_id, &request, &token, now)?;
            if !endpoint_matches(&tx, &row)? {
                crate::provisioning::insert_endpoint(
                    &tx,
                    &actor,
                    &tenant,
                    &endpoint_command(&row),
                    &row.endpoint,
                )?;
            }
            // Even when reusing an exact Endpoint for rotation, Device facts
            // remain current and immutable under the target Identity fence.
            let device:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM devices WHERE id=?1 AND identity_id=?2 AND tenant_id=?3 AND kind=?4 AND platform=?5 AND revoked=0)",params![row.request.device.id,row.request.identity_id,tenant,row.request.device.kind,row.request.device.platform],|r|r.get(0)).map_err(|_|Error::storage())?;
            if !device {
                return Err(Error::forbidden());
            }
            let key = ProvisioningCommand::SigningKey {
                operation_id: request.operation_id.clone(),
                identity_id: request.identity_id.clone(),
                credential_id: credential_id.clone(),
                device_id: row.request.device.id.clone(),
                key_id: row.request.key_id.clone(),
                algorithm: row.request.algorithm,
                public_key: row.request.public_key.clone(),
                not_before: now,
                expires_at: request.expires_at,
                expected_revision: None,
            };
            crate::peer_credentials::apply(&tx, &actor, &tenant, &key)?;
            tx.execute("UPDATE client_enrollments SET state='completed',credential_id=?2,issued_at=?3 WHERE id=?1 AND state='pending'",params![row.id,credential_id,now]).map_err(|_|Error::storage())?;
            if let Some(proof) = journal::settlement(&tx, &load(&tx, &row.id)?)? {
                proofs.push(proof)
            } else {
                let receipt = serde_json::json!({"enrollment_id":row.id,"endpoint_id":row.endpoint,"credential_id":credential_id,"device_id":row.request.device.id,"key_id":row.request.key_id,"issued_at":now,"expires_at":request.expires_at});
                crate::operations::update_operation(&tx, crate::operations::Prior::state(OperationState::Accepted), "UPDATE operations SET state='completed',result_json=?4,revision=revision+1,updated_at=?5 WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3 AND state='accepted'",params![tenant,actor.identity_id,request.operation_id,receipt.to_string(),now])?;
            }
            if row.request.challenge_expires_at <= crate::now() {
                return Err(Error::new("gone", "Enrollment challenge expired"));
            }
        }
        let row = load(&tx, &row.id)?;
        let (value, record) = if proofs.is_empty() {
            current_with_record(&tx, &row)?
        } else {
            current_for_record(&tx, &row, record)?
        };
        // Publish only the checked child and immutable enrollment proof.
        // The bearer never enters the installed directory. Its parents and
        // the completion record are all fenced until after publication.
        let publication = if mutating
            && crate::authority_facts::active_owner(&tx)
                .is_some_and(|owner| owner.session_writer.get().is_some())
        {
            let child = &value.credential;
            let keys = Some(crate::identity::directory::keys(
                &tx,
                &child.identity_id,
                &tenant,
            )?);
            Some(crate::CredentialMetadata {
                actor: Actor {
                    identity_id: child.identity_id.clone(),
                    credential_id: child.credential_id.clone(),
                    scope: crate::Scope {
                        operations: child.operations.clone(),
                        recipients: child.recipients.clone(),
                    },
                    expires_at: child.expires_at,
                },
                installation_id: child.installation_id.clone(),
                tenant_id: tenant.clone(),
                issued_at: child.issued_at,
                durable_keys: keys.filter(|&(t, p)| t > 0 && p > 0),
                user_authorization: None,
                enrollment: Some(Box::new(verified_binding(&value, record))),
            })
        } else {
            None
        };
        let until = actor.expires_at.min(value.credential.expires_at);
        if until <= crate::now() {
            return Err(Error::unauthorized());
        }
        let deadline = if mutating {
            until.min(row.request.challenge_expires_at)
        } else {
            until
        };
        journal::commit(self, tx, &actor, proofs, deadline)?;
        if let Some(metadata) = publication {
            crate::identity::direct::Directory::publish(
                self,
                &c,
                &crate::verifier(&value.credential.credential),
                metadata,
            )?;
        }
        if !mutating {
            return Ok(OwnedEnrollment {
                value,
                until,
                _authority: authority,
            });
        }
        // SQLUnit pins the original writer through its complete outcome. Drop
        // both owners before reacquiring response readers; no in-place upgrade
        // or response-long writer, and no renewed authority admission budget.
        drop(c);
        drop(authority);
        self.enrollment_credential_delivery(&row.id, &value, until, &wait)
    }
}
