//! Collect current identity, device, key and command scopes in one read interval.
use super::*;

fn device(c: &Connection, meta: &CredentialMetadata, d: &PeerDeviceClaim) -> Result<()> {
    let key = [
        &d.id,
        &meta.actor.identity_id,
        &meta.tenant_id,
        &d.kind,
        &d.platform,
    ]
    .map(|part| part.as_str());
    let valid: bool = crate::authority_facts::read(c, "device", &key, || {
        c.query_row_cached("SELECT EXISTS(SELECT 1 FROM devices WHERE id=?1 AND identity_id=?2 AND tenant_id=?3 AND kind=?4 AND platform=?5 AND revoked=0)", params![d.id,meta.actor.identity_id,meta.tenant_id,d.kind,d.platform],|r|r.get(0)).map_err(|_|Error::storage())
    })?;
    if valid {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}
fn read_validation(result: Result<Vec<AuthorityScope>>) -> Result<Vec<AuthorityScope>> {
    match result {
        Err(error)
            if matches!(
                error.code.as_str(),
                "invalid-request" | "invalid-cursor" | "resync-required"
            ) =>
        {
            Ok(vec![])
        }
        other => other,
    }
}
pub(crate) fn checked(
    store: &Store,
    c: &Connection,
    req: &PeerAuthorityRequest,
) -> Result<(CredentialMetadata, PeerSigningKey, Vec<AuthorityScope>, i64)> {
    let checked = checked_for_admission(store, c, req, false, None, false)?;
    Ok((
        checked.metadata,
        checked.key,
        checked.scopes,
        checked.expires_at,
    ))
}

pub(super) fn checked_for_admission(
    store: &Store,
    c: &Connection,
    req: &PeerAuthorityRequest,
    recover_due: bool,
    replacement: Option<runtime_replacement::Subject<'_>>,
    session_offer: bool,
) -> Result<Checked> {
    let mut membership = None;
    let mut offer_member = None;
    let mut credential_sources = credential_witness::Sources::default();
    if req.credentials.is_empty() || req.credentials.len() > 2 {
        return Err(Error::forbidden());
    }
    let mut result = None;
    let mut identity = None;
    let mut expires_at = i64::MAX;
    let mut scopes = vec![];
    for credential in &req.credentials {
        let meta = crate::peer_credentials::credential_metadata(c, credential)?;
        if identity.as_ref().is_some_and(|id| {
            id != &(
                meta.actor.identity_id.clone(),
                meta.tenant_id.clone(),
                meta.installation_id.clone(),
            )
        }) {
            return Err(Error::forbidden());
        }
        identity = Some((
            meta.actor.identity_id.clone(),
            meta.tenant_id.clone(),
            meta.installation_id.clone(),
        ));
        let key = if session_offer {
            crate::peer_credentials::session_offer_key(
                c,
                &meta,
                &req.device,
                &req.key_id,
                &req.algorithm,
            )?
        } else {
            device(c, &meta, &req.device)?;
            crate::peer_credentials::peer_signing_key(
                c,
                credential,
                &meta.tenant_id,
                &req.key_id,
                &req.algorithm,
            )?
        };
        if key.identity_id != meta.actor.identity_id || key.device_id != req.device.id {
            return Err(Error::forbidden());
        }
        if !["EdDSA", "ES256"].contains(&req.algorithm.as_str()) {
            return Err(Error::forbidden());
        }
        expires_at = expires_at.min(meta.actor.expires_at).min(key.expires_at);
        scopes = vec![AuthorityScope::identity(
            &meta.actor.identity_id,
            AuthorityMode::Read,
        )?];
        if credential_witness::controller(&req.command)
            || matches!(&req.command, PeerCommand::NativeConnectionOffer(_))
            || replacement
                .and_then(|r| r.original())
                .is_some_and(|r| r.target.is_some())
        {
            credential_sources.signed(&meta, req);
        }
        match &req.command {
            _ if replacement.is_some() => {
                let (extra, deadline, generation) = replacement
                    .ok_or_else(Error::forbidden)?
                    .peer(store, c, &meta, req, &mut credential_sources)?;
                membership = generation;
                scopes.extend(extra);
                expires_at = expires_at.min(deadline);
            }
            PeerCommand::Binding => (),
            PeerCommand::SessionParticipantFactRead {
                conversation_id,
                session_id,
                fact_id,
            } => {
                scopes.extend(crate::session_participant_lifecycle::scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    session_id,
                    fact_id,
                )?);
            }
            PeerCommand::SessionEndedRead {
                conversation_id,
                session_id,
            } => {
                scopes.extend(crate::session_terminal_lifecycle::scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    session_id,
                )?);
            }
            PeerCommand::SessionStartedRead {
                conversation_id,
                session_id,
            } => {
                scopes.extend(crate::session_lifecycle::scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    session_id,
                )?);
            }
            PeerCommand::SessionInvitationCancellationRead(source) => {
                scopes.extend(crate::session_invitations::cancellations::scopes(
                    store,
                    c,
                    &meta.actor,
                    source,
                )?);
            }
            PeerCommand::SessionInvitationRelayRead(source) => {
                scopes.extend(crate::session_invitations::relays::scopes(
                    store,
                    c,
                    &meta.actor,
                    source,
                )?);
            }
            PeerCommand::SessionInvitationRead(source) => {
                scopes.extend(crate::session_invitations::read_scopes(
                    store,
                    c,
                    &meta.actor,
                    source,
                )?);
            }
            PeerCommand::SessionInvitationDecision(claim) => {
                scopes.extend(crate::session_invitations::decisions::scopes(
                    store,
                    c,
                    &meta.actor,
                    claim,
                )?);
            }
            PeerCommand::NativeStream(intent) => {
                scopes.extend(native_streams::scopes_for_admission(
                    store,
                    c,
                    &meta.actor,
                    &req.device.id,
                    &req.key_id,
                    intent,
                    recover_due,
                )?);
            }
            PeerCommand::ReadReceipt(command) => {
                scopes.extend(read_receipts::scopes(c, &meta.actor, command)?)
            }
            PeerCommand::Snapshot {
                conversation_id,
                query,
            } => {
                scopes.extend(read_validation(crate::events::admission::snapshot_scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    query,
                    store,
                ))?);
            }
            PeerCommand::Subscription(command) => {
                if let Some(expected) = &command.actor_epoch {
                    let current = crate::audience::member(
                        c,
                        &meta.actor.identity_id,
                        &command.conversation_id,
                        true,
                    )?;
                    if expected != &(current.participant_id, current.membership_epoch) {
                        return Err(Error::forbidden());
                    }
                }
                if command.ceiling.as_ref().is_some_and(|expected| {
                    crate::events::scope(&meta.actor).as_ref() != Ok(expected)
                }) {
                    return Err(Error::forbidden());
                }
                scopes.extend(read_validation(crate::events::admission::event_scopes(
                    c,
                    &meta.actor,
                    &command.conversation_id,
                    &command.query,
                    store,
                ))?)
            }
            PeerCommand::NativeConnectionOffer(intent) if session_offer => {
                let owner = store.require_runtime_owner()?;
                let exact =
                    owner
                        .memberships
                        .signed_offer_scope(&meta.actor, &meta.tenant_id, intent)?;
                membership = Some(exact.generation);
                offer_member = Some(exact.participant);
                scopes.extend(exact.scopes);
            }
            PeerCommand::NativeConnectionOffer(intent) => {
                scopes.push(AuthorityScope::connection(
                    &intent.connection_id,
                    AuthorityMode::Read,
                )?);
                // A replacement source may be an independently owned current
                // SIP route. This metadata only completes the signed interval;
                // the exact target/preparation and source still validate below.
                scopes.extend(store.telephone_scene_scopes(
                    c,
                    &intent.conversation_id,
                    &intent.session_id,
                )?);
                if let Some(context) = crate::connection_control::private_consultation::current(
                    store, c, intent, None,
                )? {
                    let exact:bool=c.query_row_cached("SELECT device_id=?2 FROM native_consultation_legs WHERE connection_id=?1", params![intent.connection_id,req.device.id],|r|r.get(0)).map_err(|_|Error::storage())?;
                    if !exact {
                        return Err(Error::forbidden());
                    }
                    expires_at = expires_at.min(context.expires_at);
                    scopes.extend(context.scopes);
                }
                let resources =
                    crate::connection_control::intent_resources(c, &meta.actor, intent)?;
                if resources.iter().any(|id| !meta.actor.permits_recipient(id)) {
                    return Err(Error::forbidden());
                }
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    &intent.conversation_id,
                    AuthorityMode::Read,
                )?);
                // Dormant slot preparation uses a configured verified endpoint
                // and cannot change authorization. Existing media readers must
                // continue during the bounded endpoint confirmation exchange.
                scopes.push(AuthorityScope::identity(
                    &meta.actor.identity_id,
                    AuthorityMode::Read,
                )?);
                if recover_due {
                    scopes.extend(crate::transitions::native_offer_replay_scopes(
                        store,
                        c,
                        &meta.actor,
                        intent,
                    )?);
                }
            }
            PeerCommand::RecordReadyRead(intent) => {
                scopes.extend(crate::records::readiness::scopes(c, &meta.actor, intent)?);
                if let Some(until) = crate::records::readiness::expiry(c, intent)? {
                    expires_at = expires_at.min(until);
                }
            }
            PeerCommand::RecordFetch(intent) => {
                scopes.extend(crate::records::read::scopes(c, &meta.actor, intent)?);
            }
            PeerCommand::SessionControl(request) => {
                scopes.extend(crate::authority_admission::operation_scopes(
                    c,
                    &meta.actor,
                    &connect_protocol::Operation::SessionControl {
                        request: request.clone(),
                    },
                    store,
                )?)
            }
            PeerCommand::SessionDecision(request) => {
                scopes.extend(crate::authority_admission::operation_scopes(
                    c,
                    &meta.actor,
                    &connect_protocol::Operation::SessionDecision {
                        request: request.clone(),
                    },
                    store,
                )?)
            }
            PeerCommand::Membership(request) => {
                scopes.extend(crate::membership::control::scopes(c, &meta.actor, request)?)
            }
            PeerCommand::Conversation(command) => {
                scopes.extend(conversation_scopes(store, c, &meta.actor, command)?)
            }
            PeerCommand::Data {
                conversation_id,
                command,
            } => {
                meta.actor.require(command.scope())?;
                crate::conversations::authorized_conversation(c, &meta.actor, conversation_id)?;
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    conversation_id,
                    AuthorityMode::Read,
                )?);
            }
            PeerCommand::Operation(claim) => {
                let source = if recover_due {
                    crate::transitions::peer_operation_scopes(store, c, &meta.actor, claim)?
                } else {
                    crate::transitions::operation_source_scopes(c, &meta.actor, claim, true)?
                };
                scopes.extend(source);
            }
            PeerCommand::Transition(command) => {
                scopes.extend(crate::transitions::transition_admission_scopes(
                    store,
                    c,
                    &meta.actor,
                    &command.with_expiry(1),
                )?)
            }
        }
        result = Some((meta, key));
    }
    let (meta, key) = result.ok_or_else(Error::forbidden)?;
    Ok(Checked {
        credential_sources,
        metadata: meta,
        key,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
        membership,
        offer_member,
    })
}

impl Store {
    /// Read-only identity/Device facts. A mapping alone is not an I/O grant.
    pub fn inspect_peer_device(
        &self,
        credential: &str,
        claim: &PeerDeviceClaim,
    ) -> Result<CredentialMetadata> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let meta = crate::peer_credentials::credential_metadata(tx, credential)?;
            device(tx, &meta, claim)?;
            Ok(meta)
        })
    }
    /// Current facts for negative lifetime hints, never a reusable permission.
    pub fn check_peer_authority(&self, request: &PeerAuthorityRequest) -> Result<()> {
        self.require_runtime_owner()?;
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| checked(self, tx, request).map(|_| ()))
    }
}
