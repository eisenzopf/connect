//! Collect current identity, device, key and command scopes in one read interval.
use super::*;

fn installed_device(
    index: &crate::operations::application::Originals,
    meta: &CredentialMetadata,
    d: &PeerDeviceClaim,
) -> Result<()> {
    let issued = index
        .resources
        .device(&d.id)?
        .ok_or_else(Error::forbidden)?;
    if issued.revoked
        || issued.identity != meta.actor.identity_id
        || issued.tenant != meta.tenant_id
        || issued.spec.id != d.id
        || issued.spec.kind != d.kind
        || issued.spec.platform != d.platform
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

fn device(c: &Connection, meta: &CredentialMetadata, d: &PeerDeviceClaim) -> Result<()> {
    // The writer may have mounted after the initial route check.
    if let Some(index) = crate::operations::application::installed(c) {
        return installed_device(&index, meta, d);
    }
    let valid: bool = c.query_row_cached("SELECT EXISTS(SELECT 1 FROM devices WHERE id=?1 AND identity_id=?2 AND tenant_id=?3 AND kind=?4 AND platform=?5 AND revoked=0)", params![d.id,meta.actor.identity_id,meta.tenant_id,d.kind,d.platform],|r|r.get(0)).map_err(|_|Error::storage())?;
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
    let checked = checked_for_admission(store, c, req, false, None, None)?;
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
    runtime_session: Option<&session_admission::Context<'_>>,
) -> Result<Checked> {
    collect(
        store,
        Some(c),
        req,
        Check::Admission { recover_due },
        replacement,
        false,
        runtime_session,
    )
}

pub(super) fn resident_receipt(
    store: &Store,
    req: &PeerAuthorityRequest,
    subject: runtime_replacement::Subject<'_>,
    entries: Vec<(CredentialMetadata, PeerSigningKey)>,
) -> Result<Checked> {
    collect(
        store,
        None,
        req,
        Check::Installed(entries.into_iter()),
        Some(subject),
        false,
        None,
    )
}

pub(super) fn resident_offer(
    store: &Store,
    req: &PeerAuthorityRequest,
    entries: Vec<(CredentialMetadata, PeerSigningKey)>,
) -> Result<Checked> {
    collect(
        store,
        None,
        req,
        Check::Installed(entries.into_iter()),
        None,
        true,
        None,
    )
}

pub(super) fn resident_session(
    store: &Store,
    req: &PeerAuthorityRequest,
    context: &session_admission::Context<'_>,
    entries: Vec<(CredentialMetadata, PeerSigningKey)>,
) -> Result<Checked> {
    collect(
        store,
        None,
        req,
        Check::Installed(entries.into_iter()),
        None,
        false,
        Some(context),
    )
}

enum Check {
    Installed(std::vec::IntoIter<(CredentialMetadata, PeerSigningKey)>),
    Admission { recover_due: bool },
    HeldPage,
}

impl Store {
    /// The page executor checks the last credential's exact projection.
    /// Earlier credentials still need independent source discovery.
    pub(in crate::peer_authority) fn checked_page_sources(
        &self,
        c: &Connection,
        req: &PeerAuthorityRequest,
    ) -> Result<(CredentialMetadata, Vec<AuthorityScope>)> {
        if !matches!(
            req.command,
            PeerCommand::Snapshot { .. } | PeerCommand::Subscription(_)
        ) {
            return Err(Error::forbidden());
        }
        let checked = collect(self, Some(c), req, Check::HeldPage, None, false, None)?;
        Ok((checked.metadata, checked.scopes))
    }
}

fn collect(
    store: &Store,
    c: Option<&Connection>,
    req: &PeerAuthorityRequest,
    mut check: Check,
    replacement: Option<runtime_replacement::Subject<'_>>,
    session_offer: bool,
    runtime_session: Option<&session_admission::Context<'_>>,
) -> Result<Checked> {
    let recover_due = matches!(check, Check::Admission { recover_due: true });
    let mut membership = None;
    let mut offer_member = None;
    let mut credential_sources = credential_witness::Sources::default();
    if req.credentials.is_empty() || req.credentials.len() > 2 {
        return Err(Error::forbidden());
    }
    let mut result = None;
    let mut expires_at = i64::MAX;
    let mut scopes = vec![];
    for (index, credential) in req.credentials.iter().enumerate() {
        // Collect the exact Device and credential in a single fresh row
        // both when discovering scopes and when checking under the fences.
        let prior: Option<&CredentialMetadata> = result.as_ref().map(|(prior, _)| prior);
        let (meta, key) = if let Check::Installed(entries) = &mut check {
            let (meta, key) = entries.next().ok_or_else(Error::forbidden)?;
            if meta.actor.credential_id != *credential
                || prior.is_some_and(|p| {
                    p.actor.identity_id != meta.actor.identity_id
                        || p.tenant_id != meta.tenant_id
                        || p.installation_id != meta.installation_id
                })
            {
                return Err(Error::forbidden());
            }
            (meta, key)
        } else {
            crate::peer_credentials::signed_credential(
                c.ok_or_else(Error::storage)?,
                credential,
                prior,
                &req.device,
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
        // A narrower final credential cannot release a source reader
        // required by an earlier credential. Merge the complete set below.
        scopes.push(AuthorityScope::identity(
            &meta.actor.identity_id,
            AuthorityMode::Read,
        )?);
        if matches!(check, Check::HeldPage) && index + 1 == req.credentials.len() {
            result = Some((meta, key));
            continue;
        }
        if c.is_none()
            || runtime_session.is_some()
            || credential_witness::controller(&req.command)
            || matches!(&req.command, PeerCommand::NativeConnectionOffer(_))
            || replacement
                .and_then(|r| r.original())
                .is_some_and(|r| r.target.is_some())
        {
            credential_sources.signed(&meta, req);
        }
        if session_offer && c.is_none() {
            let PeerCommand::NativeConnectionOffer(intent) = &req.command else {
                return Err(Error::forbidden());
            };
            let owner = store.require_runtime_owner()?;
            let audience = crate::connection_control::private_consultation::session::audience(
                store,
                &meta.actor,
                &meta.tenant_id,
                &req.device.id,
                intent,
            )?;
            let exact = owner.memberships.signed_offer_scope(
                &meta.actor,
                &meta.tenant_id,
                intent,
                &audience,
            )?;
            if membership
                .as_ref()
                .is_some_and(|g: &crate::runtime_membership::Generation| !g.current())
                || offer_member
                    .as_ref()
                    .is_some_and(|m| m != &exact.participant)
            {
                return Err(Error::forbidden());
            }
            scopes.extend(exact.scopes);
            if let crate::connection_control::private_consultation::session::Audience::Private(
                context,
                _,
            ) = audience
            {
                expires_at = expires_at.min(context.expires_at);
                scopes.extend(context.scopes);
            }
            credential_sources.exact_metadata(&meta.actor);
            membership = Some(exact.generation);
            offer_member = Some(exact.participant);
            result = Some((meta, key));
            continue;
        }
        if let Some(context) = runtime_session {
            context.authorize(&meta, &req.command)?;
            credential_sources.exact_metadata(&meta.actor);
            result = Some((meta, key));
            continue;
        }
        // A lifetime check has no operation or audience to authorize. Each
        // signer has already passed the same identity and device checks above.
        if c.is_none() && replacement.is_none() && matches!(req.command, PeerCommand::Binding) {
            result = Some((meta, key));
            continue;
        }
        let Some(c) = c else {
            let subject = replacement.ok_or_else(Error::forbidden)?;
            credential_sources.exact_metadata(&meta.actor);
            let (extra, until, generation) =
                subject.resident_grant(store, req, &meta, &mut credential_sources)?;
            let generation = generation.ok_or_else(Error::forbidden)?;
            scopes.extend(extra);
            expires_at = expires_at.min(until);
            if membership
                .as_ref()
                .is_some_and(|g: &crate::runtime_membership::Generation| !g.current())
            {
                return Err(Error::forbidden());
            }
            membership = Some(generation);
            result = Some((meta, key));
            continue;
        };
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
                // Only the delivering credential owns the subscription lease.
                // A preceding signer must still authorize this cursor and all
                // its projected sources, but can never consume or renew the
                // delivery lease. The final actor validates the original
                // query unchanged here or inside the held page executor.
                let source_query;
                let query = if index + 1 < req.credentials.len() && command.query.lease.is_some() {
                    source_query = connect_protocol::events::EventQuery {
                        lease: None,
                        ..command.query.clone()
                    };
                    &source_query
                } else {
                    &command.query
                };
                scopes.extend(read_validation(crate::events::admission::event_scopes(
                    c,
                    &meta.actor,
                    &command.conversation_id,
                    query,
                    store,
                ))?)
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
                    let exact:bool=c.query_row_cached("SELECT device_id=?2 FROM issued_native_consultation_legs WHERE connection_id=?1", params![intent.connection_id,req.device.id],|r|r.get(0)).map_err(|_|Error::storage())?;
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
            PeerCommand::SessionControl(_) | PeerCommand::RuntimeSessionDelivery { .. } => {
                // Runtime commands require their exact, protected directory.
                return Err(Error::forbidden());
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
                let source = if let Some(ice) = store.ice_claim(c, &meta.actor, claim)? {
                    membership = Some(ice.membership);
                    ice.scopes
                } else if let Some(signal) = store.signal_claim(c, &meta.actor, claim)? {
                    membership = Some(signal.membership);
                    signal.scopes
                } else if recover_due {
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
        // The directory includes imported devices. Resolve the exact caller
        // and device together and retain its credential generation through
        // the lookup. Signed command admission still checks its own key.
        let owner = self.runtime_ownership.permit(&self.path)?;
        if let Some(writer) = owner.as_ref().and_then(|owner| owner.session_writer.get()) {
            let (meta, pin) = writer.direct.session_caller(self, credential)?;
            installed_device(&writer.originals, &meta, claim)?;
            if !pin.current_in(self) {
                return Err(Error::forbidden());
            }
            return Ok(meta);
        }
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let meta = crate::peer_credentials::credential_metadata(tx, credential)?;
            device(tx, &meta, claim)?;
            Ok(meta)
        })
    }
    /// Current facts for negative lifetime hints, never a reusable permission.
    pub fn check_peer_authority(&self, request: &PeerAuthorityRequest) -> Result<()> {
        if matches!(
            &request.command,
            PeerCommand::SessionControl(_) | PeerCommand::RuntimeSessionDelivery { .. }
        ) {
            return self
                .admit_peer_authority(
                    request,
                    &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
                )
                .map(drop);
        }
        let owner = self.require_runtime_owner()?;
        if matches!(request.command, PeerCommand::Binding) {
            if let Some(writer) = owner.session_writer.get() {
                // Read both signers under one directory guard. A stale or
                // missing binding cannot fall back to provisioning rows.
                let signed = writer
                    .direct
                    .session_signatures(request)?
                    .ok_or_else(Error::forbidden)?;
                let checked = collect(
                    self,
                    None,
                    request,
                    Check::Installed(signed.entries.into_iter()),
                    None,
                    false,
                    None,
                )?;
                if crate::now() >= checked.expires_at
                    || !signed.pins.iter().all(|pin| pin.current_in(self))
                {
                    return Err(Error::forbidden());
                }
                return Ok(());
            }
        }
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| checked(self, tx, request).map(|_| ()))
    }
}
