//! Acquire the declared scopes, recheck them, then issue one exact peer guard.
use super::*;

mod checks;
mod offer;
pub(crate) use checks::checked;
use checks::checked_for_admission;

struct Checked {
    credential_sources: credential_witness::Sources,
    metadata: CredentialMetadata,
    key: PeerSigningKey,
    scopes: Vec<AuthorityScope>,
    expires_at: i64,
    membership: Option<crate::runtime_membership::Generation>,
    offer_member: Option<(String, u64)>,
}

/// The conversation of which this command reads the current state.
fn current_state(command: &PeerCommand) -> Option<&str> {
    match command {
        PeerCommand::Snapshot {
            conversation_id,
            query,
        } if query.page.is_none() => Some(conversation_id),
        PeerCommand::Subscription(start) if start.query.after.is_none() => {
            Some(&start.conversation_id)
        }
        _ => None,
    }
}

impl Store {
    /// The trusted runtime has located an original or the exact pair for a
    /// new command. Validate the full signed invocation under its readers and
    /// keep its dependencies through reply.
    fn resident_receipt(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        subject: runtime_replacement::Subject<'_>,
        scopes: Vec<AuthorityScope>,
    ) -> Result<Option<PeerAuthorityGuard>> {
        let owner = self.require_runtime_owner()?;
        let Some(binding) = owner.session_writer.get() else {
            return Ok(None);
        };
        let scopes = AuthorityScope::merged(&scopes)?;
        let guard = self.acquire_authority(&scopes, wait)?;
        let signed = binding
            .direct
            .session_signatures(request)?
            .ok_or_else(Error::forbidden)?;
        let checked = checks::resident_receipt(self, request, subject, signed.entries)?;
        if !self.authority_covers(&guard, &checked.scopes) {
            return Err(Error::forbidden());
        }
        let witness = checked
            .credential_sources
            .pin(&owner, checked.expires_at)?
            .ok_or_else(Error::forbidden)?;
        if !signed.pins.iter().all(|pin| pin.current_in(self)) {
            return Err(Error::forbidden());
        }
        let (replacement_record, offer_access) = match subject {
            runtime_replacement::Subject::Controller(_) => (None, None),
            runtime_replacement::Subject::Control(origin) => {
                if !owner
                    .session_offers
                    .lookup(origin.session_id(), origin.connection_id())?
                    .is_some_and(|installed| Arc::ptr_eq(origin, &installed))
                {
                    return Err(Error::forbidden());
                }
                (None, Some(OfferAccess::Fresh(origin.clone())))
            }
            runtime_replacement::Subject::Original(r) => (Some(r.record.clone()), None),
            runtime_replacement::Subject::SessionEnd(r) => {
                (None, Some(OfferAccess::SessionEnd(r.record.clone())))
            }
            runtime_replacement::Subject::ControlConflict(_) => (None, Some(OfferAccess::Conflict)),
            runtime_replacement::Subject::Offer(r) => (
                None,
                Some(OfferAccess::Receipt {
                    record: r.record.clone(),
                    // A readable receipt does not restore a live selection.
                    // Keep the resume pointer only if the checked grant
                    // included the entire optional origin footprint.
                    audience: match &request.command {
                        PeerCommand::NativeStream(_) if checked.scopes == scopes => {
                            r.audience.as_ref().map(Arc::downgrade)
                        }
                        _ => None,
                    },
                }),
            ),
            _ => return Err(Error::forbidden()),
        };
        let controller_pair = match subject {
            runtime_replacement::Subject::Controller(pair) => Some(Box::new((*pair).clone())),
            _ => None,
        };
        let original = subject.original();
        let native_member = match subject {
            runtime_replacement::Subject::Control(origin) => Some((
                origin.participant_id().to_owned(),
                origin.membership_epoch(),
            )),
            runtime_replacement::Subject::Offer(r)
            | runtime_replacement::Subject::ControlConflict(r)
                if matches!(request.command, PeerCommand::NativeStream(_)) =>
            {
                Some((r.participant.clone(), r.epoch))
            }
            _ => original
                .filter(|r| r.target.is_some())
                .map(|r| (r.participant.clone(), r.epoch)),
        };
        let successor = connection_media::SignedSuccessor::capture(
            original,
            request,
            &checked.metadata,
            &checked.key,
            Some(&witness),
            &owner,
            &guard,
        )?;
        let proof = PeerAuthorityGuard {
            controller_pair,
            session_admission: None,
            offer_issuer: None,
            successor,
            credential_witness: Some(witness),
            membership: checked.membership,
            replacement_record,
            offer_access,
            native_member,
            _owner: owner,
            _scopes: guard,
            metadata: checked.metadata,
            key: checked.key,
            expires_at: checked.expires_at,
            request: request.clone(),
            creation_id: None,
        };
        wait.check()?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(Some(proof))
    }

    /// Mounted native offers use the installed Session authority exclusively.
    /// Replacement effects retain their own signed dispatcher.
    pub fn admit_session_offer_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        if let PeerCommand::NativeConnectionOffer(intent) = &request.command {
            if connection_projection::Issuer::session_route(self, intent)? {
                return self.resident_offer(request, wait);
            }
        }
        self.admit_peer_authority(request, wait)
    }

    pub fn admit_peer_authority(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        // Only the original replacement-media admission opts into the existing
        // bounded refusal-stage diagnostic. Clone the SAME wait/cancellation
        // owner: no deadline, permission, retry or acquisition behavior changes.
        let replacement_start = matches!(&request.command, PeerCommand::NativeConnectionOffer(intent)
            if intent.offer["replacement_preparation"]["profile"].as_str()
                == Some("connect-replacement-media-v1"));
        // A read of the current state waits here for a completed offer that is
        // not listed yet. Its grant is released meanwhile and admitted again.
        if let Some(cid) = current_state(&request.command) {
            return self.after_listing(cid, wait, || {
                let proof =
                    self.admit_peer_authority_scoped(request, wait, PeerAdmissionMode::Read)?;
                let owner = self.require_runtime_owner()?;
                if owner.session_offers.negotiating(cid)? {
                    let c = self.connection()?;
                    let identity = &proof.metadata.actor.identity_id;
                    let member = crate::audience::member(&c, identity, cid, true)?;
                    owner.session_offers.require_listed(cid, &member)?;
                }
                Ok(proof)
            });
        }
        let observed_wait = replacement_start.then(|| wait.clone().observe_projection());
        self.admit_peer_authority_scoped(
            request,
            observed_wait.as_ref().unwrap_or(wait),
            PeerAdmissionMode::Read,
        )
    }
    pub(crate) fn admit_peer_authority_mode(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        mutation: bool,
    ) -> Result<PeerAuthorityGuard> {
        let mode = if mutation {
            PeerAdmissionMode::Write
        } else {
            PeerAdmissionMode::Read
        };
        self.admit_peer_authority_scoped(request, wait, mode)
    }
    pub(crate) fn admit_native_offer_preflight_refusal_authority(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_authority_scoped(
            request,
            wait,
            PeerAdmissionMode::NativeOfferPreflightRefusal,
        )
    }
    // These exact original replacement resource/readiness profiles reuse
    // current source/retained Reads. Ready does not acquire a resource-Begin
    // SQL permit; that separate constructor still accepts Allocate/Start only.
    // Explicit mutation callers keep their actual Write mode.
    pub(super) fn admit_peer_authority_scoped(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        mode: PeerAdmissionMode,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_scoped(request, wait, mode, None)
    }
    pub(super) fn admit_peer_scoped(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        mode: PeerAdmissionMode,
        replacement: Option<runtime_replacement::Subject<'_>>,
    ) -> Result<PeerAuthorityGuard> {
        if replacement.is_none()
            && matches!(
                &request.command,
                PeerCommand::SessionControl(_) | PeerCommand::RuntimeSessionDelivery { .. }
            )
        {
            return self.runtime_session_peer(request, wait, None);
        }
        if replacement.is_none()
            && matches!(
                &request.command,
                PeerCommand::Conversation(PeerConversationCommand {
                    operation: connect_protocol::Operation::Close { .. },
                    candidate_cid: None
                })
            )
            && self.require_runtime_owner()?.session_media.get().is_some()
        {
            return self.runtime_session_peer(request, wait, None);
        }
        let replacement_resource = replacement.is_none()
            && matches!(&request.command, PeerCommand::NativeConnectionOffer(intent)
            if matches!(intent.offer["replacement_preparation"]["profile"].as_str(),
                Some("connect-replacement-preparation-v1" | "connect-replacement-media-v1" | "connect-replacement-ready-v1" | "connect-replacement-public-video-ready-v1" | "connect-replacement-public-video-bridge-ready-v1")));
        #[cfg(feature = "test-support")]
        let observed_wait = self.peer_read_waits.wait(request, wait)?;
        #[cfg(feature = "test-support")]
        let wait = &observed_wait;
        if let (PeerAdmissionMode::Read, Some(subject)) = (&mode, replacement) {
            if let Some(scopes) = subject.receipt_scopes(&request.command)? {
                if let Some(proof) = self.resident_receipt(request, wait, subject, scopes)? {
                    return Ok(proof);
                }
            }
        }
        let current = |c: &Connection| -> Result<_> {
            let Checked {
                credential_sources,
                metadata,
                key,
                mut scopes,
                expires_at,
                membership,
                offer_member,
            } = checked_for_admission(self, c, request, true, replacement, None)?;
            if replacement_resource {
                let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
                    return Err(Error::forbidden());
                };
                let record = intent.offer["replacement_preparation"]["operation_record_id"]
                    .as_str()
                    .ok_or_else(Error::forbidden)?;
                let (cid, _, _) = self.native_replacement_bookkeeping_scopes(c, record)?;
                if !matches!(
                    intent.offer["replacement_preparation"]["profile"].as_str(),
                    Some(
                        "connect-replacement-preparation-v1"
                            | "connect-replacement-media-v1"
                            | "connect-replacement-ready-v1"
                            | "connect-replacement-public-video-ready-v1"
                            | "connect-replacement-public-video-bridge-ready-v1"
                    )
                ) || cid != intent.conversation_id
                {
                    return Err(Error::forbidden());
                }
                scopes.extend(self.native_replacement_resource_begin_scopes(c, record)?);
                if intent.offer["replacement_preparation"]["profile"]
                    == connect_protocol::webrtc_public_video_bridge::READY_PROFILE
                {
                    // This signed continuation records DecodedReady in the
                    // same transaction. Hold its exact journal Record Read
                    // alongside the original source/retained media Reads.
                    scopes.push(AuthorityScope::record(record, AuthorityMode::Read)?);
                }
                scopes = AuthorityScope::merged(&scopes)?;
            }
            match mode {
                PeerAdmissionMode::Read => {}
                PeerAdmissionMode::Write => {
                    scopes = scopes.iter().map(AuthorityScope::write_scope).collect();
                }
                PeerAdmissionMode::NativeOfferActivation => {
                    let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
                        return Err(Error::forbidden());
                    };
                    // Readiness mutates this Connection. Conversation membership
                    // and the other checked dependencies remain read-fenced.
                    scopes.extend(native_offer_activation_scopes(intent)?);
                }
                PeerAdmissionMode::NativeOfferPreflightRefusal => {
                    let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
                        return Err(Error::forbidden());
                    };
                    scopes.extend([
                        AuthorityScope::conversation(
                            &intent.conversation_id,
                            AuthorityMode::Write,
                        )?,
                        AuthorityScope::connection(&intent.connection_id, AuthorityMode::Write)?,
                    ]);
                }
            }
            Ok(Checked {
                credential_sources,
                metadata,
                key,
                scopes,
                expires_at,
                membership,
                offer_member,
            })
        };
        let owner = self.require_runtime_owner()?;
        let bounded_read = match (&mode, &request.command) {
            _ if replacement.is_some() => Some("runtime-replacement"),
            (
                PeerAdmissionMode::NativeOfferPreflightRefusal,
                PeerCommand::NativeConnectionOffer(_),
            ) => Some("native-offer-preflight-refusal"),
            (PeerAdmissionMode::Read, PeerCommand::Binding) => Some("binding"),
            (
                PeerAdmissionMode::Read,
                PeerCommand::Operation(PeerOperationClaim {
                    action: OperationAction::Get { .. },
                    ..
                }),
            ) => Some("operation.get"),
            _ => None,
        };
        let read_sql = || {
            if replacement.is_some() {
                return crate::transitions::OperationSql::snapshot(self, Some(wait));
            }
            if let (
                Some("operation.get"),
                PeerCommand::Operation(crate::PeerOperationClaim {
                    action: OperationAction::Get { operation_id },
                    ..
                }),
                Some(credential),
            ) = (bounded_read, &request.command, request.credentials.last())
            {
                return crate::transitions::OperationSql::get_metadata(
                    self,
                    credential,
                    operation_id,
                    wait,
                );
            }
            self.try_connection_with_wait(wait)
                .map(crate::transitions::OperationSql::Command)
        };
        loop {
            wait.check()?;
            let guard = if let Some(command) = bounded_read {
                let scopes = observe_peer_read_admission(command, "initial-metadata-sql", || {
                    let c = read_sql()?;
                    current(&c).map(|admission| admission.scopes)
                })?;
                observe_peer_read_admission(command, "file-authority", || {
                    self.acquire_authority(&scopes, wait)
                })?
            } else {
                // Discover the fences before acquisition and check the
                // resulting projection under those fences below.
                let scopes = {
                    let c = self.connection()?;
                    current(&c).map(|admission| admission.scopes)?
                };
                self.acquire_authority(&scopes, wait)?
            };
            let c = match bounded_read {
                Some(command) => {
                    observe_peer_read_admission(command, "final-metadata-sql", read_sql)?
                }
                None => crate::transitions::OperationSql::Command(self.connection()?),
            };
            // Every fact below belongs to one committed state.
            let admitted = crate::authority_facts::steady(&c, |tx| {
                self.require_runtime_owner()?;
                let Checked {
                    credential_sources,
                    metadata,
                    key,
                    scopes,
                    expires_at,
                    membership,
                    offer_member: _,
                } = match bounded_read {
                    Some(command) => observe_peer_read_admission(command, "exact-recheck", || {
                        let facts = current(tx)?;
                        wait.check()?;
                        Ok(facts)
                    })?,
                    None => current(tx)?,
                };
                if !self.authority_covers(&guard, &scopes) {
                    // A signed page gets one fresh check. Only an explicit
                    // request or a subscriber wake can resume its cursor
                    // with a wider set of readers.
                    if matches!(
                        &request.command,
                        PeerCommand::Snapshot { .. } | PeerCommand::Subscription(_)
                    ) {
                        return Err(crate::events::admission::changed());
                    }
                    return Ok(None);
                }
                let creation_id = match &request.command {
                    PeerCommand::Conversation(PeerConversationCommand {
                        operation:
                            connect_protocol::Operation::Create {
                                request_id,
                                request: input,
                            },
                        candidate_cid: Some(candidate),
                    }) => Some(
                        crate::conversation_control::create_plan(
                            tx,
                            &metadata.actor,
                            request_id,
                            input,
                            candidate,
                            self,
                        )?
                        .0,
                    ),
                    _ => None,
                };
                if let PeerCommand::NativeConnectionOffer(intent) = &request.command {
                    // Unswitched adapters still own their public preparations.
                    // Test that namespace under the final Connection fence for
                    // a new command. An activation resumes its own reservation.
                    // Only acquire_original_offer can enter this mode, with an
                    // exact Store-issued origin and lease checked again on read.
                    if !matches!(mode, PeerAdmissionMode::NativeOfferActivation)
                        && replacement.is_none()
                        && connection_projection::Issuer::session_route(self, intent)?
                        && crate::connection_control::ledger_name_taken(tx, &intent.connection_id)?
                    {
                        return Err(Error::new(
                            "conflict",
                            "Connection name is already reserved",
                        ));
                    }
                }
                let native_cid = match &request.command {
                    PeerCommand::NativeConnectionOffer(intent) => Some(&intent.conversation_id),
                    PeerCommand::NativeStream(intent) => Some(&intent.conversation_id),
                    _ => None,
                };
                let native_member = if let (Some(original), Some(_)) =
                    (replacement.and_then(|r| r.original()), native_cid)
                {
                    // The signed target proved this exact epoch above.
                    Some((original.participant.clone(), original.epoch))
                } else if let (Some(runtime_replacement::Subject::Control(origin)), Some(_)) =
                    (replacement, native_cid)
                {
                    Some((
                        origin.participant_id().to_owned(),
                        origin.membership_epoch(),
                    ))
                } else if let (
                    Some(
                        runtime_replacement::Subject::Offer(o)
                        | runtime_replacement::Subject::ControlConflict(o),
                    ),
                    Some(_),
                ) = (replacement, native_cid)
                {
                    Some((o.participant.clone(), o.epoch))
                } else if let Some(cid) = native_cid {
                    let member =
                        crate::audience::member(tx, &metadata.actor.identity_id, cid, true)?;
                    Some((member.participant_id, member.membership_epoch))
                } else {
                    None
                };
                Ok(Some((
                    metadata,
                    key,
                    expires_at,
                    creation_id,
                    native_member,
                    membership,
                    credential_sources.pin(&owner, expires_at)?,
                )))
            })?;
            let Some((
                metadata,
                key,
                expires_at,
                creation_id,
                native_member,
                membership,
                credential_witness,
            )) = admitted
            else {
                drop(guard);
                continue;
            };
            let offer_access = match replacement {
                Some(runtime_replacement::Subject::SessionEnd(original)) => {
                    Some(OfferAccess::SessionEnd(original.record.clone()))
                }
                Some(runtime_replacement::Subject::Control(origin)) => {
                    Some(OfferAccess::Fresh(origin.clone()))
                }
                Some(
                    runtime_replacement::Subject::ControlConflict(_)
                    | runtime_replacement::Subject::EndConflict(_),
                ) => Some(OfferAccess::Conflict),
                Some(runtime_replacement::Subject::Offer(o)) => Some(OfferAccess::Receipt {
                    record: o.record.clone(),
                    audience: match &request.command {
                        PeerCommand::NativeStream(_) => o.audience.as_ref().map(Arc::downgrade),
                        _ => None,
                    },
                }),
                _ => None,
            };
            let controller_pair = match replacement {
                Some(runtime_replacement::Subject::Controller(pair)) => {
                    Some(Box::new((*pair).clone()))
                }
                _ => None,
            };
            let replacement = replacement.and_then(|r| r.original());
            let successor = connection_media::SignedSuccessor::capture(
                replacement,
                request,
                &metadata,
                &key,
                credential_witness.as_ref(),
                &owner,
                &guard,
            )?;
            let proof = PeerAuthorityGuard {
                session_admission: None,
                offer_issuer: connection_projection::Issuer::capture(
                    request, &metadata, &key, false,
                ),
                successor,
                credential_witness,
                membership,
                controller_pair,
                replacement_record: replacement.map(|r| r.record.clone()),
                offer_access,
                native_member,
                _owner: owner,
                _scopes: guard,
                metadata,
                key,
                expires_at,
                request: request.clone(),
                creation_id,
            };
            if !proof.current() {
                return Err(Error::forbidden());
            }
            return Ok(proof);
        }
    }
}

fn observe_peer_read_admission<T>(
    command: &'static str,
    stage: &'static str,
    run: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if !tracing::enabled!(target: "connect_store::peer_admission", tracing::Level::DEBUG) {
        return run();
    }
    static SAMPLES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    use std::sync::atomic::Ordering;
    let started = std::time::Instant::now();
    let result = run();
    let elapsed_us = started.elapsed().as_micros() as u64;
    if (elapsed_us >= 20_000 || result.is_err())
        && SAMPLES
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < 256).then_some(n + 1)
            })
            .is_ok()
    {
        let code = result
            .as_ref()
            .err()
            .map_or("ok", |error| error.code.as_str());
        tracing::debug!(target: "connect_store::peer_admission",
            command, stage, elapsed_us, code, "Peer read admission stage");
    }
    result
}

pub(super) fn session_credentials(
    store: &Store,
    wait: &AuthorityWait,
    request: &PeerAuthorityRequest,
    context: &session_admission::Context<'_>,
    owner: &Arc<InstallationOwnership>,
    guard: &AuthorityGuardSet,
) -> Result<(
    CredentialMetadata,
    PeerSigningKey,
    i64,
    RuntimeCredentialWitness,
)> {
    let installed = owner
        .session_writer
        .get()
        .map(|binding| binding.direct.session_signatures(request))
        .transpose()?
        .flatten();
    let (checked, pins) = if let Some(installed) = installed {
        let checked = checks::resident_session(store, request, context, installed.entries)?;
        (checked, installed.pins)
    } else {
        let db = store.try_connection_with_wait(wait)?;
        return crate::authority_facts::steady(&db, |snapshot| {
            let checked =
                checked_for_admission(store, snapshot, request, false, None, Some(context))?;
            bind_session_credentials(store, checked, context, owner, guard)
        });
    };
    let proof = bind_session_credentials(store, checked, context, owner, guard)?;
    // The newly pinned invocation and the original credential, device and
    // issuer generations must overlap, even across a simultaneous reissue.
    if !pins.iter().all(|pin| pin.current_in(store)) {
        return Err(Error::forbidden());
    }
    Ok(proof)
}

fn bind_session_credentials(
    store: &Store,
    checked: Checked,
    context: &session_admission::Context<'_>,
    owner: &Arc<InstallationOwnership>,
    guard: &AuthorityGuardSet,
) -> Result<(
    CredentialMetadata,
    PeerSigningKey,
    i64,
    RuntimeCredentialWitness,
)> {
    if !store.authority_covers(guard, &checked.scopes) || !context.directory.current() {
        return Err(Error::forbidden());
    }
    let witness = checked
        .credential_sources
        .pin(owner, checked.expires_at)?
        .ok_or_else(Error::forbidden)?;
    Ok((checked.metadata, checked.key, checked.expires_at, witness))
}
